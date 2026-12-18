// Command aether starts the runtime (up) and provides tools: ps, events, fleet, cast, call.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/fleet"
	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/lord"
	"github.com/hamicek/aether/internal/obs"
	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/internal/wire"
	"github.com/hamicek/aether/sdk/go/thrall"
)

// endpointFile holds the URL of the running bus + app, so that ps/events/cast/call
// can connect to it even in embedded mode (where the port is random).
const endpointFile = ".aether-endpoint"

// operatorKeyFile holds the operator's nkey seed while a node with identities runs. Only its owner may
// read it, unlike the endpoint file, which points to it.
const operatorKeyFile = ".aether-operator.nk"

type endpoint struct {
	URL string `json:"url"`
	App string `json:"app"`
	// CA and NkeySeed are the paths to the client credentials for a secured external bus.
	// Written by `up` (from the manifest) and reused by ps/events/cast/call; omitted (and so
	// absent from the file) for an unsecured/embedded bus.
	CA       string `json:"ca,omitempty"`
	NkeySeed string `json:"nkey_seed,omitempty"`
	// Operator marks a bus with identities, where NkeySeed is the operator's own.
	Operator bool `json:"operator,omitempty"`
}

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "up":
		os.Exit(up(os.Args[2:]))
	case "ps":
		psCmd(os.Args[2:])
	case "describe":
		describeCmd(os.Args[2:])
	case "events":
		eventsCmd(os.Args[2:])
	case "fleet":
		fleetCmd(os.Args[2:])
	case "cast":
		castCmd(os.Args[2:])
	case "call":
		callCmd(os.Args[2:])
	case "_edge":
		// internal: a built-in HTTP ingress server, spawned by the lord from [[edge.http]].
		edgeCmd(os.Args[2:])
	case "down":
		fmt.Println("use Ctrl-C on a running `aether up` for a graceful shutdown")
	default:
		usage()
	}
}

// exitGaveUp is the exit status of `aether up` when the lord ended the node because it gave up on
// a thrall (on_give_up = "exit"). It is its own status so that the supervisor's record tells this
// apart from a start-up error (1) and a usage error (2).
const exitGaveUp = 3

// exitStartFailed is the exit status of a node that did not come up, the same log.Fatal gives.
const exitStartFailed = 1

// up runs a node until it is told to stop and returns the process exit status: 0 after a shutdown
// that was asked for, exitGaveUp when the lord ended the node itself. It returns rather than exits
// so that the deferred cleanup (the bus, the endpoint file) runs on both ways out.
func up(argv []string) int {
	fs := flag.NewFlagSet("up", flag.ExitOnError)
	manifestPath := fs.String("f", "aether.toml", "path to the manifest")
	_ = fs.Parse(argv)

	m, err := lord.LoadManifest(*manifestPath)
	if err != nil {
		log.Fatalf("manifest: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger := obs.NewLogger().With(slog.String("component", "aether"), slog.String("app", m.App))

	busOpts := []ether.StartOption{ether.WithApp(m.App)}
	if m.Identity.Enabled {
		busOpts = append(busOpts, ether.WithIdentities())
	}
	eth, err := ether.Start(ctx, m.Nats, busOpts...)
	if err != nil {
		log.Fatalf("ether: %v", err)
	}
	defer eth.Stop()
	logger.Info("ether running", slog.String("url", eth.URL()), slog.String("mode", m.Nats.Mode))

	// SIGHUP rotates the secured bus's credentials in place: the operator replaces the cert/key (or
	// nkey) files and signals the process, and the embedded server reloads them without dropping live
	// connections. On a bus that cannot reload (no [nats.security]), it logs the reason and does nothing.
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	go func() {
		for {
			select {
			case <-ctx.Done():
				signal.Stop(hup)
				return
			case <-hup:
				if err := eth.Reload(m.Nats); err != nil {
					logger.Warn("credential reload failed", slog.String("error", err.Error()))
				} else {
					logger.Info("credentials reloaded")
				}
			}
		}
	}()

	// The operator CLI inherits the operator role (call/cast and observe, not control).
	epCA, epNkey := m.Nats.ClientCredentials(ether.RoleOperator)
	ep := endpoint{URL: eth.URL(), App: m.App, CA: epCA, NkeySeed: epNkey}
	if ids := eth.Identities(); ids != nil {
		// Like the endpoint file, the key only serves the CLI: a node that cannot write here runs on.
		if key, err := writeOperatorKey(ids, m.App); err != nil {
			logger.Warn("no operator identity: the CLI cannot reach this node", slog.Any("err", err))
		} else {
			ep.NkeySeed, ep.Operator = key, true
			defer os.Remove(key)
		}
	}
	writeEndpoint(ep)
	defer os.Remove(endpointFile)

	// From here on a failure returns instead of ending the process, so that the files above go with it.
	root, err := lord.New(m, eth)
	if err != nil {
		log.Printf("lord: %v", err)
		return exitStartFailed
	}
	if err := root.Start(ctx); err != nil {
		log.Printf("start: %v", err)
		return exitStartFailed
	}

	select {
	case <-ctx.Done():
		logger.Info("shutdown: graceful drain of thralls")
		root.Stop()
		// A give-up that coincided with the stop signal still decides the status: the supervisor
		// must not read a node that failed as one that stopped cleanly.
		select {
		case err := <-root.Failed():
			logger.Error("node failed while stopping", slog.String("error", err.Error()), slog.Int("exit_status", exitGaveUp))
			return exitGaveUp
		default:
			return 0
		}
	case err := <-root.Failed():
		logger.Error("node failed: draining the remaining thralls and exiting non-zero",
			slog.String("error", err.Error()), slog.Int("exit_status", exitGaveUp))
		root.Stop()
		return exitGaveUp
	}
}

// psCmd prints the current state of thralls from the KV registry.
func psCmd(argv []string) {
	fs := flag.NewFlagSet("ps", flag.ExitOnError)
	url := fs.String("url", "", "bus address (default: ."+endpointFile+")")
	ca, nkey := credFlags(fs)
	_ = fs.Parse(argv)

	ep := resolveEndpoint(*url, "", *ca, *nkey)
	nc := connect(ep)
	defer nc.Close()

	reg, err := registry.Open(nc)
	if err != nil {
		log.Fatalf("registry: %v", err)
	}
	list, err := reg.List()
	if err != nil {
		log.Fatalf("list: %v", err)
	}
	printPS(os.Stdout, list, time.Now())
}

// printPS renders the `aether ps` table: one row per thrall, sorted by name, with its pid, status,
// mailbox depth against its limit, version and the age of its registry entry. Alert markers follow
// the row: a rollout mismatch, a mailbox that turned messages away, poison casts and the last error.
// Every string taken from the registry is sanitized where it is rendered, so a control character a
// thrall reported cannot repaint the terminal or break a row in two.
func printPS(w io.Writer, list []registry.NamedEntry, now time.Time) {
	if len(list) == 0 {
		fmt.Fprintln(w, "(registry empty - is `aether up` running?)")
		return
	}
	sorted := append([]registry.NamedEntry(nil), list...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })

	fmt.Fprintf(w, "%-14s %-8s %-10s %-12s %-10s %s\n", "NAME", "PID", "STATUS", "DEPTH", "VERSION", "AGE")
	for _, e := range sorted {
		age := now.Sub(time.UnixMilli(e.UpdatedMs))
		pid := "-"
		if e.PID > 0 {
			pid = fmt.Sprintf("%d", e.PID)
		}
		row := fmt.Sprintf("%-14s %-8s %-10s %-12s %-10s %s",
			sanitizePrintable(e.Name), pid, sanitizePrintable(e.Status), mailboxDepth(e.Entry),
			orDash(sanitizePrintable(e.Version)), age.Round(time.Second))
		if versionMismatch(e.Version, e.ExpectedVersion) {
			row += "  ! version mismatch (want " + sanitizePrintable(e.ExpectedVersion) + ")"
		}
		row += registryMailboxAlerts(e.Entry).markers()
		if e.LastError != "" {
			row += "  ! " + truncate(sanitizePrintable(e.LastError), 40)
		}
		fmt.Fprintln(w, row)
	}
}

// mailboxDepth renders a thrall's mailbox as "depth/limit". A thrall whose SDK reports no limit (it
// predates the bounded mailbox) reads as a dash: its depth has no scale to be read against.
func mailboxDepth(e registry.Entry) string {
	if e.MailboxMax <= 0 {
		return "-"
	}
	return fmt.Sprintf("%d/%d", e.MailboxDepth, e.MailboxMax)
}

// mailboxAlerts is what a thrall's bounded mailbox turned away or gave up since the thrall started.
// It is read from either place that carries it, the registry entry (ps, describe) or a lord's fleet
// health summary (fleet), so every view renders the same markers from the same counts.
type mailboxAlerts struct {
	refused     uint64 // calls refused as overloaded because the mailbox was full
	dropped     uint64 // casts dropped because the mailbox was full
	natsDropped uint64 // messages the NATS library discarded before the mailbox saw them
	poison      uint64 // durable casts given up after their last allowed handler start
}

// registryMailboxAlerts reads the mailbox alerts of a registry entry.
func registryMailboxAlerts(e registry.Entry) mailboxAlerts {
	return mailboxAlerts{refused: e.OverloadedTotal, dropped: e.DroppedTotal, natsDropped: e.NatsDroppedTotal, poison: e.PoisonTotal}
}

// fleetMailboxAlerts reads the mailbox alerts of a thrall in a fleet health summary.
func fleetMailboxAlerts(th fleet.ThrallHealth) mailboxAlerts {
	return mailboxAlerts{refused: th.Overloaded, dropped: th.Dropped, natsDropped: th.NatsDropped, poison: th.Poison}
}

// overloaded reports whether the mailbox, or the NATS library in front of it, has turned any
// message away.
func (a mailboxAlerts) overloaded() bool {
	return a.refused > 0 || a.dropped > 0 || a.natsDropped > 0
}

// markers renders the alert markers a ps or fleet row carries: "  ! overloaded (refused N, dropped M)"
// for a mailbox that turned something away, with ", nats K" only when the NATS library discarded
// messages too (it seldom does: the mailbox fills first), then "  ! poison N" for durable casts given
// up. A quiet mailbox renders as nothing, so the row stays clean.
func (a mailboxAlerts) markers() string {
	var s string
	if a.overloaded() {
		s += fmt.Sprintf("  ! overloaded (refused %d, dropped %d", a.refused, a.dropped)
		if a.natsDropped > 0 {
			s += fmt.Sprintf(", nats %d", a.natsDropped)
		}
		s += ")"
	}
	if a.poison > 0 {
		s += fmt.Sprintf("  ! poison %d", a.poison)
	}
	return s
}

// describeCmd prints one thrall's full self-description from the registry: the operations it
// answers (call vs cast), its self-declared version, its deployment metadata and the reason of its
// most recent failure. It answers "what is this thrall, and what build runs here" without an ssh.
func describeCmd(argv []string) {
	fs := flag.NewFlagSet("describe", flag.ExitOnError)
	url := fs.String("url", "", "bus address (default: ."+endpointFile+")")
	asJSON := fs.Bool("json", false, "print the raw registry entry as JSON")
	ca, nkey := credFlags(fs)
	// Parse the leading flags, take the thrall name, then parse any flags that trail it - so both
	// `describe --json <name>` and `describe <name> --json` work (Go's flag stops at the first
	// positional argument).
	_ = fs.Parse(argv)
	if fs.NArg() < 1 {
		log.Fatal("usage: aether describe <thrall> [--url ...] [--json]")
	}
	name := fs.Arg(0)
	_ = fs.Parse(fs.Args()[1:])

	ep := resolveEndpoint(*url, "", *ca, *nkey)
	nc := connect(ep)
	defer nc.Close()

	reg, err := registry.Open(nc)
	if err != nil {
		log.Fatalf("registry: %v", err)
	}
	entry, ok, err := reg.Get(name)
	if err != nil {
		log.Fatalf("get %q: %v", name, err)
	}
	if !ok {
		log.Fatalf("no thrall named %q in the registry (is `aether up` running?)", name)
	}

	if *asJSON {
		out, err := json.MarshalIndent(struct {
			Name string `json:"name"`
			registry.Entry
		}{Name: name, Entry: entry}, "", "  ")
		if err != nil {
			log.Fatalf("marshal: %v", err)
		}
		// Raw machine output, meant for jq: printed as the registry holds it, not sanitized.
		fmt.Println(string(out))
		return
	}
	printDescribe(os.Stdout, name, entry, time.Local)
}

// printDescribe renders one thrall's registry entry as the `aether describe` key/value listing:
// identity and liveness, version and rollout check, operations, mailbox and what it turned away, the
// durable consumer and the casts given up as poison, deployment metadata and the last failure. The
// last error's time is shown in loc (the CLI passes time.Local). As in ps, every string taken from the
// registry is sanitized where it is rendered: a newline inside the last error becomes '?', never a
// forged line.
func printDescribe(w io.Writer, name string, entry registry.Entry, loc *time.Location) {
	version := orDash(sanitizePrintable(entry.Version))
	expected := sanitizePrintable(entry.ExpectedVersion)
	fmt.Fprintf(w, "%-12s %s\n", "name", sanitizePrintable(name))
	fmt.Fprintf(w, "%-12s %s\n", "status", sanitizePrintable(entry.Status))
	if entry.PID > 0 {
		fmt.Fprintf(w, "%-12s %d\n", "pid", entry.PID)
	}
	fmt.Fprintf(w, "%-12s %s\n", "node", sanitizePrintable(entry.Node))
	fmt.Fprintf(w, "%-12s %s\n", "version", version)
	if entry.ExpectedVersion != "" {
		fmt.Fprintf(w, "%-12s %s\n", "expected", expected)
		if versionMismatch(entry.Version, entry.ExpectedVersion) {
			fmt.Fprintf(w, "%-12s rollout mismatch: running %s, expected %s\n", "!", version, expected)
		}
	}
	fmt.Fprintf(w, "%-12s %s\n", "call ops", orDash(sanitizePrintable(strings.Join(entry.CallOps, ", "))))
	fmt.Fprintf(w, "%-12s %s\n", "cast ops", orDash(sanitizePrintable(strings.Join(entry.CastOps, ", "))))
	if entry.Concurrency > 1 {
		fmt.Fprintf(w, "%-12s up to %d calls at once\n", "concurrency", entry.Concurrency)
	}
	fmt.Fprintf(w, "%-12s %s\n", "mailbox", describeMailbox(entry))
	// The overload line needs a bound to mean anything: a thrall that reports no limit has refused
	// and dropped nothing by construction, so the line would only repeat zeros it cannot vouch for.
	alerts := registryMailboxAlerts(entry)
	if entry.MailboxMax > 0 || alerts.overloaded() {
		fmt.Fprintf(w, "%-12s %s\n", "overload", describeOverload(alerts))
	}
	if entry.Durable {
		fmt.Fprintf(w, "%-12s %s\n", "durable", describeDurable(entry))
	}
	if entry.PoisonTotal > 0 {
		fmt.Fprintf(w, "%-12s %s terminated after max_deliver handler starts\n", "poison", plural(entry.PoisonTotal, "durable cast"))
	}
	if len(entry.Metadata) > 0 {
		keys := make([]string, 0, len(entry.Metadata))
		for k := range entry.Metadata {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for i, k := range keys {
			label := ""
			if i == 0 {
				label = "metadata"
			}
			fmt.Fprintf(w, "%-12s %s = %s\n", label, sanitizePrintable(k), sanitizePrintable(entry.Metadata[k]))
		}
	}
	if entry.LastError != "" {
		when := time.UnixMilli(entry.LastErrorMs).In(loc).Format("2006-01-02 15:04:05")
		fmt.Fprintf(w, "%-12s %s (%s)\n", "last error", sanitizePrintable(entry.LastError), when)
	}
}

// describeMailbox renders the mailbox line of `aether describe`: the depth against the limit, or,
// when no limit is reported (a thrall or a lord that predates the bounded mailbox), a dash, as in
// `aether ps`: such an entry carries no depth in the bounded mailbox's sense, and printing its zero
// as "0 messages" would state a measurement nobody made.
func describeMailbox(e registry.Entry) string {
	if e.MailboxMax <= 0 {
		return "- (no limit reported)"
	}
	return fmt.Sprintf("%d/%d messages", e.MailboxDepth, e.MailboxMax)
}

// describeOverload renders the overload line of `aether describe`: the calls a full mailbox refused
// and the casts it dropped, plus what the NATS library discarded when it did, or "none".
func describeOverload(a mailboxAlerts) string {
	if !a.overloaded() {
		return "none"
	}
	s := plural(a.refused, "call") + " refused, " + plural(a.dropped, "cast") + " dropped"
	if a.natsDropped > 0 {
		s += ", " + plural(a.natsDropped, "message") + " dropped by the NATS library"
	}
	return s
}

// describeDurable renders the durable line of `aether describe`: the durable consumer's casts
// waiting in the stream, delivered and not yet acknowledged, and redelivered among those.
func describeDurable(e registry.Entry) string {
	return fmt.Sprintf("backlog %d, unacked %d, redelivered %d", e.DurableBacklog, e.DurableAckPending, e.DurableRedelivered)
}

// plural renders a count with its noun, adding an "s" unless the count is one.
func plural[N ~int | ~uint64](n N, noun string) string {
	if n == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", n, noun)
}

// versionMismatch reports a rollout mismatch: the operator declared an expected version and the
// reported version differs from it (a reported-empty version against a set expectation counts).
func versionMismatch(reported, expected string) bool {
	return expected != "" && reported != expected
}

// orDash renders an empty string as a dash, so a blank field reads as "none" rather than a gap.
func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// eventsCmd prints the live lifecycle stream from aether._lord.events (until Ctrl-C).
func eventsCmd(argv []string) {
	fs := flag.NewFlagSet("events", flag.ExitOnError)
	url := fs.String("url", "", "bus address")
	ca, nkey := credFlags(fs)
	_ = fs.Parse(argv)

	ep := resolveEndpoint(*url, "", *ca, *nkey)
	nc := connect(ep)
	defer nc.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	fmt.Println("listening for lifecycle events (Ctrl-C to stop)...")
	_, err := nc.Subscribe(wire.Events, func(m *nats.Msg) {
		if line, ok := formatEvent(m.Data, time.Local); ok {
			fmt.Println(line)
		}
	})
	if err != nil {
		log.Fatalf("subscribe: %v", err)
	}
	<-ctx.Done()
}

// formatEvent renders one lifecycle event as an `aether events` line: its time in loc, the event,
// the thrall's name and its pid. A message that is not a lifecycle event reports false and is
// skipped. The event and the name come off the bus, so they are sanitized where they are rendered,
// before the padding: a forged event can neither repaint the terminal nor split the line.
func formatEvent(data []byte, loc *time.Location) (string, bool) {
	var ev struct {
		Event string `json:"event"`
		Name  string `json:"name"`
		PID   int    `json:"pid"`
		TS    int64  `json:"ts"`
	}
	if json.Unmarshal(data, &ev) != nil {
		return "", false
	}
	ts := time.UnixMilli(ev.TS).In(loc).Format("15:04:05")
	return fmt.Sprintf("%s  %-11s %-12s pid=%d", ts, sanitizePrintable(ev.Event), sanitizePrintable(ev.Name), ev.PID), true
}

// fleetCmd shows the fleet: every lord publishing a health summary on aether._fleet.>. Without
// --watch it collects for a window and prints once; with --watch it redraws until Ctrl-C. Fleet
// health is fire-and-forget, so a one-shot only sees a lord that publishes while it is listening -
// the default window therefore spans a full default publish interval (5s) so every publishing lord
// appears at least once; --watch avoids the wait for continuous monitoring.
func fleetCmd(argv []string) {
	fs := flag.NewFlagSet("fleet", flag.ExitOnError)
	url := fs.String("url", "", "bus address")
	watch := fs.Bool("watch", false, "keep redrawing the fleet until Ctrl-C")
	collect := fs.Duration("for", 6*time.Second, "how long to collect before the one-shot print (span a publish interval)")
	ca, nkey := credFlags(fs)
	_ = fs.Parse(argv)

	ep := resolveEndpoint(*url, "", *ca, *nkey)
	nc := connect(ep)
	defer nc.Close()

	agg := fleet.NewAggregator()
	if _, err := agg.Subscribe(nc); err != nil {
		log.Fatalf("subscribe: %v", err)
	}

	if !*watch {
		time.Sleep(*collect)
		printFleet(os.Stdout, agg.Snapshot())
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fmt.Printf("\n=== fleet @ %s ===\n", time.Now().Format("15:04:05"))
			printFleet(os.Stdout, agg.Snapshot())
		}
	}
}

// printFleet renders one row per node: app, lord id, live/stale, thrall count (ready of total),
// and how long ago its last summary arrived.
func printFleet(w io.Writer, nodes []fleet.NodeView) {
	if len(nodes) == 0 {
		fmt.Fprintln(w, "no lords publishing fleet health (is [observability] fleet_health = true?)")
		return
	}
	fmt.Fprintf(w, "%-16s %-24s %-6s %-14s %s\n", "APP", "LORD", "STATE", "THRALLS", "LAST")
	now := time.Now()
	for _, n := range nodes {
		ready := 0
		for _, th := range n.Thralls {
			if th.Status == "ready" {
				ready++
			}
		}
		state := "live"
		if n.Stale {
			state = "STALE"
		}
		age := now.Sub(time.UnixMilli(n.LastSeen)).Truncate(time.Second)
		nodeLine := fmt.Sprintf("%-16s %-24s %-6s %-14s %s ago",
			n.App, n.LordID, state, fmt.Sprintf("%d (%d ready)", len(n.Thralls), ready), age)
		fmt.Fprintln(w, sanitizePrintable(nodeLine))
		// Per-thrall detail: the version and status that node reports, then the same alert markers as
		// ps (rollout mismatch, a mailbox that turned messages away, poison casts, the last error) -
		// so a fleet-wide rollout, overload or failure is visible without an ssh.
		sorted := append([]fleet.ThrallHealth(nil), n.Thralls...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
		for _, th := range sorted {
			line := fmt.Sprintf("    %-14s %-10s %s", th.Name, th.Status, orDash(th.Version))
			if versionMismatch(th.Version, th.ExpectedVersion) {
				line += "  ! version mismatch (want " + th.ExpectedVersion + ")"
			}
			line += fleetMailboxAlerts(th).markers()
			if th.LastError != "" {
				line += "  ! " + truncate(th.LastError, 40)
			}
			// Verbs go last: the alert markers above keep a stable column, so a rollout or a failure
			// is still something the eye can scan down.
			line += "  " + formatVerbs(th.CallOps, th.CastOps)
			fmt.Fprintln(w, sanitizePrintable(line))
		}
	}
}

// fleetVerbsLimit caps the rendered verbs at this many runes; the untruncated list stays available
// in `aether describe`.
const fleetVerbsLimit = 48

// maxShownOps is how many op names one section shows before it summarises the rest as "+N". Capping
// on whole tokens keeps a long call list from swallowing the cast list behind a blind cut.
const maxShownOps = 4

// formatVerbs renders the handler maps a thrall declared on its heartbeat as
// "call(get) cast(dec, inc)", using the same op names in the same order that `aether describe`
// shows. A thrall that declares no per-op contract (an event manager, an older build) reads as a
// dash rather than a blank column.
func formatVerbs(call, cast []string) string {
	var parts []string
	if s := verbList("call", call); s != "" {
		parts = append(parts, s)
	}
	if s := verbList("cast", cast); s != "" {
		parts = append(parts, s)
	}
	if len(parts) == 0 {
		return "-"
	}
	return truncate(strings.Join(parts, " "), fleetVerbsLimit)
}

// verbList renders one handler map as "label(a, b)". Past maxShownOps names it appends ", +N" so the
// budget is spent on whole names. Empty names (a malformed payload) are skipped, so a bad entry
// cannot render as a bare "label()" and look like a real, empty contract.
func verbList(label string, ops []string) string {
	names := make([]string, 0, len(ops))
	for _, o := range ops {
		if o != "" {
			names = append(names, o)
		}
	}
	if len(names) == 0 {
		return ""
	}
	suffix := ""
	if len(names) > maxShownOps {
		suffix = fmt.Sprintf(", +%d", len(names)-maxShownOps)
		names = names[:maxShownOps]
	}
	return label + "(" + strings.Join(names, ", ") + suffix + ")"
}

// sanitizePrintable replaces control characters in a rendered value. Thrall names, statuses,
// versions, op names, metadata and error text all come off the bus, so a remote (or merely buggy)
// thrall could otherwise emit an ANSI escape, a carriage return or a newline that repaints the
// operator's terminal or forges a table row. Every rune unicode.IsControl reports is replaced: C0,
// DEL and C1 alike, since some terminals read U+009B as "ESC [". A byte that is not valid UTF-8 is
// replaced too, as an 8-bit terminal may read a lone 0x9b the same way. Each replaced rune (or byte)
// becomes one '?', which fmt pads as one column, so a padded table stays aligned.
func sanitizePrintable(s string) string {
	if utf8.ValidString(s) && strings.IndexFunc(s, unicode.IsControl) < 0 {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		i += size
		if unicode.IsControl(r) || (r == utf8.RuneError && size == 1) {
			b.WriteByte('?')
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// truncate shortens a string to at most n runes, appending an ellipsis when it had to cut, so a
// long last-error message stays on one line in a table.
func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n-3]) + "..."
}

// payloadArg returns the JSON payload of a call or cast: the third positional argument, or an empty
// object when there is none. A payload that is not valid JSON is an error, checked before anything
// connects: the envelope could not carry it, and the command must fail rather than send a message
// without it.
func payloadArg(rest []string) (json.RawMessage, error) {
	if len(rest) < 3 {
		return json.RawMessage("{}"), nil
	}
	payload := json.RawMessage(rest[2])
	// Unmarshal validates the whole input before it decodes, and unlike json.Valid it says what is
	// wrong. Its syntax error also counts the bytes read up to the fault, which locates it in a long
	// payload: the offending byte for an invalid character, the last byte for input that ends early.
	if err := json.Unmarshal(payload, new(json.RawMessage)); err != nil {
		var syntax *json.SyntaxError
		if errors.As(err, &syntax) {
			return nil, fmt.Errorf("payload is not valid JSON: %w (byte %d of %d)", err, syntax.Offset, len(payload))
		}
		return nil, fmt.Errorf("payload is not valid JSON: %w", err)
	}
	return payload, nil
}

// castCmd sends a fire-and-forget cast: `aether cast <name> <op> [json-payload]`.
func castCmd(argv []string) {
	fs := flag.NewFlagSet("cast", flag.ExitOnError)
	url := fs.String("url", "", "bus address")
	app := fs.String("app", "", "app namespace (default from endpoint)")
	ca, nkey := credFlags(fs)
	_ = fs.Parse(argv)
	rest := fs.Args()
	if len(rest) < 2 {
		log.Fatal("usage: aether cast <name> <op> [json-payload]")
	}
	name, op := rest[0], rest[1]
	payload, err := payloadArg(rest)
	if err != nil {
		log.Fatalf("cast %s %s: %v", name, op, err)
	}

	ep := resolveEndpoint(*url, *app, *ca, *nkey)
	nc := connect(ep)
	defer nc.Close()

	env := wire.Envelope{V: 1, ID: nats.NewInbox(), Trace: nats.NewInbox(), Kind: wire.KindCast, To: name, Op: op, Payload: payload, TS: time.Now().UnixMilli()}
	data, err := json.Marshal(env)
	if err != nil {
		log.Fatalf("cast %s %s: encode envelope: %v", name, op, err)
	}
	subject, err := identity.CastSubject(nc, ep.App, name, op)
	if err != nil {
		log.Fatalf("cast %v", err)
	}
	if err := nc.Publish(subject, data); err != nil {
		log.Fatalf("publish: %v", err)
	}
	_ = nc.Flush()
	fmt.Printf("cast %s %s sent\n", name, op)
}

// callCmd sends a sync call and prints the reply payload: `aether call <name> <op> [json-payload]`.
// It calls through the Go SDK's Client, so the envelope and the wait for a target that is not up
// yet (--wait) are those of every thrall.
func callCmd(argv []string) {
	fs := flag.NewFlagSet("call", flag.ExitOnError)
	url := fs.String("url", "", "bus address")
	app := fs.String("app", "", "app namespace (default from endpoint)")
	timeout := fs.Duration("timeout", 2*time.Second, "timeout")
	wait := fs.Duration("wait", 0, "how long to wait for the target to come up on the bus, which must already be reachable (0 = fail at once if the target is not up)")
	ca, nkey := credFlags(fs)
	_ = fs.Parse(argv)
	rest := fs.Args()
	if len(rest) < 2 {
		log.Fatal("usage: aether call <name> <op> [json-payload]")
	}
	name, op := rest[0], rest[1]
	payload, err := payloadArg(rest)
	if err != nil {
		log.Fatalf("call %s %s: %v", name, op, err)
	}

	ep := resolveEndpoint(*url, *app, *ca, *nkey)
	nc := connect(ep)
	defer nc.Close()

	announced := false
	reply, err := thrall.NewClient(nc, ep.App).Call(name, op, payload, *timeout,
		thrall.WithWaitForTarget(*wait),
		thrall.OnWaitingForTarget(func(target string, _ time.Duration) {
			if !announced {
				announced = true
				fmt.Fprintf(os.Stderr, "waiting for %s to come up...\n", target)
			}
		}))
	var callErr *thrall.CallError
	switch {
	case errors.As(err, &callErr):
		fmt.Fprintln(os.Stderr, "error: "+describeErrorReply(&wire.WireError{Type: callErr.Type, Code: callErr.Code, Message: callErr.Message}))
		os.Exit(1)
	case err != nil:
		fmt.Fprintf(os.Stderr, "call %s %s: %v\n", name, op, err)
		os.Exit(1)
	}
	// Raw machine output, meant for jq: the payload is printed as the thrall sent it, not sanitized.
	fmt.Println(string(reply))
}

// describeErrorReply renders the error of an error reply for the operator: "<type>: <message>",
// with the refusal code when the thrall declined the request - "refused (insufficient_funds): ...".
// Type, code and message are the thrall's own words decoded from JSON, so a "\u001b" in them is a
// real escape: each is sanitized here, where it becomes text for the operator's terminal.
func describeErrorReply(e *wire.WireError) string {
	switch {
	case e == nil:
		return "error reply without detail"
	case e.Code != "":
		return fmt.Sprintf("%s (%s): %s", sanitizePrintable(e.Type), sanitizePrintable(e.Code), sanitizePrintable(e.Message))
	default:
		return sanitizePrintable(e.Type) + ": " + sanitizePrintable(e.Message)
	}
}

// credFlags registers the shared --ca/--nkey credential flags on a subcommand's flag set.
func credFlags(fs *flag.FlagSet) (ca, nkey *string) {
	return fs.String("ca", "", "CA file for a secured bus (default: "+endpointFile+"/env)"),
		fs.String("nkey", "", "nkey seed file for a secured bus (default: "+endpointFile+"/env)")
}

// dial connects to the bus, applying the endpoint's credentials (CA/nkey) for a secured
// external cluster. It returns the error (no os.Exit) so it can be tested; connect wraps it.
func dial(ep endpoint, more ...nats.Option) (*nats.Conn, error) {
	if ep.Operator {
		seed, err := os.ReadFile(ep.NkeySeed)
		if err != nil {
			return nil, fmt.Errorf("operator identity: %w", err)
		}
		opts, err := identity.Options(wire.OperatorCaller, bytes.TrimSpace(seed))
		if err != nil {
			return nil, err
		}
		return nats.Connect(ep.URL, opts...)
	}
	opts, err := ether.ClientOptions(ep.CA, ep.NkeySeed)
	if err != nil {
		return nil, err
	}
	return nats.Connect(ep.URL, append(opts, more...)...)
}

func connect(ep endpoint, more ...nats.Option) *nats.Conn {
	nc, err := dial(ep, more...)
	if err != nil {
		log.Fatalf("connection to %s failed: %v", ep.URL, err)
	}
	return nc
}

// resolveEndpoint layers each field flag > .aether-endpoint > env (AETHER_NATS_URL / AETHER_APP
// / AETHER_NATS_CA / AETHER_NATS_NKEY_SEED), the last two being the same names the lord injects
// into thralls, so operating a secured cluster needs no extra wiring.
func resolveEndpoint(flagURL, flagApp, flagCA, flagNkey string) endpoint {
	ep := endpoint{URL: flagURL, App: flagApp, CA: flagCA, NkeySeed: flagNkey}
	if data, err := os.ReadFile(endpointFile); err == nil {
		var fromFile endpoint
		if json.Unmarshal(data, &fromFile) == nil {
			if ep.URL == "" {
				ep.URL = fromFile.URL
			}
			if ep.App == "" {
				ep.App = fromFile.App
			}
			if ep.CA == "" {
				ep.CA = fromFile.CA
			}
			// An operator's identity is good for the node that issued it and no other, so it does not
			// go along with a --url that leads elsewhere.
			if ep.NkeySeed == "" && (!fromFile.Operator || ep.URL == fromFile.URL) {
				ep.NkeySeed, ep.Operator = fromFile.NkeySeed, fromFile.Operator
			}
		}
	}
	if ep.URL == "" {
		ep.URL = os.Getenv("AETHER_NATS_URL")
	}
	if ep.App == "" {
		ep.App = os.Getenv("AETHER_APP")
	}
	if ep.CA == "" {
		ep.CA = os.Getenv("AETHER_NATS_CA")
	}
	if ep.NkeySeed == "" {
		ep.NkeySeed = os.Getenv("AETHER_NATS_NKEY_SEED")
	}
	if ep.URL == "" {
		log.Fatalf("unknown bus address - run from a directory with `aether up`, or pass --url")
	}
	return ep
}

// writeOperatorKey issues the operator's identity and stores its seed for the CLI. It returns the
// file's absolute path.
func writeOperatorKey(ids *ether.Identities, app string) (string, error) {
	seed, err := ids.IssueOperator(app)
	if err != nil {
		return "", err
	}
	path, err := filepath.Abs(operatorKeyFile)
	if err != nil {
		return "", err
	}
	// A file left by a node that was killed would keep its own mode, so it makes way first.
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return path, os.WriteFile(path, []byte(seed), 0o600)
}

func writeEndpoint(ep endpoint) {
	data, _ := json.Marshal(ep)
	if err := os.WriteFile(endpointFile, data, 0o644); err != nil {
		log.Printf("failed to write %s: %v", endpointFile, err)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: aether <up|ps|describe|events|fleet|cast|call|down> ...")
	os.Exit(2)
}
