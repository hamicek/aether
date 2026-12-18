package lord

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/BurntSushi/toml"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/obs"
	"github.com/hamicek/aether/sdk/go/schema"
)

// Manifest = the contents of aether.toml (the supervision tree topology).
type Manifest struct {
	App              string    `toml:"app"`
	Strategy         string    `toml:"strategy"` // one_for_one | one_for_all | rest_for_one
	RestartIntensity Intensity `toml:"restart_intensity"`
	// OnGiveUp is what the lord does once it gives up restarting a thrall of the manifest (the
	// restart intensity was exceeded): GiveUpContinue (the default) or GiveUpExit.
	OnGiveUp      string        `toml:"on_give_up"`
	Nats          ether.Config  `toml:"nats"`
	Observability Observability `toml:"observability"`
	Liveness      Liveness      `toml:"liveness"`
	Thralls       []ThrallSpec  `toml:"thrall"`
	Edge          Edge          `toml:"edge"`
	Identity      Identity      `toml:"identity"`
	// Launcher is a program (with arguments) the lord puts in front of every process it starts:
	// manifest thralls, children spawned at runtime and built-in edge servers alike. The lord runs
	// `launcher... <argv of the thrall>` (`sh -c '<cmd>'` for a cmd thrall) and the launcher learns
	// which thrall it starts from AETHER_NAME and AETHER_APP - to confine it, say, before it execs it.
	// It is a policy of the deployment: a thrall cannot opt out of it, and a spawn request cannot
	// name another. Empty = no launcher.
	//
	// What the launcher has to keep to:
	//   - It execs the thrall, so the PID the lord supervises is the thrall's, or it stays the thrall's
	//     parent in the same process group and session (no setsid), waits for it and exits with its
	//     status; only the PID is then the launcher's. The lord stops and measures the process group it
	//     put the launcher in, so a thrall moved out of the group is out of its reach.
	//   - It ends its own option parsing where its arguments end (close the argv with "--"). What follows
	//     is the thrall's argv, and a thrall chooses the exec of a child it spawns.
	//   - If it picks a profile by AETHER_NAME, it keeps a separate, stricter set for runtime children,
	//     which carry AETHER_DYNAMIC=1 (wire.EnvDynamic): their name is chosen by whoever asked for them.
	//   - It resolves the program of an exec itself; the lord does not look it up.
	Launcher []string `toml:"launcher"`
}

// Observability configures the runtime's telemetry. An empty MetricsAddr keeps the
// Prometheus endpoint off (opt-in), so plain runs stay free of an open HTTP port.
type Observability struct {
	MetricsAddr string `toml:"metrics_addr"` // host:port for the Prometheus /metrics endpoint (empty = disabled)
	// Dashboard serves the read-only observer dashboard (live supervision tree + event stream)
	// on the same HTTP server as /metrics; it therefore requires MetricsAddr. Off by default.
	Dashboard bool `toml:"dashboard"`
	// FleetHealth makes the lord publish a curated health summary of itself on aether._fleet.>
	// (wire.FleetHealth) so a fleet-wide aggregator can show the whole network. It needs no HTTP
	// port - only the bus - and is independent of the dashboard. Off by default (opt-in).
	FleetHealth bool `toml:"fleet_health"`
	// FleetHealthIntervalMs is how often the fleet summary is published. Default 5000 (the fleet is
	// a coarser view than per-node metrics); ignored when FleetHealth is false.
	FleetHealthIntervalMs int `toml:"fleet_health_interval_ms"`
	// MetadataLabels is the allowlist of thrall metadata keys projected onto the per-thrall Prometheus
	// metrics as labels (e.g. ["site", "criticality"]) - opt-in, because metadata is deliberately kept
	// off the labels by default: a high-cardinality value (a PLC address, an id) would explode the
	// series count. Only these keys become labels; every per-thrall series carries all of them (empty
	// for a thrall that lacks the key) so the label set stays consistent. Keep it to low-cardinality
	// keys. Empty = today's behaviour (only the name label).
	MetadataLabels []string `toml:"metadata_labels"`
}

// Liveness tunes how fast a hung-but-alive thrall is detected. The interval is propagated to the
// thralls (they heartbeat at it) and the lord derives its reaper threshold from the same values,
// so the two never drift. Defaults preserve the historical 2s / 3 misses (~6s).
type Liveness struct {
	HeartbeatIntervalMs int `toml:"heartbeat_interval_ms"` // how often a thrall heartbeats (default 2000)
	StaleAfterMisses    int `toml:"stale_after_misses"`    // missed intervals before "stale" (default 3)
}

// What the lord does after giving up on a thrall of the manifest. Either way the give-up itself
// is logged, counted (aether_gave_up_total) and emitted as a gave_up event.
const (
	// GiveUpContinue leaves the thrall down and carries on supervising the rest of the node. A
	// node that is not under a process supervisor has nothing better to do: exiting would take
	// the healthy thralls down with nobody to bring anything back. The price is a node that is
	// "up" for whatever watches the lord while part of it is dead until someone steps in.
	GiveUpContinue = "continue"
	// GiveUpExit is the OTP answer: a supervisor that cannot keep its children alive stops them
	// all and fails itself, so that the supervisor above it decides. The lord drains the node and
	// `aether up` exits non-zero. For a node whose lord is itself supervised (systemd with
	// Restart=always, a container restart policy), which then starts the whole node afresh.
	GiveUpExit = "exit"
)

// Intensity = the restart-intensity window (max restarts within a given time).
type Intensity struct {
	Max      int `toml:"max"`
	WithinMs int `toml:"within_ms"`
}

// Edge groups the built-in edge servers: processes whose input arrives from outside the ether
// (a push, e.g. HTTP) rather than from a mailbox (a pull). Each edge is spawned and supervised
// as an ordinary thrall; the runtime that translates the external protocol into ether call/cast
// is built into the aether binary (the internal `_edge` subcommand), so it does not multiply
// across the language SDKs.
type Edge struct {
	HTTP []EdgeHTTPSpec `toml:"http"` // [[edge.http]] - HTTP ingress servers
}

// EdgeHTTPSpec = one HTTP ingress server. It binds a single OS port (singleton fit) and maps
// HTTP routes to a thrall operation over the ether.
type EdgeHTTPSpec struct {
	Name string `toml:"name"` // unique name; the edge is supervised under it
	Addr string `toml:"addr"` // host:port to bind (e.g. ":8080")
	// Routes maps a "METHOD /path" key to a target thrall operation, e.g.
	//   route."POST /increment" = { thrall = "counter", op = "increment", kind = "cast" }
	Routes map[string]EdgeRoute `toml:"route"`
}

// EdgeRoute = a single HTTP route's target on the ether.
type EdgeRoute struct {
	Thrall string `toml:"thrall"` // target thrall name
	Op     string `toml:"op"`     // operation invoked on the thrall
	Kind   string `toml:"kind"`   // call (wait for reply -> body) | cast (fire-and-forget -> 202); default call
	// Schema is an optional path to a JSON Schema (relative to the manifest). When set, the edge
	// validates the request body against it and rejects a malformed body with a 400 before the
	// message reaches the ether. Empty = today's "is it valid JSON" check only.
	Schema string `toml:"schema"`

	// schemaJSON is the schema's content, read and compile-checked at manifest load (so a bad
	// schema fails fast) and inlined into the runtime spec - the edge process does not re-read it.
	schemaJSON string
}

// ThrallSpec = a single child in the manifest.
type ThrallSpec struct {
	Name string `toml:"name"`
	// Cmd is a shell command line: the lord runs it as `sh -c '<cmd>'`, so it may use environment
	// variables, quoting and the rest of shell syntax. Exclusive with Exec.
	Cmd string `toml:"cmd"`
	// Exec is the thrall's argv - the program and its arguments, run directly without a shell, so
	// they reach the program exactly as written (spaces, quotes and `$` included). For a host with no
	// shell, or a thrall that must not depend on one. Exclusive with Cmd. The program is resolved like
	// exec.LookPath does: an absolute path, a path relative to the lord's working directory, or a name
	// on the lord's PATH. Behind a Launcher it is the launcher that resolves it; an absolute path is
	// then the safe choice.
	Exec     []string `toml:"exec"`
	Restart  string   `toml:"restart"`  // permanent | transient | temporary
	Scope    string   `toml:"scope"`    // local | singleton
	Replicas int      `toml:"replicas"` // >1 -> queue group (a pool of workers)
	Durable  bool     `toml:"durable"`  // true -> casts go through JetStream (survive a crash)

	// EventLog opts the thrall into an event-sourcing log: a separate RETENTION stream the
	// thrall appends events to and replays in init to rebuild state. Independent of Durable.
	EventLog         bool  `toml:"event_log"`
	EventLogMaxMsgs  int64 `toml:"event_log_max_msgs"`   // 0 = unbounded (message count)
	EventLogMaxAgeMs int64 `toml:"event_log_max_age_ms"` // 0 = unbounded (age)
	// EventLogDedupWindowMs bounds how long JetStream remembers a Nats-Msg-Id for dedup. 0 uses
	// wire.DefaultEventLogDedupWindowMs. Raise it if command-key idempotence must survive slow
	// retries (the trade-off is a larger dedup index).
	EventLogDedupWindowMs int64 `toml:"event_log_dedup_window_ms"`

	// Fencing opts the thrall out of lord-liveness fencing when set to false (a *bool so an unset
	// field defaults to on). By default every thrall self-terminates when it can no longer verify
	// its lord's KV lease (AE-031); on a shared external bus a KV hiccup then reaps the whole tree.
	// Set fencing = false for a thrall whose orphan is harmless (a stateless / read-only poller) so
	// a bus blip does not take it down - at the cost that it MAY outlive its lord. It does not
	// affect singleton fencing (a singleton still self-exits on losing its lock).
	Fencing *bool `toml:"fencing"`

	// EventLogUse declares what the event log is for, so the lord can turn the retention footgun
	// (a bound truncates a replayed log - there is no snapshot) from a warning into an invariant:
	// "rebuild" + a retention bound is a config error (fail-fast); "audit" + a bound is fine (no
	// warning). Unset keeps today's warning. Values: "" | "rebuild" | "audit".
	EventLogUse string `toml:"event_log_use"`

	// MailboxMax and MailboxMaxBytes bound the thrall's mailbox by message count and by bytes: a call
	// that does not fit is refused with "overloaded", a cast is dropped and counted (see
	// wire.DefaultMailboxMax). MaxDeliver is how many handler starts a durable cast gets before the
	// thrall gives it up as poison (see wire.DefaultMaxDeliver); it means nothing without Durable.
	// 0 leaves a limit to the thrall's environment: a value the lord itself was started with, else
	// the SDK default. A negative value is a config error.
	MailboxMax      int   `toml:"mailbox_max"`
	MailboxMaxBytes int64 `toml:"mailbox_max_bytes"`
	MaxDeliver      int   `toml:"max_deliver"`

	// Calls names the thralls this one may call and cast to: "memory", "registry:describe" for a
	// single operation, "*" for every thrall. Grants adds rights beyond that (see the grant
	// constants). Both need [identity] enabled; with it, what is not listed is refused.
	Calls  []string `toml:"calls"`
	Grants []string `toml:"grants"`

	// Metadata is free-form deployment tags for the thrall - site, PLC address, protocol, criticality
	// - a fact about where and how this instance is deployed, which the operator owns and the code
	// does not. The lord attaches it to the thrall's registry entry and fleet summary directly (it is
	// not round-tripped through the thrall), so `aether ps` / `describe` / `fleet` and an application
	// dashboard can key off it. It is deliberately NOT mapped to Prometheus labels: a high-cardinality
	// value (a PLC address, an id) would explode the series count. Optional.
	Metadata map[string]string `toml:"metadata"`

	// ExpectedVersion is the build the operator declares SHOULD run here. The lord compares it against
	// the version the thrall reports in its self-description (AE-079) and raises a rollout mismatch
	// alarm when they differ - catching a stale binary shipped with the right manifest. It is the
	// operator's intent (contrast the thrall's own Version, a fact about the code), so it lives in the
	// manifest and is attached lord-side, never round-tripped through the thrall. Empty = no check.
	ExpectedVersion string `toml:"expected_version"`
}

// fencingEnabled reports whether the thrall takes part in lord-liveness fencing (the default). An
// unset field (nil) means on; only an explicit fencing = false opts out.
func fencingEnabled(spec ThrallSpec) bool { return spec.Fencing == nil || *spec.Fencing }

// LoadManifest reads, parses, fills in the defaults and validates aether.toml. Keys it does not know
// are logged as a warning (see unknownKeys).
func LoadManifest(path string) (*Manifest, error) {
	var m Manifest
	md, err := toml.DecodeFile(path, &m)
	if err != nil {
		return nil, err
	}
	// Before the validation: a misspelt key is often the reason why it fails.
	if unknown := unknownKeys(md); len(unknown) > 0 {
		obs.NewLogger().With(slog.String("component", "lord"), slog.String("app", m.App)).
			Warn("the manifest has keys this lord does not know - they have no effect (a typo, or a setting of a newer version)",
				slog.String("manifest", path), slog.String("keys", strings.Join(unknown, ", ")))
	}
	m.applyDefaults()
	if err := m.validate(); err != nil {
		return nil, err
	}
	if err := m.loadEdgeSchemas(filepath.Dir(path)); err != nil {
		return nil, err
	}
	return &m, nil
}

// unknownKeys lists the manifest keys that landed in no field, in file order and each once ("thrall.exce"
// for every [[thrall]] that has it). An unknown table is listed by its own name, without its content.
// A key of a free-form map (a thrall's metadata) is known by definition.
//
// They are worth a warning because a key that is silently skipped can be one the operator relies on: a
// lord that does not know a launcher runs the thralls without it. They are not an error, so that a
// manifest written for a newer lord, or carrying another tool's keys, still starts.
func unknownKeys(md toml.MetaData) []string {
	var unknown []string
	for _, key := range md.Undecoded() {
		name := key.String()
		covered := slices.ContainsFunc(unknown, func(known string) bool {
			return name == known || strings.HasPrefix(name, known+".")
		})
		if !covered {
			unknown = append(unknown, name)
		}
	}
	return unknown
}

// loadEdgeSchemas resolves each edge route's optional schema path (relative to the manifest),
// reads it, and compile-checks it, so a missing or invalid schema fails the load rather than the
// first request or a spawned edge process. The content is inlined into the route for transport.
func (m *Manifest) loadEdgeSchemas(dir string) error {
	for i := range m.Edge.HTTP {
		spec := &m.Edge.HTTP[i]
		for key, route := range spec.Routes {
			if route.Schema == "" {
				continue
			}
			content, err := os.ReadFile(filepath.Join(dir, route.Schema))
			if err != nil {
				return fmt.Errorf("edge %q route %q: schema: %w", spec.Name, key, err)
			}
			if _, err := schema.Compile(content); err != nil {
				return fmt.Errorf("edge %q route %q: schema %q: %w", spec.Name, key, route.Schema, err)
			}
			route.schemaJSON = string(content)
			spec.Routes[key] = route // map values are copies; write the filled route back
		}
	}
	return nil
}

func (m *Manifest) applyDefaults() {
	if m.Strategy == "" {
		m.Strategy = "one_for_one"
	}
	if m.Nats.Mode == "" {
		m.Nats.Mode = "embedded"
	}
	if m.OnGiveUp == "" {
		m.OnGiveUp = GiveUpContinue
	}
	// Liveness: clamp the interval (non-positive -> default, too-small -> floor) and default the
	// miss count, so a missing or nonsensical [liveness] section keeps today's 2s / 3-miss behaviour.
	m.Liveness.HeartbeatIntervalMs = obs.ClampHeartbeatIntervalMs(m.Liveness.HeartbeatIntervalMs)
	if m.Liveness.StaleAfterMisses <= 0 {
		m.Liveness.StaleAfterMisses = 3
	}
	// Fleet health: default the publish interval (non-positive -> 5s) and floor it, so an enabled
	// but unset (or nonsensical) interval keeps a sane cadence. Only meaningful when FleetHealth is on.
	if m.Observability.FleetHealthIntervalMs <= 0 {
		m.Observability.FleetHealthIntervalMs = 5000
	} else if m.Observability.FleetHealthIntervalMs < 500 {
		m.Observability.FleetHealthIntervalMs = 500
	}
	for i := range m.Thralls {
		if m.Thralls[i].Restart == "" {
			m.Thralls[i].Restart = "permanent"
		}
		if m.Thralls[i].Scope == "" {
			m.Thralls[i].Scope = "local"
		}
	}
	// Edge routes default to call (request/reply -> body); cast is opt-in per route.
	for i := range m.Edge.HTTP {
		for key, r := range m.Edge.HTTP[i].Routes {
			if r.Kind == "" {
				r.Kind = "call"
				m.Edge.HTTP[i].Routes[key] = r
			}
		}
	}
}

// validate rejects a structurally parseable but semantically broken manifest. It runs after
// applyDefaults, so defaulted fields (route kind, thrall scope) are already in place. A returned
// error fails `aether up` loudly, the same as an unparseable manifest.
func (m *Manifest) validate() error {
	// The [nats] section owns its own validity (mode enum, leaf constraints); the ether package
	// is the single place that knows it, so we delegate rather than duplicate the rules here.
	if err := m.Nats.Validate(); err != nil {
		return err
	}
	// A leaf spoke exports its data plane as aether.<app>.>, so the top-level app must be present -
	// caught here at load rather than later when the embedded server is built.
	if m.Nats.Leaf != nil && m.App == "" {
		return fmt.Errorf("nats.leaf requires a top-level app (the leaf exports aether.<app>.>)")
	}
	// An empty launcher list is a typo for no launcher at best; refuse it rather than guess. A program
	// that is not there would fail every start, so the load rejects it like a missing exec program.
	if m.Launcher != nil {
		if len(m.Launcher) == 0 || m.Launcher[0] == "" {
			return errors.New("launcher must start with a program")
		}
		if _, err := exec.LookPath(m.Launcher[0]); err != nil {
			return fmt.Errorf("launcher: %w", err)
		}
	}
	switch m.OnGiveUp {
	case GiveUpContinue, GiveUpExit:
	default:
		return fmt.Errorf("on_give_up = %q is invalid (use %q or %q)", m.OnGiveUp, GiveUpContinue, GiveUpExit)
	}
	// The app sits in the subject's app position (aether.<app>.…); a leading underscore is reserved
	// for the runtime's own channels there (aether._lord.…, aether._fleet.…), so an app named that
	// way would collide with supervision or fleet traffic. Reject it rather than route into them.
	if strings.HasPrefix(m.App, "_") {
		return fmt.Errorf("app %q must not start with \"_\" (reserved for the runtime's own channels)", m.App)
	}
	// Fleet health publishes on aether._fleet.<app>.<lord>; an empty app makes that subject malformed
	// and the publish a silent no-op, so require the app when the feature is on.
	if m.Observability.FleetHealth && m.App == "" {
		return fmt.Errorf("observability: fleet_health = true requires a top-level app (it publishes on aether._fleet.<app>.<lord>)")
	}
	// metadata_labels become Prometheus label names; an empty one is malformed, and "name"/"status"
	// are already used by the per-thrall and per-status series, so allowing them would silently
	// overwrite an existing label. Reject both rather than corrupt the exposition.
	for _, key := range m.Observability.MetadataLabels {
		if key == "" {
			return fmt.Errorf("observability: metadata_labels contains an empty key")
		}
		if key == "name" || key == "status" {
			return fmt.Errorf("observability: metadata_labels %q is reserved (used by the built-in metric labels)", key)
		}
	}
	// Names must be unique across thralls and edge servers - they share the supervision namespace
	// (registry key, control subject, fencing) and a collision would cross their wires.
	seen := make(map[string]string) // name -> where it was first defined
	for _, t := range m.Thralls {
		if t.Name == "" {
			return fmt.Errorf("thrall with empty name")
		}
		if where, dup := seen[t.Name]; dup {
			return fmt.Errorf("duplicate name %q (already used by %s)", t.Name, where)
		}
		seen[t.Name] = "thrall"

		if err := validateStart(t.Cmd, t.Exec); err != nil {
			return fmt.Errorf("thrall %q: %w", t.Name, err)
		}
		// A program that is not there would only show up as a restart loop of failed starts, so the
		// load rejects it where the operator wrote it. Behind a launcher it is the launcher that looks
		// the program up, possibly in another root, mount namespace or PATH, so what the lord sees here
		// would say nothing: it could refuse a valid manifest as easily as pass a broken one.
		if len(t.Exec) > 0 && len(m.Launcher) == 0 {
			if _, err := exec.LookPath(t.Exec[0]); err != nil {
				return fmt.Errorf("thrall %q: exec: %w", t.Name, err)
			}
		}

		// event_log_use declares intent so a retention bound on a rebuild log is a config error,
		// not a silent-corruption warning nobody reads.
		if err := validateEventLogUse(t.EventLog, t.EventLogUse); err != nil {
			return fmt.Errorf("thrall %q: %w", t.Name, err)
		}
		if t.EventLogUse == "rebuild" && (t.EventLogMaxMsgs > 0 || t.EventLogMaxAgeMs > 0) {
			return fmt.Errorf("thrall %q: event_log_use = \"rebuild\" with a retention bound (event_log_max_msgs / event_log_max_age_ms) truncates the rebuild - there is no snapshot; drop the bound, or set event_log_use = \"audit\" if the log is not a rebuild source", t.Name)
		}
		// Deployment metadata: an empty key is a config typo (it renders as a blank tag) - reject it
		// rather than carry a nameless value into the registry and dashboards.
		if _, has := t.Metadata[""]; has {
			return fmt.Errorf("thrall %q: metadata has an empty key", t.Name)
		}
		if err := validateMailboxLimits(t.MailboxMax, t.MailboxMaxBytes, t.MaxDeliver); err != nil {
			return fmt.Errorf("thrall %q: %w", t.Name, err)
		}
	}
	addrs := make(map[string]string) // addr -> edge server that bound it first
	for _, e := range m.Edge.HTTP {
		if e.Name == "" {
			return fmt.Errorf("edge.http server with empty name")
		}
		if where, dup := seen[e.Name]; dup {
			return fmt.Errorf("duplicate name %q (already used by %s)", e.Name, where)
		}
		seen[e.Name] = "edge.http"
		if e.Addr == "" {
			return fmt.Errorf("edge.http %q: empty addr", e.Name)
		}
		// Two servers on one addr would both parse but the second crash-loops on net.Listen; reject early.
		if other, dup := addrs[e.Addr]; dup {
			return fmt.Errorf("edge.http %q: addr %q already used by %q", e.Name, e.Addr, other)
		}
		addrs[e.Addr] = e.Name
		if len(e.Routes) == 0 {
			return fmt.Errorf("edge.http %q: no routes", e.Name)
		}
		for key, r := range e.Routes {
			if err := validateRouteKey(key); err != nil {
				return fmt.Errorf("edge.http %q: route %q: %w", e.Name, key, err)
			}
			if r.Thrall == "" || r.Op == "" {
				return fmt.Errorf("edge.http %q: route %q: thrall and op are required", e.Name, key)
			}
			// The target must be a declared thrall - not an edge server, and not a typo. Edge routes
			// are validated at load, before any thrall starts, so this turns a misspelt thrall =
			// "countr" into a load-time error rather than a runtime timeout / unknown_op. A thrall
			// spawned dynamically at runtime is not in the manifest, so a static route may only target
			// a statically declared thrall - that is the intended constraint, not an oversight.
			if kind, ok := seen[r.Thrall]; !ok || kind != "thrall" {
				return fmt.Errorf("edge.http %q: route %q: thrall %q is not a declared thrall (%s)", e.Name, key, r.Thrall, declaredThrallsHint(m.Thralls))
			}
			if r.Kind != "call" && r.Kind != "cast" {
				return fmt.Errorf("edge.http %q: route %q: kind must be call or cast, got %q", e.Name, key, r.Kind)
			}
		}
	}
	return m.validateIdentity()
}

// validateEventLogUse checks the declared purpose of an event log, of a manifest thrall and of a
// runtime child alike.
func validateEventLogUse(eventLog bool, use string) error {
	switch use {
	case "", "rebuild", "audit":
	default:
		return fmt.Errorf("event_log_use = %q is invalid (use \"rebuild\" or \"audit\")", use)
	}
	if use != "" && !eventLog {
		return errors.New("event_log_use requires event_log = true")
	}
	return nil
}

// validateStart checks how a thrall is started: by exactly one of a shell command (cmd) and an argv
// (exec), and an argv that names its program. The same rule guards a manifest thrall and a child
// spawned at runtime. It does not look the program up: the manifest load does that itself, and a runtime
// child's program is looked up when its process starts.
//
// A program that starts with "-" is refused because the argv follows the launcher's own arguments: a
// launcher that is still parsing options would take it for one more of its own, and a spawn request
// could reconfigure the confinement it is about to be put into. No real program needs such a name.
func validateStart(cmd string, argv []string) error {
	switch {
	case cmd != "" && len(argv) > 0:
		return errors.New("cmd and exec are mutually exclusive")
	case cmd == "" && len(argv) == 0:
		return errors.New("cmd or exec is required")
	case len(argv) > 0 && argv[0] == "":
		return errors.New("exec must start with a program")
	case len(argv) > 0 && strings.HasPrefix(argv[0], "-"):
		return fmt.Errorf("exec must start with a program, not an option (%q)", argv[0])
	}
	return nil
}

// validateMailboxLimits rejects a negative mailbox limit or poison threshold. Zero is valid and means
// "not set here". The same rule guards a manifest thrall and a child spawned at runtime: the SDKs
// ignore a value that is not a positive integer, so a negative one would otherwise vanish silently
// into the default instead of failing where the operator wrote it.
func validateMailboxLimits(mailboxMax int, mailboxMaxBytes int64, maxDeliver int) error {
	switch {
	case mailboxMax < 0:
		return fmt.Errorf("mailbox_max = %d must not be negative (0 = default)", mailboxMax)
	case mailboxMaxBytes < 0:
		return fmt.Errorf("mailbox_max_bytes = %d must not be negative (0 = default)", mailboxMaxBytes)
	case maxDeliver < 0:
		return fmt.Errorf("max_deliver = %d must not be negative (0 = default)", maxDeliver)
	}
	return nil
}

// declaredThrallsHint lists the manifest's thrall names (in declaration order) for a "did you mean"
// hint when an edge route targets a name that is not one of them - so a typo is diagnosed without
// scrolling back through the manifest. Falls back to a plain note when no thralls are declared.
func declaredThrallsHint(thralls []ThrallSpec) string {
	if len(thralls) == 0 {
		return "no thralls are declared"
	}
	names := make([]string, 0, len(thralls))
	for _, t := range thralls {
		names = append(names, t.Name)
	}
	return "declared: " + strings.Join(names, ", ")
}

// validateRouteKey checks a route key of the form "METHOD /path" (e.g. "POST /increment").
func validateRouteKey(key string) error {
	method, path, ok := strings.Cut(key, " ")
	if !ok {
		return fmt.Errorf("expected \"METHOD /path\"")
	}
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
		http.MethodPatch, http.MethodDelete, http.MethodOptions:
	default:
		return fmt.Errorf("unsupported HTTP method %q", method)
	}
	if !strings.HasPrefix(path, "/") {
		return fmt.Errorf("path must start with \"/\"")
	}
	return nil
}
