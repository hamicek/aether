// Package lord implements the supervisor: it reads the manifest, spawns thralls as
// OS processes, watches them and restarts them per strategy (one_for_one /
// one_for_all / rest_for_one). Restart decisions go through a SINGLE supervisor loop,
// so there are no races; stale exit events are recognized by the process generation.
package lord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/edge"
	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/lordlease"
	"github.com/hamicek/aether/internal/obs"
	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/internal/singleton"
	"github.com/hamicek/aether/internal/wire"
)

const (
	singletonRetry = 500 * time.Millisecond
	singletonRenew = 1 * time.Second
	// lordLeaseRenew is how often the lord republishes its liveness lease. It is independent
	// of the (configurable, possibly disabled) heartbeat reaper: the lease must be renewed
	// unconditionally, or every thrall would falsely fence itself when heartbeats are off.
	lordLeaseRenew = 1 * time.Second
	// lordLeaseTakeoverWait is how long the lord watches an existing lease at startup before
	// deciding whether it is being renewed (a live competing lord to refuse) or stale (a dead
	// predecessor it may take over). It exceeds lordLeaseRenew so at least one renewal tick lands.
	lordLeaseTakeoverWait = lordLeaseRenew + 500*time.Millisecond

	// backlogPollInterval is how often the lord samples durable consumer backlogs.
	backlogPollInterval = 2 * time.Second

	// procStatsPollInterval is how often the lord samples each thrall's RSS and CPU.
	procStatsPollInterval = 2 * time.Second
)

// exit reports the end of one process generation (sent by the watcher), or a generation that never
// came to be because its process could not be started again (sent by restartChild).
type exit struct {
	ch       *child
	gen      uint64
	abnormal bool
	startErr error // why the process did not start (nil = it ran and ended)
}

// Lord supervises a set of thralls under a single strategy (a supervision node).
type Lord struct {
	manifest  *Manifest
	ether     *ether.Ether
	reg       *registry.Registry
	locks     *singleton.Manager
	lordLease *lordlease.Manager
	lordEpoch uint64 // this lord's liveness epoch, injected into every thrall it spawns
	children  []*child
	id        string
	log       *slog.Logger
	metrics   *lordMetrics
	httpSrv   *http.Server
	sse       *sseHub // fans lifecycle events out to dashboard clients (nil = dashboard disabled)

	// thrallCA and thrallNkeySeed are the bus credentials every child the lord spawns runs with:
	// manifest thralls, built-in edges and children started at runtime alike. New resolves them
	// once from ClientCredentials(RoleThrall), which picks the source by how the bus is secured
	// ([nats.security] on a secured embedded bus, [nats.tls]/[nats.auth] on an external one).
	// Every child takes them from here and never from the manifest's fields directly: the raw
	// tls/auth fields are empty on a secured embedded bus, and a child built from them could not
	// join it. Empty paths (an unsecured bus) inject nothing.
	thrallCA       string
	thrallNkeySeed string

	exits chan exit // watchers -> supervisor loop; serializes restart decisions

	// failed carries the reason the lord stopped supervising of its own accord (see Failed). It
	// holds at most one value: the first give-up that ends the node.
	failed   chan error
	failOnce sync.Once

	appCtx     context.Context
	appCancel  context.CancelFunc
	procCtx    context.Context
	procCancel context.CancelFunc
	draining   atomic.Bool

	// startMu makes "is the lord draining?" and "start a process" one step (see startProcess): a
	// start holds it for reading, Stop takes it for writing to set draining. Once Stop has it, every
	// process that will ever run has been started and is in children, so the drain misses none.
	startMu sync.RWMutex

	// deliveryLedgerReady is set once the delivery ledger bucket exists (see provisionDeliveryLedger),
	// so later durable children skip the lookup. It stays unset after a failed attempt, which lets
	// the next durable child (a dynamic spawn) try again.
	deliveryLedgerReady atomic.Bool

	// childrenMu guards the children slice. Static children are appended once in New;
	// dynamic children (ctx.StartChild) are appended/removed at runtime from the control
	// callback goroutine, so every reader/writer of the slice takes this lock.
	childrenMu sync.RWMutex

	mu       sync.Mutex
	ready    map[string]bool
	stale    map[string]bool      // thralls currently flagged as heartbeat-missed
	lastSeen map[string]time.Time // last heartbeat per thrall (for miss detection)

	// Liveness status writes (ready/stale) are ordered by a version stamped under mu at the
	// moment the decision is made, then applied to the registry outside mu (registry I/O must
	// not run under mu). statusApplied records the last version written per thrall, so a write
	// carrying an older version - reordered by goroutine scheduling - is dropped and the
	// registry converges to the last decision instead of getting stuck on a stale status.
	statusSeq     uint64 // monotonic, incremented under mu
	statusMu      sync.Mutex
	statusApplied map[string]uint64

	// edgeOpWarned records which (edge, route) mismatches the async op-validation has already
	// logged, so an edge route pointing at an operation its thrall does not report warns once
	// rather than on every heartbeat. Guarded by edgeWarnMu.
	edgeWarnMu   sync.Mutex
	edgeOpWarned map[string]bool

	// versionWarned records which rollout mismatches have already been logged, keyed by
	// name + reported version, so a mismatch warns once (and re-warns if the reported version
	// changes). Guarded by versionWarnMu.
	versionWarnMu sync.Mutex
	versionWarned map[string]bool

	// heartbeat miss-detection tuning (defaults from the constants; tests shorten them).
	hbMissAfter  time.Duration // no heartbeat for this long -> stale
	hbCheckEvery time.Duration // how often the reaper checks

	backlogPollEvery   time.Duration // how often durable consumer backlogs are sampled
	procStatsPollEvery time.Duration // how often thrall RSS/CPU are sampled
	fleetHealthEvery   time.Duration // how often the fleet health summary is published (opt-in)
}

// New creates the root lord from a manifest.
func New(m *Manifest, eth *ether.Ether) (*Lord, error) {
	reg, err := registry.Open(eth.State())
	if err != nil {
		return nil, err
	}
	locks, err := singleton.Open(eth.State())
	if err != nil {
		return nil, err
	}
	leases, err := lordlease.Open(eth.State())
	if err != nil {
		return nil, err
	}
	procCtx, procCancel := context.WithCancel(context.Background())
	host, _ := os.Hostname()
	// Reaper timing derives from the manifest liveness config, the same interval injected into
	// thralls, so the reaper and thralls never drift. Clamp here too (not only in applyDefaults)
	// so New is robust to a manifest built directly, without LoadManifest.
	intervalMs := obs.ClampHeartbeatIntervalMs(m.Liveness.HeartbeatIntervalMs)
	misses := m.Liveness.StaleAfterMisses
	if misses <= 0 {
		misses = 3
	}
	hbInterval := time.Duration(intervalMs) * time.Millisecond
	// Resolved once for every child the lord spawns; see thrallCA for why.
	thrallCA, thrallNkeySeed := m.Nats.ClientCredentials(ether.RoleThrall)
	l := &Lord{
		manifest:           m,
		thrallCA:           thrallCA,
		thrallNkeySeed:     thrallNkeySeed,
		ether:              eth,
		reg:                reg,
		locks:              locks,
		lordLease:          leases,
		id:                 fmt.Sprintf("%s-%d", host, os.Getpid()),
		log:                obs.NewLogger().With(slog.String("component", "lord"), slog.String("app", m.App)),
		metrics:            newLordMetrics(),
		exits:              make(chan exit, len(m.Thralls)+8),
		failed:             make(chan error, 1),
		procCtx:            procCtx,
		procCancel:         procCancel,
		ready:              map[string]bool{},
		stale:              map[string]bool{},
		lastSeen:           map[string]time.Time{},
		statusApplied:      map[string]uint64{},
		edgeOpWarned:       map[string]bool{},
		versionWarned:      map[string]bool{},
		hbMissAfter:        hbInterval * time.Duration(misses),
		hbCheckEvery:       hbInterval,
		backlogPollEvery:   backlogPollInterval,
		procStatsPollEvery: procStatsPollInterval,
		fleetHealthEvery:   time.Duration(m.Observability.FleetHealthIntervalMs) * time.Millisecond,
	}
	// Project the allowlisted thrall metadata onto the per-thrall metric labels (a no-op when
	// metadata_labels is empty). Set after construction so the closure can read l.manifest / children.
	l.metrics.labelsFor = l.enrichedLabels
	for _, spec := range m.Thralls {
		l.children = append(l.children, &child{
			spec:         spec,
			launcher:     m.Launcher,
			natsURL:      eth.URL(),
			app:          m.App,
			caPath:       l.thrallCA,
			nkeySeed:     l.thrallNkeySeed,
			hbIntervalMs: intervalMs,
		})
	}
	// Built-in edge servers become children too: each is spawned as the internal `aether _edge`
	// subcommand and supervised as a singleton (it binds an OS port), so it inherits the same
	// spawn/heartbeat/drain/fencing machinery as any thrall.
	if len(m.Edge.HTTP) > 0 {
		exe, err := os.Executable()
		if err != nil {
			return nil, fmt.Errorf("locate aether binary for edge servers: %w", err)
		}
		for _, espec := range m.Edge.HTTP {
			specJSON, err := json.Marshal(edgeSpecToRuntime(espec))
			if err != nil {
				return nil, fmt.Errorf("edge %q: encode spec: %w", espec.Name, err)
			}
			l.children = append(l.children, &child{
				spec: ThrallSpec{
					Name:    espec.Name,
					Exec:    []string{exe, "_edge"},
					Restart: "permanent",
					Scope:   "singleton",
					Calls:   edgeCallsIf(m.Identity.Enabled, espec),
				},
				launcher:     m.Launcher,
				natsURL:      eth.URL(),
				app:          m.App,
				caPath:       l.thrallCA,
				nkeySeed:     l.thrallNkeySeed,
				hbIntervalMs: intervalMs,
				edgeSpecJSON: string(specJSON),
			})
		}
	}
	if m.Identity.Enabled && eth.Identities() == nil {
		return nil, errors.New("identity: the bus was started without identities")
	}
	for _, ch := range l.children {
		if err := l.issueIdentity(ch); err != nil {
			return nil, fmt.Errorf("thrall %q: %w", ch.spec.Name, err)
		}
	}
	return l, nil
}

// edgeSpecToRuntime converts a manifest [[edge.http]] entry into the runtime edge.Spec transported
// to the spawned process (decoupling the TOML shape from the JSON the edge subcommand consumes).
func edgeSpecToRuntime(e EdgeHTTPSpec) edge.Spec {
	routes := make(map[string]edge.Route, len(e.Routes))
	for key, r := range e.Routes {
		routes[key] = edge.Route{Thrall: r.Thrall, Op: r.Op, Kind: r.Kind, SchemaJSON: r.schemaJSON}
	}
	return edge.Spec{Name: e.Name, Addr: e.Addr, Routes: routes}
}

// Start provisions durable mailboxes, starts the supervisor loop, the heartbeat consumer and the thralls.
//
// It starts the whole node or nothing: when it fails, whatever it had started by then - thralls that
// came up before the one that did not, children they spawned, singletons - is drained and stopped
// before it returns the error, and the lord's background work (the lease renewal above all) ends. A
// caller may then simply exit: nothing is left running without a lord.
func (l *Lord) Start(ctx context.Context) error {
	// The observer dashboard shares the /metrics HTTP server, so it requires a metrics address.
	// Fail fast on a misconfiguration rather than silently serving nothing. Nothing runs yet, so there
	// is nothing to stop either.
	if l.manifest.Observability.Dashboard && l.manifest.Observability.MetricsAddr == "" {
		return errors.New("observability: dashboard = true requires metrics_addr (it shares the lord's HTTP server)")
	}
	l.appCtx, l.appCancel = context.WithCancel(ctx)
	if err := l.start(); err != nil {
		// Said before the drain, which can take its whole grace period: a thrall started a moment ago
		// may not be on the bus yet to hear it.
		l.log.Error("start-up failed - stopping what was started", slog.Any("err", err))
		l.Stop()
		l.appCancel()
		return err
	}
	return nil
}

// start is the body of Start, which cleans up after it when it fails.
func (l *Lord) start() error {
	if l.manifest.Observability.Dashboard {
		l.sse = newSSEHub()
	}

	if err := l.startMetricsServer(l.manifest.Observability.MetricsAddr); err != nil {
		return err
	}
	if l.sse != nil {
		if err := l.startEventForwarder(); err != nil {
			return err
		}
	}

	if err := l.provisionStreams(); err != nil {
		return err
	}

	// One lord per app: if another lord is already actively renewing the liveness lease for this
	// app, refuse to start rather than stomp its lease. Two lords for one app write the same
	// per-app lease with different epochs, so each lord's thralls see the other's epoch and reap
	// themselves - a crash-loop, not HA. Cross-node single-instance is via leaf isolation (§11b),
	// not lords racing on one bus. A stale lease from a dead predecessor is fine to take over; a
	// KV read error is non-fatal here (Establish below fails loudly if the bus is truly down).
	//
	// Best-effort: this catches the realistic case (a second lord started while the first is
	// already running). Two lords started within the same window - before either establishes -
	// both see no lease and both proceed, degrading to the pre-enforce mutual-reap (no worse than
	// before). A race-free guard would need a CAS-acquire lease with fencing, out of scope here.
	if holder, err := l.lordLease.LiveHolder(l.manifest.App, lordLeaseTakeoverWait); err != nil {
		l.log.Warn("could not check for an existing lord lease; proceeding", slog.String("err", err.Error()))
	} else if holder != "" {
		return fmt.Errorf("another lord (%q) already holds the liveness lease for app %q - one lord per app; refusing to start", holder, l.manifest.App)
	}

	// Establish this lord's liveness lease before any thrall starts, so a thrall's first
	// verify already finds the lease with the epoch it was handed. The lease lets every thrall
	// tell whether its lord is alive and self-terminate if not - the crash-case complement to
	// the process-group kill.
	lease, err := l.lordLease.Establish(l.manifest.App, l.id)
	if err != nil {
		return fmt.Errorf("establish lord-liveness lease: %w", err)
	}
	l.lordEpoch = lease.Epoch()
	go l.renewLordLease(lease)

	if _, err := l.ether.Conn().Subscribe(wire.HeartbeatAll(), func(m *nats.Msg) {
		l.onHeartbeat(nameFromHB(m.Subject), m.Data)
	}); err != nil {
		return err
	}

	// Inbound control channel: thralls ask the lord to spawn/stop children at runtime.
	if _, err := l.ether.Conn().Subscribe(l.controlSubject(), func(m *nats.Msg) {
		l.handleControl(m)
	}); err != nil {
		return err
	}

	go l.supervisorLoop()
	go l.reapHeartbeats()
	go l.pollDurableBacklog()
	go l.pollProcStats()
	// Fleet health is opt-in: only publish when enabled, so plain runs add no traffic.
	if l.manifest.Observability.FleetHealth {
		go l.publishHealth()
	}

	for _, ch := range l.children {
		ch.lordKey = l.manifest.App
		ch.lordEpoch = l.lordEpoch
		if ch.spec.Scope == "singleton" {
			go l.manageSingleton(ch) // its own lifecycle (distributed lock)
		} else if err := l.startChild(ch); err != nil {
			return err
		}
	}
	return nil
}

// renewLordLease republishes the lord's liveness lease on a fixed interval, independent of the
// heartbeat reaper (which may be disabled). A renewal error is transient (a KV hiccup) and only
// logged - the lord stays up; the lease's own TTL is what expires it if the lord truly dies.
func (l *Lord) renewLordLease(lease *lordlease.Lease) {
	t := time.NewTicker(lordLeaseRenew)
	defer t.Stop()
	for {
		select {
		case <-l.appCtx.Done():
			return
		case <-t.C:
			if err := lease.Renew(); err != nil {
				l.log.Warn("lord-liveness lease renewal failed", slog.String("err", err.Error()))
			}
		}
	}
}

func (l *Lord) provisionStreams() error {
	if err := l.takeStock(); err != nil {
		return err
	}
	for _, ch := range l.children {
		if err := l.provisionChildStreams(ch); err != nil {
			return err
		}
	}
	return nil
}

// provisionChildStreams provisions both the durable mailbox and the event log for one child
// (each opt-in and independent). Used at startup and when a child is spawned at runtime.
func (l *Lord) provisionChildStreams(ch *child) error {
	if err := l.provisionStream(ch); err != nil {
		return err
	}
	if err := l.handOverMailbox(ch); err != nil {
		return err
	}
	return l.provisionEventLog(ch)
}

// provisionEventLog idempotently creates the RETENTION stream backing a thrall's event log
// (opt-in via EventLog). Unlike the WorkQueue mailbox, a Limits stream keeps messages so init
// can replay them. Optional MaxMsgs/MaxAge bound the retention.
func (l *Lord) provisionEventLog(ch *child) error {
	if !ch.spec.EventLog {
		return nil
	}
	// Bounded retention on a replayed event log is a silent-corruption footgun: Rebuild folds the
	// WHOLE log, but there is no snapshot/compaction (DESIGN 13c), so once retention purges old
	// events the rebuilt state is incomplete - with no error. Without a declared intent the runtime
	// cannot know if the log is rebuilt from, so this is a warning. A thrall that declares
	// event_log_use = "rebuild" would have failed validation with a bound; event_log_use = "audit"
	// says a bound is fine and silences this. Only the undeclared case warns.
	if (ch.spec.EventLogMaxMsgs > 0 || ch.spec.EventLogMaxAgeMs > 0) && ch.spec.EventLogUse != "audit" {
		l.log.Warn("event log has bounded retention - rebuild will be incomplete once it purges (no snapshot/compaction); declare event_log_use = \"rebuild\" (then a bound is rejected) or \"audit\" (a bound is fine)",
			slog.String("name", ch.spec.Name),
			slog.Int64("max_msgs", ch.spec.EventLogMaxMsgs),
			slog.Int64("max_age_ms", ch.spec.EventLogMaxAgeMs))
	}
	js, err := l.ether.State().JetStream()
	if err != nil {
		return err
	}
	stream := wire.EventLogStream(l.manifest.App, ch.spec.Name)
	subject := wire.EventLog(l.manifest.App, ch.spec.Name)

	dedupWindowMs := ch.spec.EventLogDedupWindowMs
	if dedupWindowMs <= 0 {
		dedupWindowMs = wire.DefaultEventLogDedupWindowMs
	}
	// JetStream rejects a stream whose duplicate window exceeds its MaxAge, so a short
	// event_log_max_age_ms (below the dedup window, default or explicit) would otherwise fail
	// AddStream and crash `aether up`. Clamp the window to MaxAge; dedup still holds within it.
	if ch.spec.EventLogMaxAgeMs > 0 && dedupWindowMs > ch.spec.EventLogMaxAgeMs {
		l.log.Info("clamping event log dedup window to max_age",
			slog.String("name", ch.spec.Name),
			slog.Int64("dedup_window_ms", dedupWindowMs),
			slog.Int64("max_age_ms", ch.spec.EventLogMaxAgeMs))
		dedupWindowMs = ch.spec.EventLogMaxAgeMs
	}
	cfg := &nats.StreamConfig{
		Name:       stream,
		Subjects:   []string{subject},
		Retention:  nats.LimitsPolicy, // retain (replayable), unlike the WorkQueue mailbox
		Storage:    nats.FileStorage,
		Duplicates: time.Duration(dedupWindowMs) * time.Millisecond, // Nats-Msg-Id dedup window
	}
	if ch.spec.EventLogMaxMsgs > 0 {
		cfg.MaxMsgs = ch.spec.EventLogMaxMsgs
	}
	if ch.spec.EventLogMaxAgeMs > 0 {
		cfg.MaxAge = time.Duration(ch.spec.EventLogMaxAgeMs) * time.Millisecond
	}

	cfg.AllowDirect = l.readsLogDirectly(ch.spec)

	found, err := findStream(l.ether.State(), stream)
	if err != nil {
		return err
	}
	if found != nil {
		return l.takeOverEventLog(ch.spec, cfg, found)
	}

	if _, err := js.AddStream(cfg); err != nil {
		return err
	}
	l.log.Info("event log provisioned", slog.String("stream", stream), slog.String("subject", subject))
	return nil
}

// takeOverEventLog checks that the stream found under the name of a thrall's event log is one to build on.
// desired is what the lord would have created.
func (l *Lord) takeOverEventLog(spec ThrallSpec, desired *nats.StreamConfig, found *foundStream) error {
	if traits := found.foreignTraits(desired.Subjects[0], desired.Retention); traits != "" {
		return fmt.Errorf("stream %q is not the event log of %s: %s; %s", desired.Name, spec.Name, traits, howToReconcile)
	}
	// The same footgun as a bound in the manifest (see provisionEventLog), only set on the stream itself.
	if limits := found.purgingLimits(); limits != "" {
		switch spec.EventLogUse {
		case "rebuild":
			return fmt.Errorf("event log stream %q deletes old events (%s), which are the rebuild history of %s; %s", desired.Name, limits, spec.Name, howToReconcile)
		case "audit": // a bound is fine
		default:
			l.log.Warn("event log has a limit set on its stream, not in the manifest; it deletes old events",
				slog.String("name", spec.Name), slog.String("limit", limits))
		}
	}
	// Do NOT silently keep the old config: the lord does not update an existing stream, so a manifest
	// change to a retention bound or the dedup window is otherwise a silent no-op and the lord runs on
	// the stale value. Fail fast on a drift instead, naming what differs, and let the operator reconcile
	// deliberately - shrinking retention drops the oldest events, which for an event log ARE the rebuild
	// history, so this is not something to apply blind.
	if drift := eventLogConfigDrift(spec, desired, found.StreamConfig); drift != "" {
		return fmt.Errorf("event log stream %q config drift (%s); the lord does not change an existing stream automatically - revert the manifest, or edit the stream deliberately with the lord identity, as \"A stream the lord refuses\" in the README says (note: shrinking retention drops the oldest events, which are the rebuild history)", desired.Name, drift)
	}
	return l.allowDirectRead(desired, found)
}

// eventLogConfigDrift reports where the desired event-log stream config differs from an existing
// one (empty string = no drift). MaxMsgs and MaxAge are compared ALWAYS, normalizing "unbounded",
// so removing a bound (manifest -> unbounded while the stream stays bounded) is caught too, not
// only adding or tightening one; a stream the operator never bounded is unbounded on both sides
// and does not drift. The dedup window is compared only when the operator explicitly set it,
// because the lord always defaults it, so a legacy stream (created before dedup, Duplicates=0) or
// one where no window was set would otherwise drift on every start. The dedup value is compared
// post-clamp (cfg.Duplicates already reflects the MaxAge clamp).
func eventLogConfigDrift(spec ThrallSpec, desired *nats.StreamConfig, existing nats.StreamConfig) string {
	var diffs []string
	// Rendering each bound to a canonical string ("unbounded" for <=0, else the value) normalizes
	// JetStream's unbounded encodings (MaxMsgs stored as -1, MaxAge as 0) and doubles as the message.
	if boundMsgs(existing.MaxMsgs) != boundMsgs(desired.MaxMsgs) {
		diffs = append(diffs, "max_msgs existing="+boundMsgs(existing.MaxMsgs)+" manifest="+boundMsgs(desired.MaxMsgs))
	}
	if boundAge(existing.MaxAge) != boundAge(desired.MaxAge) {
		diffs = append(diffs, "max_age existing="+boundAge(existing.MaxAge)+" manifest="+boundAge(desired.MaxAge))
	}
	if spec.EventLogDedupWindowMs > 0 && existing.Duplicates != desired.Duplicates {
		diffs = append(diffs, fmt.Sprintf("dedup_window existing=%s manifest=%s", existing.Duplicates, desired.Duplicates))
	}
	return strings.Join(diffs, "; ")
}

// boundMsgs / boundAge render a retention bound to a canonical string: "unbounded" for a
// non-positive value (JetStream stores an unbounded MaxMsgs as -1 and an unbounded MaxAge as 0),
// else the value. Comparing the rendered strings both normalizes those encodings and reads well
// in the drift message.
func boundMsgs(n int64) string {
	if n <= 0 {
		return "unbounded"
	}
	return fmt.Sprintf("%d", n)
}

func boundAge(d time.Duration) string {
	if d <= 0 {
		return "unbounded"
	}
	return d.String()
}

// provisionStream idempotently creates the durable mailbox stream for one child, or takes over the one in
// place if it is the lord's own (see foundStream). Used both at startup and when a durable child is
// spawned at runtime.
func (l *Lord) provisionStream(ch *child) error {
	if !ch.spec.Durable {
		// max_deliver counts the handler starts of a redelivered cast, and only a durable cast is
		// ever redelivered. Without a durable mailbox the setting does nothing, which is a likely
		// slip (durable forgotten) rather than a broken manifest, so warn instead of failing.
		if ch.spec.MaxDeliver > 0 {
			l.log.Warn("max_deliver has no effect without durable = true (only a durable cast is redelivered)",
				slog.String("name", ch.spec.Name), slog.Int("max_deliver", ch.spec.MaxDeliver))
		}
		return nil
	}
	js, err := l.ether.State().JetStream()
	if err != nil {
		return err
	}
	// Before the early return for an existing stream: a lord upgraded over a running app finds its
	// mailboxes in place but no ledger yet.
	l.provisionDeliveryLedger(js)
	stream := wire.Stream(l.manifest.App, ch.spec.Name)
	subject := l.castSubject(ch.spec.Name)
	mailbox := &nats.StreamConfig{
		Name:      stream,
		Subjects:  []string{subject},
		Retention: nats.WorkQueuePolicy,
		Storage:   nats.FileStorage,
	}
	found, err := findStream(l.ether.State(), stream)
	if err != nil {
		return err
	}
	if found != nil {
		traits := found.foreignTraits(subject, nats.WorkQueuePolicy)
		if traits == "" {
			return nil
		}
		// The lord's own mailbox from a run with the other setting of [identity] differs in the subject only.
		if found.foreignTraits(l.castSubjectOfOtherSetting(ch.spec.Name), nats.WorkQueuePolicy) != "" {
			return fmt.Errorf("stream %q is not the durable mailbox of %s: %s; %s", stream, ch.spec.Name, traits, howToReconcile)
		}
		if n := found.messages; n > 0 {
			return fmt.Errorf("durable mailbox %q holds %d casts from a run with the other setting of [identity], which would be lost; start the app under that setting until they are handled", stream, n)
		}
		if err := js.DeleteStream(stream); err != nil {
			return fmt.Errorf("replace the empty durable mailbox %q of the other setting of [identity]: %w", stream, err)
		}
		// What the operator has set on it, such as limits, holds for the new one too.
		mailbox = &found.StreamConfig
		mailbox.Subjects = []string{subject}
	}
	if _, err := js.AddStream(mailbox); err != nil {
		return err
	}
	l.log.Info("durable mailbox provisioned", slog.String("stream", stream), slog.String("subject", subject))
	l.forgetDeliveries(js, ch.spec.Name)
	return nil
}

// forgetDeliveries clears the delivery ledger's counts for a thrall whose durable mailbox the lord
// has just created. A count is keyed by its cast's stream sequence (<app>.<name>.<seq>, see
// wire.DeliveryBucket), and a new stream numbers its casts from 1 again: a count left behind by an
// earlier stream of the same name - deleted, or lost with the node's storage, before the bucket's
// max age cleared it - would be charged to an unrelated cast, which could then be given up as
// poison before its handler ever ran. A stream the lord finds in place keeps its counts.
//
// Like the ledger itself this is a safety net, so a failure is a warning: a missing bucket has
// nothing to clear, and a purge that fails leaves the old counts to expire with their max age.
func (l *Lord) forgetDeliveries(js nats.JetStreamContext, name string) {
	keys := "$KV." + wire.DeliveryBucket + "." + l.manifest.App + "." + name + ".>"
	if err := js.PurgeStream("KV_"+wire.DeliveryBucket, &nats.StreamPurgeRequest{Subject: keys}); err != nil {
		l.log.Warn("delivery ledger counts of an earlier durable mailbox could not be cleared; they expire with the ledger's max age",
			slog.String("name", name), slog.String("bucket", wire.DeliveryBucket), slog.String("err", err.Error()))
	}
}

// provisionDeliveryLedger idempotently creates the KV bucket in which durable thralls count the
// handler starts of a redelivered cast (wire.DeliveryBucket), so one that keeps crashing its thrall
// is given up as poison instead of looping forever. One bucket serves every durable thrall; the
// first durable child creates it and the rest find it in place.
//
// A failure is a warning, not a provisioning error. The ledger only protects against poison casts,
// the mailbox works without it, and every SDK creates the bucket itself when it finds it missing
// (with this same configuration) and, when it cannot, runs without one and never gives a cast up.
// Failing the lord here would take the whole app down over a safety net, for instance when the
// account's stream limit leaves no room for one more stream. An existing bucket is used as it is, except
// that with identities it takes no rollups (see forbidRollups).
func (l *Lord) provisionDeliveryLedger(js nats.JetStreamContext) {
	if l.deliveryLedgerReady.Load() {
		return
	}
	_, err := js.KeyValue(wire.DeliveryBucket)
	if errors.Is(err, nats.ErrBucketNotFound) {
		_, err = js.CreateKeyValue(&nats.KeyValueConfig{
			Bucket:  wire.DeliveryBucket,
			History: 1,
			TTL:     wire.DeliveryBucketMaxAge,
			Storage: nats.FileStorage,
		})
		if err == nil {
			l.log.Info("delivery ledger provisioned", slog.String("bucket", wire.DeliveryBucket),
				slog.Duration("max_age", wire.DeliveryBucketMaxAge))
		}
	}
	if err == nil && l.manifest.Identity.Enabled {
		if err := forbidRollups(js, "KV_"+wire.DeliveryBucket); err != nil {
			l.log.Error("delivery ledger takes rollups: a durable thrall could erase the counts of the others",
				slog.String("bucket", wire.DeliveryBucket), slog.String("err", err.Error()))
			return
		}
	}
	if err != nil {
		l.log.Warn("delivery ledger unavailable; durable thralls will create it themselves or run without poison detection",
			slog.String("bucket", wire.DeliveryBucket), slog.String("err", err.Error()))
		return
	}
	l.deliveryLedgerReady.Store(true)
}

// forbidRollups makes a stream refuse a message with the Nats-Rollup header. Every KV bucket takes one, and
// it purges the whole stream: a thrall that may write only a key of its own would erase everybody's with it.
func forbidRollups(js nats.JetStreamContext, stream string) error {
	si, err := js.StreamInfo(stream)
	if err != nil || !si.Config.AllowRollup {
		return err
	}
	si.Config.AllowRollup = false
	_, err = js.UpdateStream(&si.Config)
	return err
}

// errStopping refuses to start a process because the lord is on its way down.
var errStopping = errors.New("lord is stopping")

// startProcess starts the child's process unless the lord is draining. Every start goes through it:
// a restart whose backoff ran out, a spawn request or a singleton that has just got its lock must not
// bring up a process Stop no longer knows about (see startMu).
func (l *Lord) startProcess(ch *child) (gen uint64, err error) {
	l.startMu.RLock()
	defer l.startMu.RUnlock()
	if l.draining.Load() {
		return 0, errStopping
	}
	return ch.spawn(l.procCtx)
}

// startChild starts a local thrall and attaches a watcher that reports its exit.
func (l *Lord) startChild(ch *child) error {
	gen, err := l.startProcess(ch)
	if err != nil {
		return err
	}
	pid := ch.pid()
	l.setStatus(ch.spec.Name, pid, "starting")
	l.log.Info("starting thrall", slog.String("name", ch.spec.Name), slog.Int("pid", pid), slog.String("restart", ch.spec.Restart))
	l.emit("spawned", ch.spec.Name, pid)
	go l.watch(ch, gen)
	return nil
}

// watch waits for the process to end and only reports the exit - supervisorLoop decides on restart.
func (l *Lord) watch(ch *child, gen uint64) {
	abnormal := ch.wait()
	l.mu.Lock()
	l.ready[ch.spec.Name] = false
	l.mu.Unlock()
	l.exits <- exit{ch: ch, gen: gen, abnormal: abnormal}
}

// restartChild starts a child again after it went down. A start that fails - the program was deleted
// or replaced under the running node, or lost its interpreter - has no process to watch, so nothing
// would ever report it and the thrall would stay down unseen. It is reported here as an abnormal exit
// of the generation that did not come up, and takes the path of every other exit: the restart policy,
// the backoff and the restart intensity, up to a give-up.
//
// It runs inside supervisorLoop, the only reader of l.exits, so the report must not be sent from this
// goroutine: with the channel full the loop would wait for itself. A goroutine of its own sends it, as
// a watcher does.
func (l *Lord) restartChild(ch *child) {
	if err := l.startChild(ch); err != nil && !errors.Is(err, errStopping) {
		failed := exit{ch: ch, gen: ch.currentGen(), abnormal: true, startErr: err}
		go func() { l.exits <- failed }()
	}
}

// supervisorLoop is the SINGLE place where restart is decided -> no races.
func (l *Lord) supervisorLoop() {
	for ev := range l.exits {
		if l.stopping() {
			continue
		}
		// Stale event? If the process is already running in a newer generation
		// (some other strategy restarted it), we ignore this exit.
		if ev.gen != ev.ch.currentGen() {
			continue
		}
		// Retired on purpose (StopChild): the exit is expected, not a crash.
		if ev.ch.retired.Load() {
			continue
		}
		l.setStatus(ev.ch.spec.Name, 0, "down")
		if ev.startErr != nil {
			l.log.Error("thrall failed to start", slog.String("name", ev.ch.spec.Name), slog.Any("err", ev.startErr))
		} else {
			l.logExit(ev.ch.spec.Name, ev.abnormal)
		}
		l.emit("down", ev.ch.spec.Name, 0)
		l.handleCrash(ev.ch, ev.abnormal)
	}
}

// handleCrash selects, per strategy, which thralls to restart.
func (l *Lord) handleCrash(ch *child, abnormal bool) {
	action := decide(ch.spec.Restart, l.manifest.Strategy, abnormal)
	// A dynamic child is supervised one_for_one: it never pulls the manifest group
	// (and is itself excluded from localChildren/groupRest), so a group action on it
	// degrades to restarting just itself.
	if ch.dynamic && (action == RestartAll || action == RestartRest) {
		action = RestartOne
	}
	switch action {
	case DontRestart:
		l.log.Info("thrall not restarted", slog.String("name", ch.spec.Name), slog.String("policy", ch.spec.Restart))
		l.retireDynamic(ch)
	case RestartOne:
		l.restartOne(ch)
	case RestartAll:
		l.restartGroup("one_for_all", l.localChildren(), ch)
	case RestartRest:
		l.restartGroup("rest_for_one", l.groupRest(ch), ch)
	}
}

// restartOne restarts only the crashed thrall (with restart-intensity protection and backoff).
func (l *Lord) restartOne(ch *child) {
	if l.overIntensity(ch, ch.restartsWithin) {
		l.retireDynamic(ch)
		return
	}
	if l.backoff() {
		return
	}
	// Stopped or replaced while it waited (see stopChild and spawnChild): starting it now would
	// leave a process nobody supervises.
	if ch.retired.Load() {
		return
	}
	l.log.Warn("restarting thrall", slog.String("name", ch.spec.Name))
	l.metrics.incRestart(ch.spec.Name)
	l.emit("restarting", ch.spec.Name, 0)
	l.restartChild(ch)
}

// restartGroup stops the running siblings (in reverse order) and then restarts the
// whole group in order. It runs inside supervisorLoop, so the whole thing is atomic;
// the exit events of the stopped siblings are then discarded by generation.
//
// A member that fails to start does not keep the rest from starting. Its failure comes back as its
// own exit and leads to another group restart, as a member crashing right after its start would; when
// several members fail at once, that restart gives each a new generation and makes the other reports
// stale, so one round of failures is one further restart, not one per member.
func (l *Lord) restartGroup(strategy string, group []*child, crashed *child) {
	if l.overIntensity(crashed, crashed.restartsWithin) {
		return
	}
	names := make([]string, len(group))
	for i, ch := range group {
		names[i] = ch.spec.Name
	}
	l.log.Warn("group restart", slog.String("strategy", strategy), slog.String("crashed", crashed.spec.Name), slog.String("group", strings.Join(names, " ")))
	l.metrics.incRestart(crashed.spec.Name)
	l.emit("group_restart", crashed.spec.Name, 0)

	nc := l.ether.Conn()
	// 1) stop the running siblings in reverse order (crashed is already dead)
	for i := len(group) - 1; i >= 0; i-- {
		ch := group[i]
		if ch == crashed || !ch.running() {
			continue
		}
		l.log.Info("stopping sibling", slog.String("strategy", strategy), slog.String("name", ch.spec.Name))
		ch.requestDrain(nc, defaultGrace) // blocks until done; its exit event will then be stale
	}

	if l.backoff() {
		return
	}

	// 2) restart the whole group in order
	for _, ch := range group {
		l.restartChild(ch)
	}
}

// overIntensity returns true (and gives up the restart) when the thrall exceeded the restart-intensity
// window. count says what is held against the window: every start of a thrall the supervisor loop
// restarts, only the failed ones of a singleton (see manageSingleton).
func (l *Lord) overIntensity(ch *child, count func(window time.Duration) int) bool {
	window := time.Duration(l.manifest.RestartIntensity.WithinMs) * time.Millisecond
	if max := l.manifest.RestartIntensity.Max; max > 0 && window > 0 {
		if n := count(window); n > max {
			l.log.Error("restart-intensity exceeded - giving up", slog.String("name", ch.spec.Name), slog.Int("starts", n), slog.Duration("within", window))
			l.metrics.incGaveUp(ch.spec.Name)
			l.emit("gave_up", ch.spec.Name, 0)
			l.escalateGiveUp(ch, n, window)
			return true
		}
	}
	return false
}

// GaveUpError is why a lord with on_give_up = "exit" ended its node: it could not keep a thrall
// of the manifest running.
type GaveUpError struct {
	Thrall string        // the thrall the lord gave up on
	Starts int           // how many times it was started ...
	Within time.Duration // ... within this window
}

func (e *GaveUpError) Error() string {
	return fmt.Sprintf("gave up on thrall %q after %d starts within %s", e.Thrall, e.Starts, e.Within)
}

// Failed yields - at most once - the reason the lord stopped supervising of its own accord. Today
// that is one thing: it gave up on a thrall of the manifest and the manifest says on_give_up =
// "exit". From then on the lord restarts nothing; whoever runs it is expected to Stop it and exit
// non-zero, so that the supervisor above (the one thing that can still fix the node) takes over.
// With the default on_give_up it never yields.
func (l *Lord) Failed() <-chan error { return l.failed }

// escalateGiveUp ends the node after a give-up when the manifest asks for it. A dynamic child is
// exempt: it is not part of the node the manifest declares - the thrall that spawned it is the
// one that knows it exists and decides what its loss means - so it is only retired, as before.
func (l *Lord) escalateGiveUp(ch *child, starts int, window time.Duration) {
	if l.manifest.OnGiveUp != GiveUpExit || ch.dynamic {
		return
	}
	l.failOnce.Do(func() {
		l.log.Error(`a thrall of the manifest cannot be kept running and on_give_up = "exit" - shutting the node down so that its supervisor restarts it`,
			slog.String("name", ch.spec.Name))
		l.emit("node_exit", ch.spec.Name, 0)
		// Nothing is restarted from here on: the supervisor loop and the singleton loops see the
		// lord as stopping, and Stop (called by whoever reads Failed) drains what is still up.
		l.draining.Store(true)
		l.failed <- &GaveUpError{Thrall: ch.spec.Name, Starts: starts, Within: window}
	})
}

// backoff waits restartBackoff; returns true if shutdown arrived in the meantime.
func (l *Lord) backoff() bool { return l.sleep(restartBackoff) }

// localChildren returns the static non-singleton thralls in manifest order. Singletons
// have their own lifecycle; dynamic children are supervised one_for_one and never
// participate in a manifest group strategy, so both are excluded here.
func (l *Lord) localChildren() []*child {
	l.childrenMu.RLock()
	defer l.childrenMu.RUnlock()
	out := make([]*child, 0, len(l.children))
	for _, ch := range l.children {
		if ch.spec.Scope != "singleton" && !ch.dynamic {
			out = append(out, ch)
		}
	}
	return out
}

// groupRest returns the crashed thrall and all local thralls started AFTER it (rest_for_one).
func (l *Lord) groupRest(crashed *child) []*child {
	locals := l.localChildren()
	for i, ch := range locals {
		if ch == crashed {
			return locals[i:]
		}
	}
	return []*child{crashed}
}

// manageSingleton drives a thrall with scope="singleton" via a distributed KV lock.
//
// A singleton that runs and crashes is started again for as long as the lord runs. One whose process
// cannot even be started is different: the cause is on this node (a missing or broken program), not in
// the thrall, and no other lord stands by to take the lock over. So failed starts - and only those -
// count against the restart intensity, and the lord gives up on it like on any other thrall.
func (l *Lord) manageSingleton(ch *child) {
	name := ch.spec.Name
	waiting := false

	for {
		if l.stopping() {
			return
		}
		lock, ok, err := l.locks.TryAcquire(name, l.id)
		if err != nil {
			l.log.Error("singleton lock error", slog.String("name", name), slog.Any("err", err))
			if l.sleep(singletonRetry) {
				return
			}
			continue
		}
		if !ok {
			if !waiting {
				l.log.Info("singleton lock held by another lord - waiting", slog.String("name", name))
				waiting = true
			}
			if l.sleep(singletonRetry) {
				return
			}
			continue
		}
		waiting = false
		l.log.Info("singleton lock acquired - starting", slog.String("name", name), slog.String("lord", l.id))
		l.emit("lock_acquired", name, 0)

		// Hand the fencing token to this generation before spawning, so the thrall can verify
		// its ownership of the lock independently of the lord (env AETHER_SINGLETON_*).
		ch.singletonKey = name
		ch.singletonEpoch = lock.Epoch()

		renewStop := make(chan struct{})
		go l.renewLoop(ch, lock, renewStop)

		if _, err := l.startProcess(ch); err != nil {
			close(renewStop)
			_ = lock.Release()
			if errors.Is(err, errStopping) {
				return
			}
			l.setStatus(name, 0, "down")
			l.log.Error("thrall failed to start", slog.String("name", name), slog.String("scope", "singleton"), slog.Any("err", err))
			l.emit("down", name, 0)
			l.emit("lock_released", name, 0)
			if l.stopping() {
				return
			}
			if decide(ch.spec.Restart, l.manifest.Strategy, true) == DontRestart {
				l.log.Info("singleton not restarted", slog.String("name", name), slog.String("policy", ch.spec.Restart))
				return
			}
			if l.overIntensity(ch, ch.failedStartsWithin) || l.sleep(restartBackoff) {
				return
			}
			continue
		}
		pid := ch.pid()
		l.setStatus(name, pid, "starting")
		l.log.Info("starting thrall", slog.String("name", name), slog.Int("pid", pid), slog.String("scope", "singleton"))
		l.emit("spawned", name, pid)

		abnormal := ch.wait()

		close(renewStop)
		_ = lock.Release()
		l.mu.Lock()
		l.ready[name] = false
		l.mu.Unlock()
		l.logExit(name, abnormal)
		l.emit("lock_released", name, 0)

		if l.stopping() {
			return
		}
		if decide(ch.spec.Restart, l.manifest.Strategy, abnormal) == DontRestart {
			l.log.Info("singleton not restarted", slog.String("name", name), slog.String("policy", ch.spec.Restart))
			return
		}
		if l.sleep(restartBackoff) {
			return
		}
	}
}

func (l *Lord) renewLoop(ch *child, lock *singleton.Lock, stop <-chan struct{}) {
	t := time.NewTicker(singletonRenew)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			if err := lock.Renew(); err != nil {
				l.log.Warn("singleton lock lost - terminating local instance", slog.String("name", ch.spec.Name), slog.Any("err", err))
				ch.kill()
				return
			}
		}
	}
}

func (l *Lord) onHeartbeat(name string, data []byte) {
	if name == "" {
		return
	}
	ch := l.childByName(name)
	if ch == nil {
		return
	}
	pid := ch.pid()
	if pid == 0 {
		return
	}
	l.recordHeartbeatMetrics(name, data)
	describe := l.metrics.describeFor(name)
	l.checkEdgeOps(name, describe)
	l.checkExpectedVersion(name, describe)
	l.mu.Lock()
	// Announce "ready" on the first heartbeat and again on recovery from a stale outage.
	announce := !l.ready[name] || l.stale[name]
	l.ready[name] = true
	delete(l.stale, name)
	l.lastSeen[name] = time.Now()
	l.statusSeq++
	seq := l.statusSeq
	l.mu.Unlock()
	l.applyStatus(name, pid, "ready", seq)
	if announce {
		l.log.Info("thrall ready (on the bus)", slog.String("name", name), slog.Int("pid", pid))
		l.emit("ready", name, pid)
	}
}

// recordHeartbeatMetrics parses a thrall's self-reported metrics from the heartbeat payload
// and folds them into the registry. A heartbeat without a payload (older SDK, or none) is
// simply ignored - liveness still works from the heartbeat itself.
func (l *Lord) recordHeartbeatMetrics(name string, data []byte) {
	if len(data) == 0 {
		return
	}
	var e wire.Envelope
	if json.Unmarshal(data, &e) != nil || len(e.Payload) == 0 {
		return
	}
	var hm wire.HeartbeatMetrics
	if json.Unmarshal(e.Payload, &hm) != nil {
		return
	}
	l.metrics.recordHeartbeat(name, hm)
}

// checkEdgeOps validates the manifest's edge routes that target this thrall against the operations
// it just reported. Route targets are checked for existence at manifest load (AE-078), but an
// operation cannot be: thralls start after the load, so this runs when a thrall first describes
// itself. A route pointing at an op the thrall does not answer (a typo, or a since-renamed handler)
// is a warning, logged once - not a fatal error, since it is discovered asynchronously and the
// route may simply target a thrall whose ops changed. A thrall that reports no ops (an event
// manager, an edge) is skipped: there is nothing to validate against.
func (l *Lord) checkEdgeOps(name string, d *wire.ThrallDescribe) {
	if d == nil || (len(d.CallOps) == 0 && len(d.CastOps) == 0) {
		return
	}
	for _, edge := range l.manifest.Edge.HTTP {
		for key, r := range edge.Routes {
			if r.Thrall != name {
				continue
			}
			ops := d.CallOps
			if r.Kind == "cast" {
				ops = d.CastOps
			}
			if containsString(ops, r.Op) {
				continue
			}
			wkey := edge.Name + "\x00" + key
			l.edgeWarnMu.Lock()
			warned := l.edgeOpWarned[wkey]
			l.edgeOpWarned[wkey] = true
			l.edgeWarnMu.Unlock()
			if !warned {
				l.log.Warn("edge route targets an operation the thrall does not report",
					slog.String("edge", edge.Name), slog.String("route", key),
					slog.String("thrall", name), slog.String("op", r.Op), slog.String("kind", r.Kind))
			}
		}
	}
}

// checkExpectedVersion raises a rollout mismatch alarm when a thrall reports a version that differs
// from the one the operator declared in the manifest (`expected_version`). Like the ops check it is
// asynchronous - thralls start after the load - and best surfaced once the thrall describes itself.
// A thrall with no declared expectation is skipped; a reported-empty version against a set
// expectation is itself a mismatch ("should be 1.4.0, reports nothing"). The warning is logged once
// per (thrall, reported version), so a corrected version re-arms the alarm for a future regression
// but a steady mismatch does not spam every heartbeat. The machine-readable mismatch is derived at
// render time (registry Version vs ExpectedVersion), so it self-heals without a stored flag to clear.
func (l *Lord) checkExpectedVersion(name string, d *wire.ThrallDescribe) {
	ch := l.childByName(name)
	if ch == nil || ch.spec.ExpectedVersion == "" {
		return
	}
	var reported string
	if d != nil {
		reported = d.Version
	}
	if reported == ch.spec.ExpectedVersion {
		return
	}
	wkey := name + "\x00" + reported
	l.versionWarnMu.Lock()
	warned := l.versionWarned[wkey]
	l.versionWarned[wkey] = true
	l.versionWarnMu.Unlock()
	if !warned {
		l.log.Warn("thrall version does not match the expected version (rollout mismatch)",
			slog.String("thrall", name), slog.String("expected", ch.spec.ExpectedVersion),
			slog.String("reported", reported))
	}
}

// enrichedLabels builds the Prometheus label set for a thrall's per-thrall metrics: the name label
// plus each allowlisted metadata key (observability.metadata_labels), with the thrall's value or ""
// when it lacks the key - so every series of a metric carries the same label set. With no allowlist
// it is just the name label (today's behaviour). It is the labelsFor injected into lordMetrics, and
// must be stable for a name (used to both write and delete a series): the allowlist and a thrall's
// metadata are fixed for its lifetime.
func (l *Lord) enrichedLabels(name string) map[string]string {
	labels := map[string]string{"name": name}
	keys := l.manifest.Observability.MetadataLabels
	if len(keys) == 0 {
		return labels
	}
	var meta map[string]string
	if ch := l.childByName(name); ch != nil {
		meta = ch.spec.Metadata
	}
	for _, k := range keys {
		labels[k] = meta[k] // "" when meta is nil or lacks the key - keeps the label set consistent
	}
	return labels
}

// containsString reports whether s is in the (small, sorted) slice ops.
func containsString(ops []string, s string) bool {
	for _, op := range ops {
		if op == s {
			return true
		}
	}
	return false
}

// reapHeartbeats periodically looks for ready thralls that stopped heart-beating (a hung
// process the OS watcher cannot see) and marks them stale.
func (l *Lord) reapHeartbeats() {
	if l.hbMissAfter <= 0 || l.hbCheckEvery <= 0 {
		return
	}
	t := time.NewTicker(l.hbCheckEvery)
	defer t.Stop()
	for {
		select {
		case <-l.appCtx.Done():
			return
		case now := <-t.C:
			l.checkHeartbeats(now)
		}
	}
}

// checkHeartbeats marks every ready thrall whose last heartbeat is older than hbMissAfter as
// stale (once per outage), emitting an event and counting the miss. Recovery back to ready is
// handled by onHeartbeat when a heartbeat resumes.
func (l *Lord) checkHeartbeats(now time.Time) {
	type staleMark struct {
		name string
		seq  uint64
	}
	l.mu.Lock()
	var newlyStale []staleMark
	for name, seen := range l.lastSeen {
		if l.ready[name] && !l.stale[name] && now.Sub(seen) > l.hbMissAfter {
			l.stale[name] = true
			l.ready[name] = false
			l.statusSeq++
			newlyStale = append(newlyStale, staleMark{name: name, seq: l.statusSeq})
		}
	}
	l.mu.Unlock()

	for _, m := range newlyStale {
		pid := 0
		if ch := l.childByName(m.name); ch != nil {
			pid = ch.pid()
		}
		l.applyStatus(m.name, pid, "stale", m.seq)
		l.metrics.incHeartbeatMiss(m.name)
		l.emit("stale", m.name, pid)
		l.log.Warn("thrall heartbeat missed - marking stale", slog.String("name", m.name))
	}
}

// Stop performs a graceful drain of all thralls.
func (l *Lord) Stop() {
	// Waits for a process start in progress and refuses every later one (see startMu).
	l.startMu.Lock()
	l.draining.Store(true)
	l.startMu.Unlock()
	l.metrics.reg.Set(metricUp, nil, 0)
	l.stopMetricsServer()
	nc := l.ether.Conn()

	// Snapshot under the lock; drain both static and dynamic children.
	l.childrenMu.RLock()
	all := make([]*child, len(l.children))
	copy(all, l.children)
	l.childrenMu.RUnlock()

	var wg sync.WaitGroup
	for _, ch := range all {
		wg.Add(1)
		go func(ch *child) {
			defer wg.Done()
			ch.requestDrain(nc, defaultGrace)
		}(ch)
	}
	wg.Wait()

	l.procCancel()
}

// --- helpers ---

func (l *Lord) stopping() bool {
	return l.draining.Load() || (l.appCtx != nil && l.appCtx.Err() != nil)
}

// sleep waits for d; returns true if the lord is stopping.
func (l *Lord) sleep(d time.Duration) (stop bool) {
	select {
	case <-l.appCtx.Done():
		return true
	case <-time.After(d):
		return l.stopping()
	}
}

func (l *Lord) setStatus(name string, pid int, status string) {
	// registry.Set overwrites the whole entry, so re-attach the thrall's descriptive fields on
	// every status write: its self-description (last-known, from the heartbeat) and its manifest
	// metadata (a deployment fact the lord owns, so it never round-trips through the thrall).
	entry := registry.Entry{PID: pid, Node: l.id, Status: status, UpdatedMs: time.Now().UnixMilli()}
	if d := l.metrics.describeFor(name); d != nil {
		entry.Version = d.Version
		entry.CallOps = d.CallOps
		entry.CastOps = d.CastOps
		entry.LastError = d.LastError
		entry.LastErrorMs = d.LastErrorMs
		entry.Concurrency = d.Concurrency
	}
	// The mailbox as of the last heartbeat. Every heartbeat ends in a status write, so the entry
	// tracks the heartbeat cadence; after an exit it keeps the dead process's last figures (like
	// its last error), which is what explains a thrall that went down overloaded.
	mb := l.metrics.mailboxFor(name)
	entry.MailboxDepth = mb.depth
	entry.MailboxMax = mb.max
	entry.OverloadedTotal = mb.overloaded
	entry.DroppedTotal = mb.dropped
	entry.NatsDroppedTotal = mb.natsDropped
	entry.PoisonTotal = mb.poison
	// The durable consumer as of the last backlog poll, which runs on its own cadence and reaches
	// the registry with the next heartbeat's status write.
	ds := l.metrics.durableFor(name)
	entry.DurableBacklog = ds.backlog
	entry.DurableAckPending = ds.ackPending
	entry.DurableRedelivered = ds.redelivered
	if ch := l.childByName(name); ch != nil {
		entry.Metadata = ch.spec.Metadata
		entry.ExpectedVersion = ch.spec.ExpectedVersion
		entry.Durable = ch.spec.Durable
	}
	if err := l.reg.Set(name, entry); err != nil {
		l.log.Error("registry set failed", slog.String("name", name), slog.Any("err", err))
	}
	l.metrics.setStatus(name, status)
}

// applyStatus writes a liveness status (ready/stale) to the registry in decision order. The
// seq is stamped under l.mu when the ready/stale decision is made; a write whose seq is not
// newer than the last one applied for this thrall is dropped, so two concurrent decisions
// (a resuming heartbeat vs. the reaper) converge on the later one instead of leaving the
// registry stuck on the earlier. Registry I/O runs under statusMu, never under l.mu.
func (l *Lord) applyStatus(name string, pid int, status string, seq uint64) {
	l.statusMu.Lock()
	defer l.statusMu.Unlock()
	if seq <= l.statusApplied[name] {
		return
	}
	l.statusApplied[name] = seq
	l.setStatus(name, pid, status)
}

// logExit records a thrall's process exit at a level reflecting its nature: an abnormal
// exit (non-zero / signalled) is a warning, a clean exit is informational.
func (l *Lord) logExit(name string, abnormal bool) {
	if abnormal {
		l.log.Warn("thrall exited", slog.String("name", name), slog.Bool("abnormal", true))
		return
	}
	l.log.Info("thrall exited", slog.String("name", name), slog.Bool("abnormal", false))
}

func (l *Lord) emit(event, name string, pid int) {
	data, err := json.Marshal(map[string]any{
		"v": 1, "kind": "event", "event": event, "name": name, "pid": pid, "ts": time.Now().UnixMilli(),
	})
	if err != nil {
		return
	}
	_ = l.ether.Conn().Publish(wire.Events, data)
}

// forgetThrall drops all per-thrall observability state for a stopped thrall - the heartbeat
// maps and the per-name metric series - so a long-lived lord with dynamic spawn/stop churn does
// not accumulate stale entries.
func (l *Lord) forgetThrall(name string) {
	l.mu.Lock()
	delete(l.ready, name)
	delete(l.stale, name)
	delete(l.lastSeen, name)
	l.mu.Unlock()
	l.statusMu.Lock()
	delete(l.statusApplied, name)
	l.statusMu.Unlock()
	l.metrics.forget(name)
}

func (l *Lord) childByName(name string) *child {
	l.childrenMu.RLock()
	defer l.childrenMu.RUnlock()
	for _, ch := range l.children {
		if ch.spec.Name == name {
			return ch
		}
	}
	return nil
}

func nameFromHB(subject string) string {
	parts := strings.Split(subject, ".")
	if len(parts) == 4 {
		return parts[2]
	}
	return ""
}
