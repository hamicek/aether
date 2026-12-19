package lord

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/hamicek/aether/internal/obs"
	"github.com/hamicek/aether/internal/wire"
)

// Runtime metric names exposed on /metrics. Kept together so the exposition schema is
// visible in one place and mirrored by the docs.
const (
	metricUp                 = "aether_up"
	metricThralls            = "aether_thralls"
	metricRestarts           = "aether_restarts_total"
	metricGaveUp             = "aether_gave_up_total"
	metricHeartbeatMiss      = "aether_heartbeat_misses_total"
	metricMailboxDepth       = "aether_mailbox_depth"
	metricMailboxLat         = "aether_mailbox_latency_ms"
	metricProcessed          = "aether_processed_total"
	metricExpired            = "aether_expired_total"
	metricInFlight           = "aether_in_flight"
	metricPanics             = "aether_panics_total"
	metricMailboxMax         = "aether_mailbox_max"
	metricOverloaded         = "aether_overloaded_total"
	metricDropped            = "aether_dropped_total"
	metricNatsDropped        = "aether_nats_dropped_total"
	metricPoison             = "aether_poison_total"
	metricDurableBacklog     = "aether_durable_backlog"
	metricDurableAckPending  = "aether_durable_ack_pending"
	metricDurableRedelivered = "aether_durable_redelivered"
	metricThrallRSS          = "aether_thrall_rss_bytes"
	metricThrallCPU          = "aether_thrall_cpu_percent"
)

// knownStatuses is the closed set of thrall statuses the lord assigns; the thralls gauge
// carries one series per status so a status that drops to zero still reports 0 (rather than
// vanishing, which a scraper would read as "no data").
var knownStatuses = []string{"starting", "ready", "down", "stale"}

// perThrallMetrics are the metrics carrying a {name=...} label. When a dynamic thrall is
// stopped its series in these are deleted, so a long-lived lord with spawn/stop churn does not
// accumulate frozen series (memory and scrape-cardinality growth).
var perThrallMetrics = []string{
	metricRestarts, metricGaveUp, metricHeartbeatMiss,
	metricMailboxDepth, metricMailboxLat, metricProcessed, metricExpired, metricInFlight, metricPanics,
	metricDurableBacklog, metricDurableAckPending, metricDurableRedelivered,
	metricMailboxMax, metricOverloaded, metricDropped, metricNatsDropped, metricPoison,
	metricThrallRSS, metricThrallCPU,
}

// thrallRaw holds the latest raw metric values per thrall, kept alongside the Prometheus
// registry so the dashboard can read them back as structured data without parsing the text
// exposition. Guarded by lordMetrics.mu.
type thrallRaw struct {
	mailbox       mailboxState
	mailboxLatMs  float64
	processed     uint64
	expired       uint64
	inFlight      int
	panics        uint64
	durable       durableState
	restarts      uint64
	gaveUp        uint64
	heartbeatMiss uint64
	rssBytes      int64
	cpuPercent    float64
}

// mailboxState is a thrall's bounded mailbox as its last heartbeat reported it: how full it is
// against its message limit, and the cumulative counts of the messages it refused, dropped or gave
// up as poison. max is zero for a thrall whose SDK predates the bound, which tells "no limit
// reported" apart from a limit.
type mailboxState struct {
	depth       int
	max         int
	overloaded  uint64
	dropped     uint64
	natsDropped uint64
	poison      uint64
}

// durableState is a durable thrall's JetStream consumer as the lord last sampled it: the casts
// waiting in the stream, the casts delivered and not yet acknowledged (running, queued in the
// thrall's mailbox, or lost with a process that died holding them), and how many of those
// unacknowledged casts were delivered more than once. A redelivered count that stays up points at a
// cast that keeps crashing its thrall, or a handler that outlives the ack wait without reporting
// progress.
type durableState struct {
	backlog     uint64
	ackPending  int
	redelivered int
}

// thrallMetricSnapshot is the read-only per-thrall view the observer dashboard consumes.
type thrallMetricSnapshot struct {
	Status         string  `json:"status"`
	MailboxDepth   int     `json:"mailbox_depth"`
	MailboxLatMs   float64 `json:"mailbox_latency_ms"`
	Processed      uint64  `json:"processed"`
	Expired        uint64  `json:"expired"`      // calls dropped unexecuted past their deadline
	InFlight       int     `json:"in_flight"`    // handlers running now; mailbox_depth - in_flight is waiting
	Panics         uint64  `json:"panics"`       // handler crashes a web thrall contained
	MailboxMax     int     `json:"mailbox_max"`  // message limit; zero for an SDK that reports none
	Overloaded     uint64  `json:"overloaded"`   // calls refused because the mailbox was full
	Dropped        uint64  `json:"dropped"`      // casts dropped because the mailbox was full
	NatsDropped    uint64  `json:"nats_dropped"` // messages the NATS library discarded first
	Poison         uint64  `json:"poison"`       // durable casts given up after max_deliver
	DurableBacklog uint64  `json:"durable_backlog"`
	// DurableAckPending and DurableRedelivered are the rest of the durable consumer's last sample
	// (see durableState); zero for a thrall without a durable mailbox, like DurableBacklog.
	DurableAckPending  int                  `json:"durable_ack_pending"`
	DurableRedelivered int                  `json:"durable_redelivered"`
	Restarts           uint64               `json:"restarts"`
	GaveUp             uint64               `json:"gave_up"`
	HeartbeatMiss      uint64               `json:"heartbeat_misses"`
	RSSBytes           int64                `json:"rss_bytes"`
	CPUPercent         float64              `json:"cpu_percent"`
	Describe           *wire.ThrallDescribe `json:"describe,omitempty"`
}

// lordMetrics owns the runtime metric registry and the derived per-status gauge. It tracks each
// thrall's last status (for the gauge) and its raw values (for the dashboard snapshot).
type lordMetrics struct {
	reg *obs.Metrics

	// labelsFor returns the label set for a per-thrall metric series - the name plus any allowlisted
	// metadata labels the lord projects. The lord sets it after construction; it is nil in metric-only
	// unit tests, where the bare name label is the whole set.
	//
	// The same set must write and delete a series (forget), which holds: the allowlist keys always
	// come from the (immutable) manifest, so the label KEY set is stable for a name even after the
	// child is gone; and forget is a dynamic-thrall-only path (stopChild/retireDynamic reject static
	// thralls), while a dynamic child carries no metadata - so its allowlisted VALUES are empty at
	// both write and delete. A static thrall (which could carry metadata) is never forgotten mid-run.
	labelsFor func(name string) map[string]string

	mu       sync.Mutex
	status   map[string]string               // thrall name -> last status
	raw      map[string]*thrallRaw           // thrall name -> latest raw values
	describe map[string]*wire.ThrallDescribe // thrall name -> latest self-description
}

// labels returns the label set for a per-thrall metric series (see labelsFor).
func (lm *lordMetrics) labels(name string) map[string]string {
	if lm.labelsFor != nil {
		return lm.labelsFor(name)
	}
	return map[string]string{"name": name}
}

func newLordMetrics() *lordMetrics {
	reg := obs.NewMetrics()
	reg.Gauge(metricUp, "1 while the lord is running")
	reg.Gauge(metricThralls, "thralls by current status")
	reg.Counter(metricRestarts, "thrall restarts")
	reg.Counter(metricGaveUp, "thralls the lord gave up restarting")
	reg.Counter(metricHeartbeatMiss, "detected heartbeat misses")
	reg.Gauge(metricMailboxDepth, "messages a thrall has received and not finished: those its mailbox holds (waiting and running) and those the NATS client library holds before the mailbox has judged them")
	reg.Gauge(metricInFlight, "handlers a thrall is running right now")
	reg.Counter(metricPanics, "handler crashes a web thrall contained (each cost one request, not the process)")
	reg.Gauge(metricMailboxLat, "thrall mailbox handler latency in milliseconds")
	reg.Counter(metricProcessed, "messages processed by a thrall")
	reg.Counter(metricExpired, "calls a thrall dropped unexecuted because their deadline had passed")
	reg.Gauge(metricMailboxMax, "message limit of a thrall's mailbox (absent for an SDK that reports none)")
	reg.Counter(metricOverloaded, "calls a thrall refused as overloaded because its mailbox was full")
	reg.Counter(metricDropped, "casts a thrall dropped because its mailbox was full")
	reg.Counter(metricNatsDropped, "messages the NATS client library discarded before a thrall's mailbox saw them")
	reg.Counter(metricPoison, "durable casts a thrall gave up as poison after their last allowed handler start")
	reg.Gauge(metricDurableBacklog, "pending casts in a thrall's durable stream")
	reg.Gauge(metricDurableAckPending, "durable casts delivered to a thrall and not yet acknowledged")
	reg.Gauge(metricDurableRedelivered, "unacknowledged durable casts that were delivered to a thrall more than once")
	reg.Gauge(metricThrallRSS, "thrall resident memory in bytes (summed over its process group)")
	reg.Gauge(metricThrallCPU, "thrall CPU usage in percent (summed over its process group)")

	reg.Set(metricUp, nil, 1)
	lm := &lordMetrics{reg: reg, status: map[string]string{}, raw: map[string]*thrallRaw{},
		describe: map[string]*wire.ThrallDescribe{}}
	lm.recompute()
	return lm
}

// rawFor returns the raw record for a thrall, creating it on first use. Caller holds mu.
func (lm *lordMetrics) rawFor(name string) *thrallRaw {
	r := lm.raw[name]
	if r == nil {
		r = &thrallRaw{}
		lm.raw[name] = r
	}
	return r
}

// snapshot returns the read-only per-thrall metric view for the dashboard, keyed by name.
func (lm *lordMetrics) snapshot() map[string]thrallMetricSnapshot {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	names := make(map[string]struct{}, len(lm.status)+len(lm.raw))
	for n := range lm.status {
		names[n] = struct{}{}
	}
	for n := range lm.raw {
		names[n] = struct{}{}
	}
	out := make(map[string]thrallMetricSnapshot, len(names))
	for n := range names {
		s := thrallMetricSnapshot{Status: lm.status[n]}
		if r := lm.raw[n]; r != nil {
			s.MailboxDepth = r.mailbox.depth
			s.MailboxLatMs = r.mailboxLatMs
			s.Processed = r.processed
			s.Expired = r.expired
			s.InFlight = r.inFlight
			s.Panics = r.panics
			s.MailboxMax = r.mailbox.max
			s.Overloaded = r.mailbox.overloaded
			s.Dropped = r.mailbox.dropped
			s.NatsDropped = r.mailbox.natsDropped
			s.Poison = r.mailbox.poison
			s.DurableBacklog = r.durable.backlog
			s.DurableAckPending = r.durable.ackPending
			s.DurableRedelivered = r.durable.redelivered
			s.Restarts = r.restarts
			s.GaveUp = r.gaveUp
			s.HeartbeatMiss = r.heartbeatMiss
			s.RSSBytes = r.rssBytes
			s.CPUPercent = r.cpuPercent
		}
		s.Describe = lm.describe[n]
		out[n] = s
	}
	return out
}

// describeFor returns the last self-description reported by a thrall, or nil if it has reported
// none yet. The returned value is immutable (each heartbeat replaces the pointer), so the caller
// may read it without holding the lock.
func (lm *lordMetrics) describeFor(name string) *wire.ThrallDescribe {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	return lm.describe[name]
}

// mailboxFor returns a thrall's mailbox as of its last heartbeat (the zero value before the first
// one), for the registry entry the lord writes on every status change.
func (lm *lordMetrics) mailboxFor(name string) mailboxState {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	if r := lm.raw[name]; r != nil {
		return r.mailbox
	}
	return mailboxState{}
}

// durableFor returns a durable thrall's consumer as of the lord's last sample (the zero value before
// the first one, or for a thrall without a durable mailbox), for the registry entry.
func (lm *lordMetrics) durableFor(name string) durableState {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	if r := lm.raw[name]; r != nil {
		return r.durable
	}
	return durableState{}
}

// setStatus records a thrall's new status and refreshes the per-status gauge.
func (lm *lordMetrics) setStatus(name, status string) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	lm.status[name] = status
	lm.recompute()
}

// forget drops a stopped thrall from the status tracking and deletes its per-name series, so
// nothing lingers in the exposition (or the dashboard snapshot) after the thrall is gone.
func (lm *lordMetrics) forget(name string) {
	lm.mu.Lock()
	delete(lm.status, name)
	delete(lm.raw, name)
	delete(lm.describe, name)
	lm.recompute()
	lm.mu.Unlock()

	labels := lm.labels(name)
	for _, mname := range perThrallMetrics {
		lm.reg.Delete(mname, labels)
	}
}

// recompute sets the thralls gauge to the current per-status counts. Caller holds mu.
func (lm *lordMetrics) recompute() {
	counts := map[string]int{}
	for _, s := range lm.status {
		counts[s]++
	}
	for _, st := range knownStatuses {
		lm.reg.Set(metricThralls, map[string]string{"status": st}, float64(counts[st]))
	}
}

func (lm *lordMetrics) incRestart(name string) {
	lm.mu.Lock()
	lm.rawFor(name).restarts++
	lm.mu.Unlock()
	lm.reg.Inc(metricRestarts, lm.labels(name))
}

func (lm *lordMetrics) incGaveUp(name string) {
	lm.mu.Lock()
	lm.rawFor(name).gaveUp++
	lm.mu.Unlock()
	lm.reg.Inc(metricGaveUp, lm.labels(name))
}

func (lm *lordMetrics) incHeartbeatMiss(name string) {
	lm.mu.Lock()
	lm.rawFor(name).heartbeatMiss++
	lm.mu.Unlock()
	lm.reg.Inc(metricHeartbeatMiss, lm.labels(name))
}

// recordHeartbeat folds a thrall's self-reported mailbox metrics into the registry and the raw
// snapshot. The processed and expired totals are cumulative and reported as absolute values (they
// reset when the thrall restarts, like any process-local counter). An SDK that predates the expired
// counter omits it, which reads as zero - the truth for a thrall that never drops a call. The same
// goes for in_flight: an older SDK reports only the depth, and zero running is then "not stated".
// The overload counters follow the same rule, but the mailbox limit does not: zero there means the
// SDK reports no limit, not a limit of zero, so the limit's series exists only while one is reported.
func (lm *lordMetrics) recordHeartbeat(name string, hm wire.HeartbeatMetrics) {
	lm.mu.Lock()
	r := lm.rawFor(name)
	r.mailboxLatMs = hm.MailboxLatencyMs
	r.processed = hm.ProcessedTotal
	r.expired = hm.ExpiredTotal
	r.inFlight = hm.InFlight
	r.panics = hm.PanicsTotal
	r.mailbox = mailboxState{
		depth:       hm.MailboxDepth,
		max:         hm.MailboxMax,
		overloaded:  hm.OverloadedTotal,
		dropped:     hm.DroppedTotal,
		natsDropped: hm.NatsDroppedTotal,
		poison:      hm.PoisonTotal,
	}
	// Keep the last self-description. A heartbeat that carries none (an older SDK) must not erase
	// what an earlier beat reported, so only a present describe replaces the stored one.
	if hm.Describe != nil {
		lm.describe[name] = hm.Describe
	}
	lm.mu.Unlock()

	labels := lm.labels(name)
	lm.reg.Set(metricMailboxDepth, labels, float64(hm.MailboxDepth))
	lm.reg.Set(metricMailboxLat, labels, hm.MailboxLatencyMs)
	lm.reg.Set(metricProcessed, labels, float64(hm.ProcessedTotal))
	lm.reg.Set(metricExpired, labels, float64(hm.ExpiredTotal))
	lm.reg.Set(metricInFlight, labels, float64(hm.InFlight))
	lm.reg.Set(metricPanics, labels, float64(hm.PanicsTotal))
	if hm.MailboxMax > 0 {
		lm.reg.Set(metricMailboxMax, labels, float64(hm.MailboxMax))
	} else {
		lm.reg.Delete(metricMailboxMax, labels)
	}
	lm.reg.Set(metricOverloaded, labels, float64(hm.OverloadedTotal))
	lm.reg.Set(metricDropped, labels, float64(hm.DroppedTotal))
	lm.reg.Set(metricNatsDropped, labels, float64(hm.NatsDroppedTotal))
	lm.reg.Set(metricPoison, labels, float64(hm.PoisonTotal))
}

// pollDurableBacklog periodically samples each durable thrall's JetStream consumer and exposes its
// backlog, unacknowledged and redelivered counts as gauges. The backlog is the accurate one
// (server-side num_pending), complementing the thrall's own best-effort mailbox depth.
func (l *Lord) pollDurableBacklog() {
	if l.backlogPollEvery <= 0 {
		return
	}
	t := time.NewTicker(l.backlogPollEvery)
	defer t.Stop()
	for {
		select {
		case <-l.appCtx.Done():
			return
		case <-t.C:
			l.pollDurableBacklogOnce()
		}
	}
}

// pollDurableBacklogOnce reads num_pending, num_ack_pending and num_redelivered for every durable
// child's consumer. A consumer that does not exist yet (the thrall has not subscribed) is skipped,
// not reported as zero.
func (l *Lord) pollDurableBacklogOnce() {
	js, err := l.ether.State().JetStream()
	if err != nil {
		return
	}
	for _, ch := range l.durableChildren() {
		stream := wire.Stream(l.manifest.App, ch.spec.Name)
		ci, err := js.ConsumerInfo(stream, ch.spec.Name)
		if err != nil {
			continue // consumer not created yet, or stream gone - nothing to report
		}
		l.metrics.recordDurable(ch.spec.Name, durableState{
			backlog:     ci.NumPending,
			ackPending:  ci.NumAckPending,
			redelivered: ci.NumRedelivered,
		})
	}
}

// recordDurable stores a durable thrall's consumer sample in both the metric registry and the raw
// snapshot. The registry entry picks it up with the thrall's next status write.
func (lm *lordMetrics) recordDurable(name string, st durableState) {
	lm.mu.Lock()
	lm.rawFor(name).durable = st
	lm.mu.Unlock()

	labels := lm.labels(name)
	lm.reg.Set(metricDurableBacklog, labels, float64(st.backlog))
	lm.reg.Set(metricDurableAckPending, labels, float64(st.ackPending))
	lm.reg.Set(metricDurableRedelivered, labels, float64(st.redelivered))
}

// recordProcStats stores a thrall's process-group resident memory (bytes) and CPU usage (percent)
// in both the registry and the raw snapshot.
func (lm *lordMetrics) recordProcStats(name string, rssBytes int64, cpuPercent float64) {
	lm.mu.Lock()
	r := lm.rawFor(name)
	r.rssBytes = rssBytes
	r.cpuPercent = cpuPercent
	lm.mu.Unlock()

	labels := lm.labels(name)
	lm.reg.Set(metricThrallRSS, labels, float64(rssBytes))
	lm.reg.Set(metricThrallCPU, labels, cpuPercent)
}

// durableChildren returns the current children with a durable mailbox.
func (l *Lord) durableChildren() []*child {
	l.childrenMu.RLock()
	defer l.childrenMu.RUnlock()
	out := make([]*child, 0, len(l.children))
	for _, ch := range l.children {
		if ch.spec.Durable {
			out = append(out, ch)
		}
	}
	return out
}

// metricsHandler builds the HTTP handler for the lord's observability server: always /metrics,
// plus the read-only dashboard routes (/, /api/tree, /events) when it is enabled. Extracted so
// it can be tested without binding a real port.
func (l *Lord) metricsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		if err := l.metrics.reg.WriteText(w); err != nil {
			l.log.Error("metrics render failed", slog.Any("err", err))
		}
	})
	if l.manifest != nil && l.manifest.Observability.Dashboard {
		mux.HandleFunc("/api/tree", l.treeHandler)
		mux.HandleFunc("/events", l.eventsHandler)
		mux.Handle("/", l.dashboardPageHandler())
	}
	return mux
}

// startMetricsServer starts the Prometheus /metrics endpoint when an address is configured.
// The listener is bound synchronously so a misconfigured or occupied metrics_addr fails the
// lord's start loudly, rather than silently disabling metrics from a detached goroutine. The
// endpoint is the lord's own HTTP server, independent of the NATS mode, so it works the same
// embedded or external. It is shut down on Stop via stopMetricsServer.
func (l *Lord) startMetricsServer(addr string) error {
	if addr == "" {
		return nil
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("metrics endpoint %q: %w", addr, err)
	}
	srv := &http.Server{Handler: l.metricsHandler(), ReadHeaderTimeout: 5 * time.Second}
	l.httpSrv = srv
	go func() {
		l.log.Info("metrics endpoint listening", slog.String("addr", addr), slog.String("path", "/metrics"))
		if l.manifest != nil && l.manifest.Observability.Dashboard {
			l.log.Info("observer dashboard listening", slog.String("addr", addr), slog.String("path", "/"))
		}
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			l.log.Error("metrics endpoint failed", slog.Any("err", err))
		}
	}()
	return nil
}

func (l *Lord) stopMetricsServer() {
	if l.httpSrv == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = l.httpSrv.Shutdown(ctx)
}
