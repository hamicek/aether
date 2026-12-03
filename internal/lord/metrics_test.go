package lord

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/hamicek/aether/internal/obs"
	"github.com/hamicek/aether/internal/wire"
)

// newTestLord builds a Lord with just the fields the metric path needs - no NATS. The
// registry/HTTP surface is independent of the bus, which is exactly the point (it works
// the same embedded or external).
func newTestLord() *Lord {
	return &Lord{log: obs.NewLogger(), metrics: newLordMetrics()}
}

func scrape(t *testing.T, l *Lord) string {
	t.Helper()
	srv := httptest.NewServer(l.metricsHandler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	return string(body)
}

// TestRecordHeartbeatStoresDescribe proves the lord keeps a thrall's last self-description, and
// that a later heartbeat carrying none (an older SDK) does not erase it.
func TestRecordHeartbeatStoresDescribe(t *testing.T) {
	lm := newLordMetrics()

	lm.recordHeartbeat("counter", wire.HeartbeatMetrics{ProcessedTotal: 1, Describe: &wire.ThrallDescribe{
		CallOps: []string{"get"}, CastOps: []string{"inc"}, Version: "1.2.0"}})
	d := lm.describeFor("counter")
	if d == nil || d.Version != "1.2.0" {
		t.Fatalf("describe = %+v, want version 1.2.0", d)
	}
	if got := lm.snapshot()["counter"].Describe; got == nil || got.Version != "1.2.0" {
		t.Errorf("snapshot describe = %+v, want it carried through", got)
	}

	// A metrics-only heartbeat must not clear the last-known description.
	lm.recordHeartbeat("counter", wire.HeartbeatMetrics{ProcessedTotal: 2})
	if d := lm.describeFor("counter"); d == nil || d.Version != "1.2.0" {
		t.Errorf("describe after a describe-less beat = %+v, want it preserved", d)
	}

	// forget drops it, as it does the metrics, so a retired dynamic thrall leaves nothing behind.
	lm.forget("counter")
	if d := lm.describeFor("counter"); d != nil {
		t.Errorf("describe after forget = %+v, want nil", d)
	}
}

func TestMetricsEndpointExposesBaseline(t *testing.T) {
	l := newTestLord()
	out := scrape(t, l)
	for _, want := range []string{
		"aether_up 1",
		"# TYPE aether_thralls gauge",
		`aether_thralls{status="ready"} 0`,
		"# TYPE aether_restarts_total counter",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("/metrics missing %q\n---\n%s", want, out)
		}
	}
}

func TestMetricsReflectStatusAndRestarts(t *testing.T) {
	l := newTestLord()
	l.metrics.setStatus("worker", "ready")
	l.metrics.setStatus("logger", "ready")
	l.metrics.setStatus("flaky", "down")
	l.metrics.incRestart("flaky")
	l.metrics.incRestart("flaky")
	l.metrics.incGaveUp("flaky")

	out := scrape(t, l)
	for _, want := range []string{
		`aether_thralls{status="ready"} 2`,
		`aether_thralls{status="down"} 1`,
		`aether_restarts_total{name="flaky"} 2`,
		`aether_gave_up_total{name="flaky"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("/metrics missing %q\n---\n%s", want, out)
		}
	}
}

func TestForgetDropsThrallFromStatusGauge(t *testing.T) {
	l := newTestLord()
	l.metrics.setStatus("dyn", "ready")
	if out := scrape(t, l); !strings.Contains(out, `aether_thralls{status="ready"} 1`) {
		t.Fatalf("setup: ready count not 1\n%s", out)
	}
	l.metrics.forget("dyn")
	if out := scrape(t, l); !strings.Contains(out, `aether_thralls{status="ready"} 0`) {
		t.Errorf("forget did not drop the thrall\n%s", out)
	}
}

// TestForgetDeletesPerThrallSeries covers the leak fix: a stopped dynamic thrall's per-name
// series must not linger in the exposition with a frozen value.
func TestForgetDeletesPerThrallSeries(t *testing.T) {
	l := newTestLord()
	l.metrics.setStatus("dyn", "ready")
	l.metrics.incRestart("dyn")
	l.metrics.recordHeartbeat("dyn", wire.HeartbeatMetrics{MailboxDepth: 5, MailboxLatencyMs: 2, ProcessedTotal: 7})
	if out := scrape(t, l); !strings.Contains(out, `aether_mailbox_depth{name="dyn"} 5`) ||
		!strings.Contains(out, `aether_restarts_total{name="dyn"} 1`) {
		t.Fatalf("setup: per-name series missing\n%s", out)
	}

	l.metrics.forget("dyn")

	out := scrape(t, l)
	for _, series := range []string{
		`aether_mailbox_depth{name="dyn"}`,
		`aether_mailbox_latency_ms{name="dyn"}`,
		`aether_processed_total{name="dyn"}`,
		`aether_restarts_total{name="dyn"}`,
	} {
		if strings.Contains(out, series) {
			t.Errorf("forget left behind %q\n%s", series, out)
		}
	}
}

// TestStartMetricsServerReportsBindFailure covers the fail-fast fix: an unusable metrics_addr
// surfaces as an error from Start, not a silently-dead endpoint.
func TestStartMetricsServerReportsBindFailure(t *testing.T) {
	l := newTestLord()
	if err := l.startMetricsServer("127.0.0.1:notaport"); err == nil {
		t.Error("expected an error for an invalid metrics_addr, got nil")
	}
	// An empty address is the opt-out and must not error.
	if err := l.startMetricsServer(""); err != nil {
		t.Errorf("empty metrics_addr should be a no-op, got %v", err)
	}
}

// TestMetricsSnapshotReflectsRecordedValues covers the dashboard read-back layer: the raw
// snapshot must mirror what the metric mutators recorded, without parsing the Prometheus text.
func TestMetricsSnapshotReflectsRecordedValues(t *testing.T) {
	lm := newLordMetrics()
	lm.setStatus("worker", "ready")
	lm.incRestart("worker")
	lm.incRestart("worker")
	lm.incGaveUp("worker")
	lm.incHeartbeatMiss("worker")
	lm.recordHeartbeat("worker", wire.HeartbeatMetrics{MailboxDepth: 3, MailboxLatencyMs: 1.5, ProcessedTotal: 100, ExpiredTotal: 4, InFlight: 2})
	lm.recordDurable("worker", durableState{backlog: 7, ackPending: 5, redelivered: 2})

	w, ok := lm.snapshot()["worker"]
	if !ok {
		t.Fatal("worker missing from snapshot")
	}
	if w.Status != "ready" {
		t.Errorf("status = %q, want ready", w.Status)
	}
	if w.Restarts != 2 || w.GaveUp != 1 || w.HeartbeatMiss != 1 {
		t.Errorf("counters = restarts %d/gaveUp %d/hbMiss %d, want 2/1/1", w.Restarts, w.GaveUp, w.HeartbeatMiss)
	}
	if w.MailboxDepth != 3 || w.MailboxLatMs != 1.5 || w.Processed != 100 {
		t.Errorf("heartbeat metrics = %+v, want depth 3 / lat 1.5 / processed 100", w)
	}
	if w.Expired != 4 {
		t.Errorf("expired = %d, want 4", w.Expired)
	}
	if w.InFlight != 2 {
		t.Errorf("in flight = %d, want 2", w.InFlight)
	}
	if w.DurableBacklog != 7 || w.DurableAckPending != 5 || w.DurableRedelivered != 2 {
		t.Errorf("durable = backlog %v / unacked %d / redelivered %d, want 7/5/2",
			w.DurableBacklog, w.DurableAckPending, w.DurableRedelivered)
	}
}

// TestInFlightHandlersAreExposed: a thrall's count of handlers running right now is a gauge next
// to its mailbox depth, so the two together tell running work from waiting work. A thrall on an
// SDK that predates the field reads as zero.
func TestInFlightHandlersAreExposed(t *testing.T) {
	l := &Lord{metrics: newLordMetrics()}
	l.metrics.recordHeartbeat("web", wire.HeartbeatMetrics{MailboxDepth: 5, InFlight: 4,
		Describe: &wire.ThrallDescribe{Concurrency: 4}})
	body := scrape(t, l)
	if v, ok := metricValue(t, body, `aether_in_flight{name="web"}`); !ok || v != 4 {
		t.Fatalf("aether_in_flight = %v (present %v), want 4", v, ok)
	}
	if v, ok := metricValue(t, body, `aether_mailbox_depth{name="web"}`); !ok || v != 5 {
		t.Fatalf("aether_mailbox_depth = %v (present %v), want 5", v, ok)
	}
	if d := l.metrics.describeFor("web"); d == nil || d.Concurrency != 4 {
		t.Errorf("the declared concurrency was not kept: %+v", d)
	}

	l.metrics.recordHeartbeat("legacy", wire.HeartbeatMetrics{MailboxDepth: 1})
	if v, ok := metricValue(t, scrape(t, l), `aether_in_flight{name="legacy"}`); !ok || v != 0 {
		t.Fatalf("aether_in_flight without the field = %v (present %v), want 0", v, ok)
	}
}

// TestContainedPanicsAreExposed: handler crashes a web thrall survived are a counter of their
// own, apart from restarts - a thrall can be up the whole time and still be failing requests.
func TestContainedPanicsAreExposed(t *testing.T) {
	l := &Lord{metrics: newLordMetrics()}
	l.metrics.recordHeartbeat("web", wire.HeartbeatMetrics{ProcessedTotal: 12, PanicsTotal: 2})
	if v, ok := metricValue(t, scrape(t, l), `aether_panics_total{name="web"}`); !ok || v != 2 {
		t.Fatalf("aether_panics_total = %v (present %v), want 2", v, ok)
	}
	if got := l.metrics.snapshot()["web"].Panics; got != 2 {
		t.Errorf("snapshot panics = %d, want 2", got)
	}
	l.metrics.recordHeartbeat("legacy", wire.HeartbeatMetrics{ProcessedTotal: 1})
	if v, ok := metricValue(t, scrape(t, l), `aether_panics_total{name="legacy"}`); !ok || v != 0 {
		t.Fatalf("aether_panics_total without the field = %v (present %v), want 0", v, ok)
	}
}

// TestExpiredCallsAreExposed covers the deadline-drop counter: a thrall's self-reported count of
// calls it dropped unexecuted shows up on /metrics, a heartbeat without the field (an SDK that
// predates it) reads as zero, and the series goes away with the thrall like every per-name series.
func TestExpiredCallsAreExposed(t *testing.T) {
	l := newTestLord()
	l.metrics.recordHeartbeat("ledger", wire.HeartbeatMetrics{ProcessedTotal: 9, ExpiredTotal: 2})
	if v, ok := metricValue(t, scrape(t, l), `aether_expired_total{name="ledger"}`); !ok || v != 2 {
		t.Fatalf("aether_expired_total = %v (present %v), want 2", v, ok)
	}

	l.metrics.recordHeartbeat("legacy", wire.HeartbeatMetrics{ProcessedTotal: 9})
	if v, ok := metricValue(t, scrape(t, l), `aether_expired_total{name="legacy"}`); !ok || v != 0 {
		t.Fatalf("aether_expired_total without the field = %v (present %v), want 0", v, ok)
	}

	l.metrics.forget("ledger")
	if strings.Contains(scrape(t, l), `aether_expired_total{name="ledger"}`) {
		t.Error("forget left the expired series behind")
	}
}

// TestMetricsSnapshotForgetsThrall covers churn cleanup: a forgotten thrall must leave no raw
// snapshot entry (mirroring the per-name series deletion in the exposition).
func TestMetricsSnapshotForgetsThrall(t *testing.T) {
	lm := newLordMetrics()
	lm.setStatus("gone", "ready")
	lm.incRestart("gone")
	lm.forget("gone")
	if _, ok := lm.snapshot()["gone"]; ok {
		t.Error("forgotten thrall still present in snapshot")
	}
}

// TestMetricsSnapshotIncludesProcStats covers the RSS/CPU read-back for the dashboard.
func TestMetricsSnapshotIncludesProcStats(t *testing.T) {
	lm := newLordMetrics()
	lm.recordProcStats("worker", 52<<20, 12.5) // 52 MB, 12.5% CPU
	w := lm.snapshot()["worker"]
	if w.RSSBytes != 52<<20 || w.CPUPercent != 12.5 {
		t.Errorf("procstats snapshot = rss %d / cpu %v, want %d / 12.5", w.RSSBytes, w.CPUPercent, int64(52<<20))
	}
	lm.forget("worker")
	if _, ok := lm.snapshot()["worker"]; ok {
		t.Error("forgotten thrall still in snapshot after recordProcStats")
	}
}

// TestEnrichedLabels covers the metadata->label projection: an allowlisted key present in the
// thrall's metadata becomes a label with its value; an allowlisted key the thrall lacks becomes an
// empty label (so the label set stays consistent across series); a non-allowlisted key is dropped;
// and no allowlist yields just the name label.
func TestEnrichedLabels(t *testing.T) {
	l := &Lord{
		manifest: &Manifest{Observability: Observability{MetadataLabels: []string{"site", "criticality"}}},
		children: []*child{
			{spec: ThrallSpec{Name: "pump", Metadata: map[string]string{"site": "A", "plc": "10.0.0.5"}}},
			{spec: ThrallSpec{Name: "bare"}},
		},
	}
	if got := l.enrichedLabels("pump"); got["name"] != "pump" || got["site"] != "A" || got["criticality"] != "" {
		t.Errorf("pump labels = %v, want name=pump site=A criticality=\"\"", got)
	}
	if _, ok := l.enrichedLabels("pump")["plc"]; ok {
		t.Error("a non-allowlisted key (plc) must not become a label")
	}
	if got := l.enrichedLabels("bare"); got["site"] != "" || got["criticality"] != "" {
		t.Errorf("bare labels = %v, want empty site/criticality (consistent label set)", got)
	}

	noList := &Lord{manifest: &Manifest{}, children: []*child{{spec: ThrallSpec{Name: "pump"}}}}
	if got := noList.enrichedLabels("pump"); len(got) != 1 || got["name"] != "pump" {
		t.Errorf("no allowlist labels = %v, want just name=pump", got)
	}
}

// TestMetadataLabelsInExposition proves the projected labels reach /metrics and that a forgotten
// thrall's enriched series is deleted (no orphan) - the same labelsFor is used to write and delete.
func TestMetadataLabelsInExposition(t *testing.T) {
	l := newTestLord()
	l.manifest = &Manifest{Observability: Observability{MetadataLabels: []string{"site"}}}
	l.children = []*child{
		{spec: ThrallSpec{Name: "pump", Metadata: map[string]string{"site": "A"}}},
		{spec: ThrallSpec{Name: "bare"}},
	}
	l.metrics.labelsFor = l.enrichedLabels

	l.metrics.recordHeartbeat("pump", wire.HeartbeatMetrics{MailboxDepth: 3})
	l.metrics.recordHeartbeat("bare", wire.HeartbeatMetrics{MailboxDepth: 1})

	out := scrape(t, l)
	if !strings.Contains(out, `aether_mailbox_depth{name="pump",site="A"} 3`) {
		t.Errorf("expected pump's series to carry site=A\n%s", out)
	}
	if !strings.Contains(out, `aether_mailbox_depth{name="bare",site=""} 1`) {
		t.Errorf("expected bare's series to carry an empty site (consistent label set)\n%s", out)
	}

	l.metrics.forget("pump")
	if out := scrape(t, l); strings.Contains(out, `name="pump"`) {
		t.Errorf("forget must delete the enriched series, no orphan left\n%s", out)
	}
}

// TestForgetAfterChildRemovedNoOrphan mirrors the production ordering: a dynamic thrall is removed
// from l.children BEFORE forget (stopChild/retireDynamic), so labelsFor can no longer see the child.
// A dynamic thrall carries no metadata, so the allowlisted values are empty at both write and delete
// and the enriched series is still deleted - no orphan lingers with a frozen value.
func TestForgetAfterChildRemovedNoOrphan(t *testing.T) {
	l := newTestLord()
	l.manifest = &Manifest{Observability: Observability{MetadataLabels: []string{"site"}}}
	l.children = []*child{{spec: ThrallSpec{Name: "worker"}, dynamic: true}} // dynamic: no metadata
	l.metrics.labelsFor = l.enrichedLabels

	l.metrics.recordHeartbeat("worker", wire.HeartbeatMetrics{MailboxDepth: 4})
	if out := scrape(t, l); !strings.Contains(out, `aether_mailbox_depth{name="worker",site=""} 4`) {
		t.Fatalf("setup: worker series missing\n%s", out)
	}

	l.children = nil // the child is gone from the supervision slice before forget runs
	l.metrics.forget("worker")
	if out := scrape(t, l); strings.Contains(out, `name="worker"`) {
		t.Errorf("forget after child removal must leave no orphan series\n%s", out)
	}
}

// TestOverloadMetricsAreExposed covers the bounded mailbox on /metrics (AE-086): the limit is a
// gauge next to the depth, and the calls refused, casts dropped, messages the NATS library
// discarded and casts given up as poison are counters. A heartbeat from an SDK that predates the
// bound reads as zero for the counters but has no limit series at all: zero would read as a limit
// of zero, and depth/limit as a division by it.
func TestOverloadMetricsAreExposed(t *testing.T) {
	l := newTestLord()
	l.metrics.recordHeartbeat("flooder", wire.HeartbeatMetrics{MailboxDepth: 100, MailboxMax: 100,
		OverloadedTotal: 7, DroppedTotal: 12, NatsDroppedTotal: 3, PoisonTotal: 1})
	body := scrape(t, l)
	for series, want := range map[string]float64{
		`aether_mailbox_depth{name="flooder"}`:      100,
		`aether_mailbox_max{name="flooder"}`:        100,
		`aether_overloaded_total{name="flooder"}`:   7,
		`aether_dropped_total{name="flooder"}`:      12,
		`aether_nats_dropped_total{name="flooder"}`: 3,
		`aether_poison_total{name="flooder"}`:       1,
	} {
		if v, ok := metricValue(t, body, series); !ok || v != want {
			t.Errorf("%s = %v (present %v), want %v", series, v, ok, want)
		}
	}
	for _, typ := range []string{
		"# TYPE aether_mailbox_max gauge",
		"# TYPE aether_overloaded_total counter",
		"# TYPE aether_dropped_total counter",
		"# TYPE aether_nats_dropped_total counter",
		"# TYPE aether_poison_total counter",
	} {
		if !strings.Contains(body, typ) {
			t.Errorf("/metrics missing %q", typ)
		}
	}

	l.metrics.recordHeartbeat("legacy", wire.HeartbeatMetrics{MailboxDepth: 2})
	body = scrape(t, l)
	for _, series := range []string{
		`aether_overloaded_total{name="legacy"}`, `aether_dropped_total{name="legacy"}`,
		`aether_nats_dropped_total{name="legacy"}`, `aether_poison_total{name="legacy"}`,
	} {
		if v, ok := metricValue(t, body, series); !ok || v != 0 {
			t.Errorf("%s without the field = %v (present %v), want 0", series, v, ok)
		}
	}
	if _, ok := metricValue(t, body, `aether_mailbox_max{name="legacy"}`); ok {
		t.Error("a thrall that reports no mailbox limit must have no aether_mailbox_max series")
	}

	// A thrall restarted on an older build stops reporting a limit: its old limit must not linger.
	l.metrics.recordHeartbeat("flooder", wire.HeartbeatMetrics{MailboxDepth: 1})
	if _, ok := metricValue(t, scrape(t, l), `aether_mailbox_max{name="flooder"}`); ok {
		t.Error("the mailbox limit series outlived a heartbeat that no longer reports one")
	}
}

// TestForgetDeletesOverloadSeries: the overload series are per-thrall like the rest, so a stopped
// dynamic thrall leaves none of them behind, and its last mailbox is gone from the raw state too.
func TestForgetDeletesOverloadSeries(t *testing.T) {
	l := newTestLord()
	l.metrics.recordHeartbeat("dyn", wire.HeartbeatMetrics{MailboxDepth: 5, MailboxMax: 10,
		OverloadedTotal: 1, DroppedTotal: 2, NatsDroppedTotal: 3, PoisonTotal: 4})
	l.metrics.forget("dyn")

	out := scrape(t, l)
	for _, metric := range []string{metricMailboxMax, metricOverloaded, metricDropped, metricNatsDropped, metricPoison} {
		if series := metric + `{name="dyn"}`; strings.Contains(out, series) {
			t.Errorf("forget left behind %q\n%s", series, out)
		}
	}
	if mb := l.metrics.mailboxFor("dyn"); mb != (mailboxState{}) {
		t.Errorf("mailbox after forget = %+v, want the zero value", mb)
	}
}

// TestDurableConsumerMetricsAreExposed: a durable thrall's consumer sample is three gauges, and a
// stopped dynamic thrall leaves none of them behind, in the exposition or in the raw state the
// registry entry is built from.
func TestDurableConsumerMetricsAreExposed(t *testing.T) {
	l := newTestLord()
	l.metrics.recordDurable("jobs", durableState{backlog: 40, ackPending: 128, redelivered: 3})
	body := scrape(t, l)
	for series, want := range map[string]float64{
		`aether_durable_backlog{name="jobs"}`:     40,
		`aether_durable_ack_pending{name="jobs"}`: 128,
		`aether_durable_redelivered{name="jobs"}`: 3,
	} {
		if v, ok := metricValue(t, body, series); !ok || v != want {
			t.Errorf("%s = %v (present %v), want %v", series, v, ok, want)
		}
	}
	for _, typ := range []string{"# TYPE aether_durable_ack_pending gauge", "# TYPE aether_durable_redelivered gauge"} {
		if !strings.Contains(body, typ) {
			t.Errorf("/metrics missing %q", typ)
		}
	}

	l.metrics.forget("jobs")
	out := scrape(t, l)
	for _, metric := range []string{metricDurableBacklog, metricDurableAckPending, metricDurableRedelivered} {
		if series := metric + `{name="jobs"}`; strings.Contains(out, series) {
			t.Errorf("forget left behind %q\n%s", series, out)
		}
	}
	if ds := l.metrics.durableFor("jobs"); ds != (durableState{}) {
		t.Errorf("durable state after forget = %+v, want the zero value", ds)
	}
}
