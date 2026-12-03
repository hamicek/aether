package lord

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/wire"
)

// newDashboardLord builds a Lord with a manifest and a couple of children (one static, one
// dynamic) plus recorded metrics - enough to exercise the dashboard read path without NATS.
func newDashboardLord() *Lord {
	l := newTestLord()
	l.id = "lord-1"
	l.manifest = &Manifest{App: "demo", Strategy: "one_for_one", Nats: ether.Config{Mode: "embedded"}}

	static := &child{spec: ThrallSpec{Name: "counter", Scope: "local", Restart: "permanent", Durable: true}}
	static.live.Store(true)
	dyn := &child{spec: ThrallSpec{Name: "worker", Scope: "singleton", Replicas: 3, EventLog: true}, dynamic: true}
	l.children = []*child{static, dyn}

	l.metrics.setStatus("counter", "ready")
	l.metrics.recordHeartbeat("counter", wire.HeartbeatMetrics{MailboxDepth: 2, ProcessedTotal: 10})
	l.metrics.recordProcStats("counter", 48<<20, 7.5) // 48 MB, 7.5% CPU
	l.metrics.setStatus("worker", "stale")
	l.metrics.incRestart("worker")
	return l
}

func TestTreeSnapshotReflectsChildren(t *testing.T) {
	tree := newDashboardLord().treeSnapshot()

	if tree.App != "demo" || tree.Strategy != "one_for_one" || tree.NatsMode != "embedded" || tree.LordID != "lord-1" {
		t.Fatalf("tree header wrong: %+v", tree)
	}
	if len(tree.Thralls) != 2 {
		t.Fatalf("thralls = %d, want 2", len(tree.Thralls))
	}

	byName := map[string]dashboardThrall{}
	for _, th := range tree.Thralls {
		byName[th.Name] = th
	}

	c := byName["counter"]
	if c.Status != "ready" || !c.Durable || c.Dynamic || !c.Live {
		t.Errorf("counter node wrong: %+v", c)
	}
	if c.Scope != "local" || c.Restart != "permanent" {
		t.Errorf("counter defaults wrong: scope=%q restart=%q", c.Scope, c.Restart)
	}
	if c.Metrics.MailboxDepth != 2 || c.Metrics.Processed != 10 {
		t.Errorf("counter metrics wrong: %+v", c.Metrics)
	}
	if c.Metrics.RSSBytes != 48<<20 || c.Metrics.CPUPercent != 7.5 {
		t.Errorf("counter proc stats = rss %d / cpu %v, want %d / 7.5", c.Metrics.RSSBytes, c.Metrics.CPUPercent, int64(48<<20))
	}

	w := byName["worker"]
	if w.Status != "stale" || w.Scope != "singleton" || !w.EventLog || !w.Dynamic || w.Replicas != 3 {
		t.Errorf("worker node wrong: %+v", w)
	}
	if w.Metrics.Restarts != 1 {
		t.Errorf("worker restarts = %d, want 1", w.Metrics.Restarts)
	}
}

// TestTreeSnapshotCarriesMailboxAlerts proves the dashboard's tree reaches the mailbox limit and
// what the mailbox turned away, so the page can draw depth/limit and its warning tiles.
func TestTreeSnapshotCarriesMailboxAlerts(t *testing.T) {
	l := newDashboardLord()
	recordOverload(l)

	var m thrallMetricSnapshot
	for _, th := range l.treeSnapshot().Thralls {
		if th.Name == "counter" {
			m = th.Metrics
		}
	}
	if m.MailboxDepth != 100 || m.MailboxMax != 100 {
		t.Errorf("mailbox = %d/%d, want 100/100", m.MailboxDepth, m.MailboxMax)
	}
	if m.Overloaded != 7 || m.Dropped != 12 || m.NatsDropped != 3 || m.Poison != 1 {
		t.Errorf("alerts = refused %d dropped %d nats %d poison %d, want 7 12 3 1",
			m.Overloaded, m.Dropped, m.NatsDropped, m.Poison)
	}
	if m.DurableBacklog != 120 || m.DurableAckPending != 128 || m.DurableRedelivered != 2 {
		t.Errorf("durable = %d %d %d, want 120 128 2", m.DurableBacklog, m.DurableAckPending, m.DurableRedelivered)
	}

	// The page reads these keys; pin their names on the wire.
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, key := range []string{`"mailbox_max":100`, `"overloaded":7`, `"dropped":12`, `"nats_dropped":3`,
		`"poison":1`, `"durable_ack_pending":128`, `"durable_redelivered":2`} {
		if !strings.Contains(string(data), key) {
			t.Errorf("tree metrics JSON lacks %s: %s", key, data)
		}
	}
}

func TestTreeHandlerServesJSON(t *testing.T) {
	l := newDashboardLord()
	rec := httptest.NewRecorder()
	l.treeHandler(rec, httptest.NewRequest(http.MethodGet, "/api/tree", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Errorf("content-type = %q", ct)
	}
	var tree dashboardTree
	if err := json.Unmarshal(rec.Body.Bytes(), &tree); err != nil {
		t.Fatalf("body is not valid JSON: %v", err)
	}
	if len(tree.Thralls) != 2 {
		t.Errorf("thralls in JSON = %d, want 2", len(tree.Thralls))
	}
}

func TestSSEHubFanOut(t *testing.T) {
	h := newSSEHub()
	a, b := h.register(), h.register()

	h.broadcast([]byte("hello"))
	if got := <-a; string(got) != "hello" {
		t.Errorf("client a got %q, want hello", got)
	}
	if got := <-b; string(got) != "hello" {
		t.Errorf("client b got %q, want hello", got)
	}

	h.unregister(a)
	h.broadcast([]byte("second"))
	if _, ok := <-a; ok {
		t.Error("an unregistered client still received a message")
	}
	if got := <-b; string(got) != "second" {
		t.Errorf("client b got %q after a's unregister, want second", got)
	}
}

// TestSSEHubDropsSlowClient covers the non-blocking guarantee: a client that never drains must
// not stall the broadcast for everyone else.
func TestSSEHubDropsSlowClient(t *testing.T) {
	h := newSSEHub()
	_ = h.register() // registered but never drained

	done := make(chan struct{})
	go func() {
		for i := 0; i < 100; i++ { // far past the 16-slot buffer
			h.broadcast([]byte("x"))
		}
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("broadcast blocked on a slow client")
	}
}

func TestDashboardRoutesServedWhenEnabled(t *testing.T) {
	l := newDashboardLord()
	l.manifest.Observability.Dashboard = true
	l.sse = newSSEHub()
	h := l.metricsHandler()

	get := func(path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec
	}

	if rec := get("/"); rec.Code != http.StatusOK || !strings.Contains(rec.Header().Get("Content-Type"), "text/html") {
		t.Errorf("/ = %d %q, want 200 text/html", rec.Code, rec.Header().Get("Content-Type"))
	}
	if rec := get("/api/tree"); rec.Code != http.StatusOK {
		t.Errorf("/api/tree = %d, want 200", rec.Code)
	}
	if rec := get("/metrics"); rec.Code != http.StatusOK {
		t.Errorf("/metrics = %d, want 200 (must stay served)", rec.Code)
	}
	if rec := get("/nope"); rec.Code != http.StatusNotFound {
		t.Errorf("/nope = %d, want 404", rec.Code)
	}
}

func TestDashboardRoutesAbsentWhenDisabled(t *testing.T) {
	l := newDashboardLord() // Observability.Dashboard defaults to false
	h := l.metricsHandler()

	for _, p := range []string{"/", "/api/tree", "/events"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, nil))
		if rec.Code != http.StatusNotFound {
			t.Errorf("%s with dashboard off = %d, want 404", p, rec.Code)
		}
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("/metrics = %d, want 200", rec.Code)
	}
}

// TestDashboardRequiresMetricsAddr covers the fail-fast: dashboard=true without metrics_addr is a
// misconfiguration (they share one server), surfaced from Start before any bus work.
func TestDashboardRequiresMetricsAddr(t *testing.T) {
	l := newDashboardLord()
	l.manifest.Observability.Dashboard = true
	l.manifest.Observability.MetricsAddr = ""

	err := l.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "requires metrics_addr") {
		t.Fatalf("want a 'requires metrics_addr' error, got %v", err)
	}
}
