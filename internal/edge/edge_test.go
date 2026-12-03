package edge

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/wire"
)

func testSpec() Spec {
	return Spec{
		Name: "api",
		Addr: ":8080",
		Routes: map[string]Route{
			"GET /value":      {Thrall: "counter", Op: "value", Kind: "call"},
			"POST /increment": {Thrall: "counter", Op: "increment", Kind: "cast"},
		},
	}
}

func TestRouterMatch(t *testing.T) {
	r := NewRouter(testSpec())

	if route, ok := r.Match(http.MethodGet, "/value"); !ok || route.Op != "value" {
		t.Errorf("GET /value = %+v (ok=%v), want value", route, ok)
	}
	// Method is part of the match: POST /value is not configured even though GET /value is.
	if _, ok := r.Match(http.MethodPost, "/value"); ok {
		t.Errorf("POST /value matched, want miss")
	}
	if _, ok := r.Match(http.MethodGet, "/missing"); ok {
		t.Errorf("GET /missing matched, want miss")
	}
}

func TestBuildEnvelopeCall(t *testing.T) {
	route := Route{Thrall: "counter", Op: "value", Kind: "call"}
	env := BuildEnvelope(route, []byte(`{"by":2}`), nil)

	if env.Kind != wire.KindCall {
		t.Errorf("kind = %q, want call", env.Kind)
	}
	if env.To != "counter" || env.Op != "value" {
		t.Errorf("to/op = %q/%q, want counter/value", env.To, env.Op)
	}
	if string(env.Payload) != `{"by":2}` {
		t.Errorf("payload = %s, want the request body", env.Payload)
	}
	if env.V != 1 || env.ID == "" || env.Trace == "" || env.TS == 0 {
		t.Errorf("envelope header incomplete: %+v", env)
	}
}

func TestBuildEnvelopeCast(t *testing.T) {
	route := Route{Thrall: "counter", Op: "increment", Kind: "cast"}
	env := BuildEnvelope(route, nil, nil)

	if env.Kind != wire.KindCast {
		t.Errorf("kind = %q, want cast", env.Kind)
	}
	if string(env.Payload) != "{}" {
		t.Errorf("empty body payload = %s, want {}", env.Payload)
	}
}

func TestBuildEnvelopeQueryFallback(t *testing.T) {
	route := Route{Thrall: "counter", Op: "value", Kind: "call"}
	// No body -> query becomes the payload.
	env := BuildEnvelope(route, nil, url.Values{"id": {"7"}})
	if string(env.Payload) != `{"id":"7"}` {
		t.Errorf("payload = %s, want {\"id\":\"7\"} from query", env.Payload)
	}

	// A body takes precedence over query.
	env = BuildEnvelope(route, []byte(`{"id":"body"}`), url.Values{"id": {"query"}})
	if string(env.Payload) != `{"id":"body"}` {
		t.Errorf("payload = %s, want the body to win over query", env.Payload)
	}
}

func TestStatusForReply(t *testing.T) {
	errorReply := func(typ string) wire.Envelope {
		return wire.Envelope{Status: wire.StatusError, Error: &wire.WireError{Type: typ}}
	}
	// A call the thrall dropped past its deadline is the edge's own timeout seen from the other
	// side, and one refused by a full mailbox is a passing state; a refusal and a failure stay 502.
	cases := []struct {
		name  string
		reply wire.Envelope
		want  int
	}{
		{"ok", wire.Envelope{Status: wire.StatusOK}, http.StatusOK},
		{"deadline exceeded", errorReply(wire.ErrDeadlineExceeded), http.StatusGatewayTimeout},
		{"mailbox full", errorReply(wire.ErrOverloaded), http.StatusServiceUnavailable},
		{"refusal", errorReply(wire.ErrRefused), http.StatusBadGateway},
		{"handler error", errorReply(wire.ErrHandler), http.StatusBadGateway},
		{"reply too large", errorReply(wire.ErrReplyTooLarge), http.StatusBadGateway},
		{"error without detail", wire.Envelope{Status: wire.StatusError}, http.StatusBadGateway},
	}
	for _, c := range cases {
		if got := StatusForReply(c.reply); got != c.want {
			t.Errorf("%s: got %d, want %d", c.name, got, c.want)
		}
	}
}

func TestStatusForError(t *testing.T) {
	cases := []struct {
		err  error
		want int
	}{
		{nats.ErrNoResponders, http.StatusServiceUnavailable}, // 503
		{nats.ErrTimeout, http.StatusGatewayTimeout},          // 504
		{nats.ErrConnectionClosed, http.StatusBadGateway},     // 502 - other transport error
	}
	for _, tc := range cases {
		if got := StatusForError(tc.err); got != tc.want {
			t.Errorf("StatusForError(%v) = %d, want %d", tc.err, got, tc.want)
		}
	}
}

// TestWriteStatus: a passing state (a thrall not running, or one whose mailbox is full) tells the
// client when to come back; a failure does not.
func TestWriteStatus(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		retryAfter string
	}{
		{"mailbox full", StatusForReply(wire.Envelope{Status: wire.StatusError, Error: &wire.WireError{Type: wire.ErrOverloaded}}), retryAfterSeconds},
		{"no responders", StatusForError(nats.ErrNoResponders), retryAfterSeconds},
		{"handler error", StatusForReply(wire.Envelope{Status: wire.StatusError, Error: &wire.WireError{Type: wire.ErrHandler}}), ""},
		{"timeout", StatusForError(nats.ErrTimeout), ""},
	}
	for _, c := range cases {
		rr := httptest.NewRecorder()
		WriteStatus(rr, c.status)
		res := rr.Result()
		if res.StatusCode != c.status {
			t.Errorf("%s: status = %d, want %d", c.name, res.StatusCode, c.status)
		}
		if got := res.Header.Get("Retry-After"); got != c.retryAfter {
			t.Errorf("%s: Retry-After = %q, want %q", c.name, got, c.retryAfter)
		}
		if !strings.Contains(rr.Body.String(), http.StatusText(c.status)) {
			t.Errorf("%s: body = %q, want the bare status text", c.name, rr.Body.String())
		}
	}
}
