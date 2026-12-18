package thrall

import (
	"bytes"
	"encoding/json"
	"flag"
	"io"
	"log/slog"
	"os"
	"testing"

	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/wire"
)

// What identities mean on the wire, for the three SDKs to agree on: how a subject carries the caller and
// the operation, what is read back from one, which inbox is whose, what a calls list allows and how an
// idempotency key is made the caller's own. Go is the source of truth:
// `go test ./sdk/go/thrall -run TestIdentityGolden -update` regenerates the file, the TS and Python
// parity suites read it.

const identityGoldenPath = "../../../testdata/wire/identity/cases.json"

var updateIdentity = flag.Bool("update", false, "regenerate "+identityGoldenPath)

type identityGolden struct {
	OpTokens    []opTokenCase  `json:"op_tokens"`
	Addressed   []addressCase  `json:"addressed"`
	Received    receivedCase   `json:"received"`
	Parsed      []parsedCase   `json:"parsed"`
	Inboxes     []inboxCase    `json:"inboxes"`
	Rules       []ruleCase     `json:"rules"`
	BadRules    []string       `json:"bad_rules"`
	Identities  []identityCase `json:"identities"`
	Environment []string       `json:"environment"`
	Envelopes   []envelopeCase `json:"envelopes"`
}

// envelopeCase is what may arrive as a call of the operation "get", and whether a thrall takes it. Null
// fields are left out of what a handler sees.
type envelopeCase struct {
	Data string `json:"data"`
	OK   bool   `json:"ok"`
}

type opTokenCase struct {
	Op    string `json:"op"`
	Token string `json:"token"`
}

type addressCase struct {
	Target string `json:"target"`
	Caller string `json:"caller"`
	Op     string `json:"op"`
	Call   string `json:"call"`
	Cast   string `json:"cast"`
}

type receivedCase struct {
	Data  string `json:"data"`
	Calls string `json:"calls"`
	Casts string `json:"casts"`
	Ctl   string `json:"lord_ctl"` // as the thrall itself addresses the lord
	Inbox string `json:"inbox"`
}

// parsedCase is what a subject says about its message; no verb = it is not one of an identified message.
type parsedCase struct {
	Subject string `json:"subject"`
	Verb    string `json:"verb,omitempty"`
	Caller  string `json:"caller,omitempty"`
	Op      string `json:"op"`
	IsOp    bool   `json:"is_op"` // whether the subject names Op
}

type inboxCase struct {
	Caller  string `json:"caller"`
	Subject string `json:"subject"`
	Own     bool   `json:"own"`
}

type ruleCase struct {
	Calls   []string `json:"calls"`
	Target  string   `json:"target"`
	Op      string   `json:"op"`
	Allowed bool     `json:"allowed"`
}

type identityCase struct {
	Caller   string `json:"caller"` // the token in the subject
	Name     string `json:"name"`
	Operator bool   `json:"operator"`
	Known    bool   `json:"known"`
	Text     string `json:"text"`
	Key      string `json:"key"`    // an idempotency key
	Scoped   string `json:"scoped"` // the same made the caller's own
}

func identityGoldenCases(t *testing.T) identityGolden {
	t.Helper()
	const app, name = "demo", "counter"
	g := identityGolden{
		Received: receivedCase{Data: wire.DataFromAnyone(app, name), Calls: wire.CallsFromAnyone(app, name),
			Casts: wire.CastsFromAnyone(app, name), Ctl: wire.LordCtlFrom(name), Inbox: wire.IdentityInbox(name)},
		BadRules:    []string{"", ":op", "memory:", "a.b", ">", "mem*", "a b", "č"},
		Environment: []string{wire.EnvNkey, wire.EnvRights},
	}
	for _, op := range []string{"search", "get_all-2", "", "a.b", "*", ">", "a=b", "č", "a b", "=", "=2E", "\x00", "\n", "😀", "\ufffd", "A/z:0"} {
		g.OpTokens = append(g.OpTokens, opTokenCase{Op: op, Token: wire.OpToken(op)})
		g.Addressed = append(g.Addressed, addressCase{Target: name, Caller: "runner", Op: op,
			Call: wire.CallFrom(app, name, "runner", op), Cast: wire.CastFrom(app, name, "runner", op)})
	}
	for _, c := range []struct{ subject, op string }{
		{"aether.demo.counter.call.runner.get", "get"},
		{"aether.demo.counter.call.runner.get", "set"},
		{"aether.demo.counter.cast._operator.a=2Eb", "a.b"},
		{"aether.demo.counter.cast.runner.a=2Eb", "a=2Eb"},
		{"aether.demo.counter.cast.runner.=", ""},
		{"aether.demo.counter.call", ""}, {"aether.demo.counter.evt", ""}, {"aether.demo.counter.evt.x.y", "y"},
		{"aether.demo.counter.info.runner.get", "get"}, {"x.demo.counter.call.runner.get", "get"},
		{"aether.demo.counter.call.runner", "runner"}, {"aether.demo.counter.call.runner.get.x", "get"}, {"", ""},
	} {
		p := parsedCase{Subject: c.subject, Op: c.op}
		if from, ok := wire.ParseFrom(c.subject); ok {
			p.Verb, p.Caller, p.IsOp = from.Verb, from.Caller, from.Is(c.op)
		}
		g.Parsed = append(g.Parsed, p)
	}
	for _, s := range []string{"_INBOX.id.runner.x", "_INBOX.id.runner.x.y", "_INBOX.id.runner", "_INBOX.id.runner.",
		"_INBOX.id.runner2.x", "_INBOX.id.memory.x", "_INBOX.x", "aether.demo.counter.call.runner.get", ""} {
		g.Inboxes = append(g.Inboxes, inboxCase{Caller: "runner", Subject: s, Own: wire.IsInboxOf("runner", s)})
	}
	for _, c := range []ruleCase{
		{Calls: []string{}, Target: "memory", Op: "find"},
		{Calls: []string{"memory"}, Target: "memory", Op: "find"},
		{Calls: []string{"memory"}, Target: "memory", Op: ""},
		{Calls: []string{"memory"}, Target: "memory2", Op: "find"},
		{Calls: []string{"registry:describe", "memory"}, Target: "registry", Op: "describe"},
		{Calls: []string{"registry:describe"}, Target: "registry", Op: "unregister"},
		{Calls: []string{"registry:describe"}, Target: "registry", Op: ""},
		{Calls: []string{"registry:a:b"}, Target: "registry", Op: "a:b"},
		{Calls: []string{"*"}, Target: "anything", Op: "at all"},
		{Calls: []string{"*:ping"}, Target: "anything", Op: "ping"},
		{Calls: []string{"*:ping"}, Target: "anything", Op: "pong"},
	} {
		rules, err := identity.ParseRules(c.Calls)
		if err != nil {
			t.Fatal(err)
		}
		c.Allowed = identity.Covered(rules, identity.Rule{Target: c.Target, Op: c.Op})
		g.Rules = append(g.Rules, c)
	}
	for _, rest := range []string{``,
		`,"v":1`, `,"v":-1`, `,"v":null`, `,"v":"1"`, `,"v":1.5`, `,"v":true`, `,"v":[1]`, `,"v":1e400`,
		`,"id":"x"`, `,"id":null`, `,"id":1`, `,"id":{"a":1}`, `,"trace":"t"`, `,"trace":["a"]`, `,"trace":false`,
		`,"idem":""`, `,"idem":0`, `,"idem":{}`, `,"from":[]`, `,"from":null`, `,"to":7`, `,"status":{}`, `,"status":"odd"`,
		`,"ts":1700000000000`, `,"ts":"now"`, `,"ts":false`, `,"deadline":0`, `,"deadline":9007199254740993`, `,"deadline":null`,
		`,"deadline":{"toString":1}`, `,"deadline":"5"`, `,"deadline":0.5`, `,"deadline":[]`,
		`,"error":null`, `,"error":{}`, `,"error":{"type":"a","code":null,"message":"m","retryable":true}`, `,"error":"e"`, `,"error":0`,
		`,"error":[]`, `,"error":{"type":0}`, `,"error":{"message":[]}`, `,"error":{"retryable":0}`,
		`,"payload":null`, `,"payload":[{"a":"\ud800"}]`, `,"payload":NaN`, `,"payload":[-Infinity]`, `,"payload":'a'`, `,"unknown":[1]`,
	} {
		g.Envelopes = append(g.Envelopes, envelopeCase{Data: `{"kind":"call","op":"get"` + rest + `}`})
	}
	for _, data := range []string{``, ` `, `null`, `5`, `"get"`, `[]`, `{}`, `{"kind":"call"}`, `{"kind":"call","op":null}`, `{"kind":"call","op":"set"}`,
		`{"kind":"cast","op":"get"}`, `{"kind":null,"op":"get"}`, `{"kind":"call","op":["get"]}`, `{"kind":["call"],"op":"get"}`,
		"\ufeff" + `{"kind":"call","op":"get"}`, ` {"kind":"call","op":"get"}` + "\n", `{"kind":"call","op":"get"}}`, `{"kind":"call","op":"get",}`,
	} {
		g.Envelopes = append(g.Envelopes, envelopeCase{Data: data})
	}
	mb := &mailbox{identified: true, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	for i, c := range g.Envelopes {
		l := &letter{mb: mb, subject: wire.CallFrom(app, name, "runner", "get"), data: []byte(c.Data)}
		_, g.Envelopes[i].OK = l.open()
	}
	for _, s := range g.BadRules {
		if _, err := identity.ParseRule(s); err == nil {
			t.Errorf("%q passes for a rule", s)
		}
	}
	for _, c := range []struct{ caller, key string }{{"runner", "order-42"}, {"runner", ""}, {wire.OperatorCaller, "order-42"}, {"", "order-42"}} {
		i := identityOf(c.caller)
		g.Identities = append(g.Identities, identityCase{Caller: c.caller, Name: i.Name, Operator: i.Operator, Known: i.Known(),
			Text: i.String(), Key: c.key, Scoped: i.scope(c.key)})
	}
	return g
}

func TestIdentityGolden(t *testing.T) {
	var got bytes.Buffer
	enc := json.NewEncoder(&got)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(identityGoldenCases(t)); err != nil {
		t.Fatal(err)
	}
	if *updateIdentity {
		if err := os.WriteFile(identityGoldenPath, got.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(identityGoldenPath)
	if err != nil {
		t.Fatalf("%v (run with -update to generate)", err)
	}
	if !bytes.Equal(got.Bytes(), want) {
		t.Errorf("identities on the wire differ from %s; after an intentional change run with -update\n%s", identityGoldenPath, got.Bytes())
	}
}
