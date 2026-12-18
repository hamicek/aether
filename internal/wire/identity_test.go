package wire

import "testing"

func TestOpToken(t *testing.T) {
	for op, want := range map[string]string{
		"search": "search", "get_all-2": "get_all-2", "": "=", "a.b": "a=2Eb", "*": "=2A", ">": "=3E", "a=b": "a=3Db", "č": "=C4=8D", "a b": "a=20b",
	} {
		if got := OpToken(op); got != want {
			t.Errorf("OpToken(%q) = %q, want %q", op, got, want)
		}
	}
}

func TestParseFrom(t *testing.T) {
	a, ok := ParseFrom(CallFrom("app", "memory", "runner", "a.b"))
	if !ok || a.Verb != "call" || a.Caller != "runner" || !a.Is("a.b") || a.Is("a") {
		t.Fatalf("parsed %+v, %v", a, ok)
	}
	if a, ok = ParseFrom(CastFrom("app", "memory", "runner", "")); !ok || a.Verb != "cast" || !a.Is("") {
		t.Fatalf("parsed %+v, %v", a, ok)
	}
	for _, s := range []string{Call("app", "memory"), Cast("app", "memory"), EventLog("app", "memory"), "aether.app.memory.evt.x.y", "x.app.memory.call.a.b", "aether.app.memory.call.a", "aether.app.memory.call.a.b.c", ""} {
		if _, ok := ParseFrom(s); ok {
			t.Errorf("%q passed for an identified message", s)
		}
	}
}

func TestIdentityInbox(t *testing.T) {
	if got := CallerOfInbox(IdentityInbox("runner")); got != "runner" {
		t.Errorf("caller of its inbox = %q", got)
	}
	if got := CallerOfInbox("_INBOX"); got != "" {
		t.Errorf("the default inbox belongs to %q", got)
	}
	for s, want := range map[string]bool{
		IdentityInbox("runner") + ".x":   true,
		IdentityInbox("runner") + ".x.y": true,
		IdentityInbox("runner"):          false,
		IdentityInbox("runner") + ".":    false,
		IdentityInbox("runner2") + ".x":  false,
		IdentityInbox("memory") + ".x":   false,
		"_INBOX.x":                       false,
		"aether.app.memory.call.a.b":     false,
		"":                               false,
	} {
		if got := IsInboxOf("runner", s); got != want {
			t.Errorf("IsInboxOf(runner, %q) = %v", s, got)
		}
	}
	if IsInboxOf("", IdentityInbox("")+".x") {
		t.Error("nobody has an inbox")
	}
}
