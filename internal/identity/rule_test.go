package identity

import "testing"

func TestParseRule(t *testing.T) {
	for s, want := range map[string]Rule{
		"memory": {Target: "memory"}, "registry:describe": {Target: "registry", Op: "describe"}, "*": {Target: "*"}, "*:ping": {Target: "*", Op: "ping"}, "a:b:c": {Target: "a", Op: "b:c"},
	} {
		got, err := ParseRule(s)
		if err != nil || got != want {
			t.Errorf("ParseRule(%q) = %+v, %v", s, got, err)
		}
		if got.String() != s {
			t.Errorf("%q is written back as %q", s, got)
		}
	}
	for _, s := range []string{"", ":op", "memory:", "a.b", ">", "mem*", "a b"} {
		if r, err := ParseRule(s); err == nil {
			t.Errorf("ParseRule(%q) = %+v, want an error", s, r)
		}
	}
}

func TestCovered(t *testing.T) {
	rules := []Rule{{Target: "memory"}, {Target: "registry", Op: "describe"}}
	for want, ok := range map[Rule]bool{
		{Target: "memory"}:                     true,
		{Target: "memory", Op: "find"}:         true,
		{Target: "registry", Op: "describe"}:   true,
		{Target: "registry"}:                   false,
		{Target: "registry", Op: "unregister"}: false,
		{Target: "*"}:                          false,
	} {
		if Covered(rules, want) != ok {
			t.Errorf("Covered(%s) = %v", want, !ok)
		}
	}
	if !Covered([]Rule{{Target: "*"}}, Rule{Target: "x", Op: "y"}) {
		t.Error("* does not cover a single operation")
	}
}
