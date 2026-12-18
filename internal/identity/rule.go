// Package identity holds what both ends of an identified bus share: the rules that say whom a thrall
// may call, and the client side of an identity (its credentials, its inbox and the subjects it sends
// on). The server side, which issues the identities and enforces them, is in internal/ether.
package identity

import (
	"fmt"
	"strings"

	"github.com/hamicek/aether/internal/wire"
)

// Rule is one entry of a thrall's calls list: a target, and optionally a single operation of it.
type Rule struct {
	Target string // a thrall's name, or "*" for every thrall of the app
	Op     string // empty = every operation
}

// Any is the target of a rule that covers every thrall.
const Any = "*"

// ParseRule reads an entry of a calls list: "memory", "registry:describe" or "*".
func ParseRule(s string) (Rule, error) {
	target, op, hasOp := strings.Cut(s, ":")
	if target != Any && !wire.IsToken(target) {
		return Rule{}, fmt.Errorf("calls: %q does not name a thrall", s)
	}
	if hasOp && op == "" {
		return Rule{}, fmt.Errorf("calls: %q names no operation after the colon", s)
	}
	return Rule{Target: target, Op: op}, nil
}

// ParseRules reads a whole calls list.
func ParseRules(list []string) ([]Rule, error) {
	rules := make([]Rule, 0, len(list))
	for _, s := range list {
		r, err := ParseRule(s)
		if err != nil {
			return nil, err
		}
		rules = append(rules, r)
	}
	return rules, nil
}

func (r Rule) String() string {
	if r.Op == "" {
		return r.Target
	}
	return r.Target + ":" + r.Op
}

// Covers reports whether everything other allows is allowed by r too.
func (r Rule) Covers(other Rule) bool {
	return (r.Target == Any || r.Target == other.Target) && (r.Op == "" || r.Op == other.Op)
}

// Covered reports whether one of the rules allows want.
func Covered(rules []Rule, want Rule) bool {
	for _, r := range rules {
		if r.Covers(want) {
			return true
		}
	}
	return false
}
