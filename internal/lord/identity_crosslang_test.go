package lord

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hamicek/aether/internal/crosslang"
)

// foreignProbes are the command lines of the identity probe in the other languages
// (testdata/crosslang). Their names are fit for a thrall.
func foreignProbes(t *testing.T) map[string]string {
	t.Helper()
	bun, python, peers := crosslang.Tools(t, "nats, nkeys")
	return map[string]string{
		"typescript": fmt.Sprintf("exec %s '%s/identity.ts'", bun, peers),
		"python":     fmt.Sprintf("exec %s '%s/identity.py'", strings.Join(python, " "), peers),
	}
}

// Everything the Go SDK is held to on a node with identities, the attacks included, with every thrall
// of the node written in another language.
func TestCrossLanguageIdentity(t *testing.T) {
	for lang, probe := range foreignProbes(t) {
		t.Run(lang, func(t *testing.T) {
			if lang == "python" {
				t.Skip("the Python SDK does not know the accounts yet")
			}
			identityProbe = func(*testing.T) string { return probe }
			defer func() { identityProbe = goIdentityProbe }()
			for name, test := range map[string]func(*testing.T){
				"AllowedCallCarriesItsCaller":   TestIdentityAllowedCallCarriesItsCaller,
				"ForbiddenCallIsRefused":        TestIdentityForbiddenCallIsRefused,
				"CannotBeForged":                TestIdentityCannotBeForged,
				"KVThrallCannotForge":           TestIdentityKVThrallCannotForge,
				"CannotWriteThroughAReply":      TestIdentityThrallCannotWriteThroughAReply,
				"DurableCastKeepsItsCaller":     TestIdentityDurableCastKeepsItsCaller,
				"IdempotencyKeyIsTheCallersOwn": TestIdentityIdempotencyKeyIsTheCallersOwn,
				"ConfirmedCastsWithTheSameKey":  TestIdentityConfirmedCastsWithTheSameKey,
				"LordAnswersOnlyTheSender":      TestIdentityLordAnswersOnlyTheSender,
				"RuntimeChild":                  TestIdentityRuntimeChild,
				"RuntimeChildWithAMailbox":      TestIdentityRuntimeChildWithAMailbox,
				"RuntimeChildReadsItsLog":       TestIdentityRuntimeChildReadsItsLog,
				"EndsWithItsChild":              TestIdentityEndsWithItsChild,
				"KeepsOutsidersOff":             TestIdentityKeepsOutsidersOff,
				"SurvivesRestart":               TestIdentitySurvivesRestart,
				"StateOfADurableThrallIsItsOwn": TestIdentityDurableState,
				"PoisonCastIsGivenUp":           TestIdentityPoisonCast,
				"SingletonKeepsItsLock":         TestIdentitySingleton,
				"MalformedMessages":             TestIdentityMalformedMessages,
				"UnknownOperation":              TestIdentityUnknownOperation,
			} {
				t.Run(name, test)
			}
		})
	}
}

// One node with thralls of all three languages and of every kind: everybody calls everybody and
// everybody knows who called.
func TestCrossLanguageIdentityEveryPair(t *testing.T) {
	t.Skip("the Python SDK does not know the accounts yet")
	probes := foreignProbes(t)
	probes["go"] = goIdentityProbe(t)
	var specs []ThrallSpec
	for lang, probe := range probes {
		specs = append(specs, ThrallSpec{Name: lang, Cmd: probe, Calls: []string{"*"}},
			ThrallSpec{Name: lang + "-durable", Cmd: probe, Durable: true})
		if lang != "go" {
			specs = append(specs, ThrallSpec{Name: lang + "-fsm", Cmd: "PROBE_KIND=fsm " + probe},
				ThrallSpec{Name: lang + "-event", Cmd: "PROBE_KIND=event " + probe, Calls: []string{"log:report"}})
		}
	}
	specs = append(specs, ThrallSpec{Name: "log", Cmd: probes["go"]})
	n := startIdentified(t, "idpairs", specs...)

	noted := func(of, what string) {
		t.Helper()
		waitFor(t, 10*time.Second, what+" at "+of, func() bool {
			for _, note := range n.notes(of) {
				if note == what {
					return true
				}
			}
			return false
		})
	}
	for caller := range probes {
		for target := range probes {
			if caller != target { // a thrall that calls itself waits for itself
				if got := n.must(caller, "call", probeCall{Target: target, Op: "whoami"}); got != caller {
					t.Errorf("%s saw %s calling as %q", target, caller, got)
				}
			}
			n.must(caller, "cast", probeCall{Target: target, Op: "note"})
			noted(target, "note from "+caller)
			n.must(caller, "cast_confirmed", probeCall{Target: target + "-durable", Op: "note"})
			noted(target+"-durable", "note from "+caller)
			if target == "go" {
				continue
			}
			if got := n.must(caller, "call", probeCall{Target: target + "-fsm", Op: "whoami"}); got != caller {
				t.Errorf("the machine in %s saw %s calling as %q", target, caller, got)
			}
			n.must(caller, "cast", probeCall{Target: target + "-fsm", Op: "note"})
			noted(target+"-fsm", "note from "+caller)
			n.must(caller, "cast", probeCall{Target: target + "-event", Op: "happened"})
			noted("log", fmt.Sprintf("%s-event heard %s", target, caller))
		}
	}
}
