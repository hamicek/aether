package fencing

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

const (
	interval = time.Second
	lease    = 3 * time.Second
	timeout  = 2 * time.Second
	hung     = time.Hour // a read of a dead bus, for a client without a timeout of its own
)

var (
	// strict is the shape of the singleton's policy, patient that of the lord's lease.
	strict  = Policy{Interval: interval, Lease: lease}
	patient = Policy{Interval: interval, Lease: lease, Recheck: true, ReadTimeout: timeout}

	errUnreachable = errors.New("unreachable")
)

// read is one scripted answer of the KV: it comes after the given delay.
type read struct {
	state State
	err   error
	after time.Duration
}

var (
	held       = read{state: Held}
	superseded = read{state: Superseded}
	missing    = read{state: Missing}
	failed     = read{err: errUnreachable}
)

func slow(r read, after time.Duration) read {
	r.after = after
	return r
}

// run plays the reads to the loop, the last one over and over, for a minute of the bubble's time. It
// returns when the loop gave the token up and why; fired is false when it never did.
func run(t *testing.T, policy Policy, reads ...read) (at time.Duration, reason string, fired bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		next := make(chan read, len(reads))
		for _, r := range reads {
			next <- r
		}
		last := reads[len(reads)-1]
		verify := func() (State, error) {
			r := last
			select {
			case r = <-next:
			default:
			}
			time.Sleep(r.after)
			return r.state, r.err
		}
		stop := make(chan struct{})
		go Loop("test fencing", verify, policy, quietLog(), stop, func(why string) {
			if fired {
				t.Error("onLost was called twice")
			}
			at, reason, fired = time.Since(start), why, true
		})
		time.Sleep(time.Minute)
		close(stop)
		time.Sleep(2 * hung) // let the abandoned reads end, the bubble waits for them
	})
	return at, reason, fired
}

func TestLoopFollowsThePolicy(t *testing.T) {
	const never = time.Duration(0)
	for _, tc := range []struct {
		name   string
		policy Policy
		reads  []read
		lostAt time.Duration
		reason string
	}{
		{"a held token is kept", patient, []read{held}, never, ""},
		{"a held token is kept, strict", strict, []read{held}, never, ""},

		{"a superseded epoch is final at once", patient, []read{held, superseded}, 2 * interval, "epoch superseded"},
		{"a superseded epoch is final at once, strict", strict, []read{held, superseded}, 2 * interval, "epoch superseded"},
		{"a successor may follow a missing key", patient, []read{missing, superseded}, 2 * interval, "epoch superseded"},

		{"a key that comes back is no loss", patient, []read{held, missing, held}, never, ""},
		{"a key that stays away is a loss on the second read", patient, []read{held, missing}, 3 * interval, "key gone"},
		{"two misses with a confirmation between them are no loss", patient, []read{missing, held, missing, held}, never, ""},
		{"a failed read is no first miss", patient, []read{held, failed, missing, held}, never, ""},
		{"a failed read between two misses changes nothing", patient, []read{missing, failed, missing}, 3 * interval, "key gone"},
		{"a missing key is a loss at once, strict", strict, []read{held, missing, held}, 2 * interval, "key gone"},

		{"failures within the lease are no loss", patient, []read{failed, failed, held}, never, ""},
		{"failures past the lease are a loss", patient, []read{failed}, 4 * interval, "unverifiable for over 3s: unreachable"},
		{"failures past the lease are a loss, strict", strict, []read{failed}, 4 * interval, "unverifiable for over 3s: unreachable"},

		// A read under way when the machine stopped fails long after the lease, with nothing wrong.
		{"one failure past the lease is no loss", Policy{Interval: interval, Lease: lease, Recheck: true},
			[]read{held, slow(failed, 10*time.Second), held}, never, ""},
		{"one failure past the lease is a loss, strict", strict,
			[]read{held, slow(failed, 10*time.Second), held}, 2*interval + 10*time.Second, "unverifiable for over 3s: unreachable"},

		// Two reads of a dead bus: 1 s + 2 s, 1 s + 2 s. The first one ends right on the lease.
		{"reads without an answer are cut short", patient, []read{slow(failed, hung)},
			2 * (interval + timeout), "unverifiable for over 3s: no answer within 2s"},
		{"a slow read within the timeout counts", patient, []read{slow(held, timeout-time.Millisecond)}, never, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at, reason, fired := run(t, tc.policy, tc.reads...)
			if fired != (tc.lostAt != never) || at != tc.lostAt || reason != tc.reason {
				t.Errorf("lost = %v at %s (%q), want at %s (%q)", fired, at, reason, tc.lostAt, tc.reason)
			}
		})
	}
}
