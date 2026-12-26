// Package fencing holds the self-fencing loop shared by processes the lord spawns: a thrall or an
// edge server periodically verifies a KV token (a singleton lock or the lord's liveness lease) and
// terminates itself when the token is lost, so no process outlives the authority that owns it. The
// loop is deliberately transport-agnostic - it takes a verify closure - so both the singleton lock
// and the lord lease reuse it.
package fencing

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"
)

// Config is a fencing token injected by the lord (an epoch + the KV key it stamps).
type Config struct {
	Key   string
	Epoch uint64
}

// ConfigFromEnv reads a token from the given epoch/key environment variables. ok is false when the
// process was not handed this kind of token (e.g. a non-singleton thrall, or one started without a
// lord), in which case the corresponding fencing loop must not run.
func ConfigFromEnv(epochEnv, keyEnv string) (Config, bool) {
	epoch, err := strconv.ParseUint(os.Getenv(epochEnv), 10, 64)
	if err != nil || epoch == 0 {
		return Config{}, false
	}
	key := os.Getenv(keyEnv)
	if key == "" {
		return Config{}, false
	}
	return Config{Key: key, Epoch: epoch}, true
}

// State is what one read of the KV says about a token.
type State int

const (
	// Unknown accompanies an error: the read did not conclude either way.
	Unknown State = iota
	// Held means the key still carries the epoch the process was handed.
	Held
	// Superseded means the key carries another epoch, so the authority was replaced.
	Superseded
	// Missing means there is no key: it expired or was released.
	Missing
)

// Policy says when the loop gives a token up. A superseded epoch is final under every policy.
type Policy struct {
	// Interval is the pause between two reads, counted from the end of the first one. After a stop of
	// the whole machine the next read therefore still leaves the authority an interval to renew.
	Interval time.Duration
	// Lease is how long reads may keep failing before the token counts as lost.
	Lease time.Duration
	// Recheck asks for a second read in a row before a missing key, or a failed read past the lease,
	// counts as a loss. It suits a token whose owner renews it under the same epoch even after it
	// expired. Such an owner may be alive and well while one read says otherwise: when the whole
	// machine stops for longer than the TTL, the key expires on wake-up before the owner renews it,
	// and a read under way at the time runs into its timeout.
	Recheck bool
	// ReadTimeout bounds one read; zero leaves it to the client's own timeout.
	ReadTimeout time.Duration
}

// Loop runs the self-fencing loop until stop is closed. It calls verify() every policy.Interval and
// onLost, at most once, when the token is lost: at once when the epoch was superseded, and by the
// policy when the key is missing or when the KV has been unreadable for longer than the lease.
// onLost is expected to terminate the process; label prefixes the logs.
func Loop(label string, verify func() (State, error), policy Policy, log *slog.Logger, stop <-chan struct{}, onLost func(reason string)) {
	lastConfirmed := time.Now()
	// What the reads since lastConfirmed said: any of them failed to confirm, and any found no key.
	var doubted, missing bool
	t := time.NewTimer(policy.Interval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
		}
		state, err := verifyWithin(policy.ReadTimeout, verify)
		switch {
		case err != nil:
			if time.Since(lastConfirmed) > policy.Lease && (doubted || !policy.Recheck) {
				onLost(fmt.Sprintf("unverifiable for over %s: %v", policy.Lease, err))
				return
			}
			log.Warn(label+": verify failed, will retry", slog.Any("err", err))
			doubted = true
		case state == Superseded:
			onLost("epoch superseded")
			return
		case state == Missing:
			if missing || !policy.Recheck {
				onLost("key gone")
				return
			}
			log.Warn(label + ": key gone, checking once more")
			doubted, missing = true, true
		default:
			lastConfirmed = time.Now()
			doubted, missing = false, false
		}
		t.Reset(policy.Interval)
	}
}

// verifyWithin calls verify and gives up on it after timeout (zero waits for as long as it takes). An
// abandoned call ends in the background with the client's own timeout and its answer is dropped.
func verifyWithin(timeout time.Duration, verify func() (State, error)) (State, error) {
	if timeout <= 0 {
		return verify()
	}
	type answer struct {
		state State
		err   error
	}
	answers := make(chan answer, 1)
	go func() {
		state, err := verify()
		answers <- answer{state, err}
	}()
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case a := <-answers:
		return a.state, a.err
	case <-t.C:
		return Unknown, fmt.Errorf("no answer within %s", timeout)
	}
}

// ExitOnLost is the production onLost: it logs the loss and terminates the process. Tests inject a
// channel-based onLost instead, so Loop stays verifiable without exiting.
func ExitOnLost(label, name string, log *slog.Logger) func(reason string) {
	return func(reason string) {
		log.Error(label+": self-terminating", slog.String("name", name), slog.String("reason", reason))
		os.Exit(1)
	}
}
