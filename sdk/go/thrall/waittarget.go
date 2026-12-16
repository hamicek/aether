package thrall

// Waiting for the target of a call to come up. A lord starts its thralls concurrently, so a thrall
// that calls another right after it starts may find nobody subscribed yet: the call fails at once
// with nats.ErrNoResponders. WithWaitForTarget turns that into a bounded wait. It is safe because
// it retries exactly that error, which means nobody received the message - so nothing ever runs
// twice.

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
)

// The pause between two attempts starts short, so a target that is a moment from subscribing is
// reached quickly, and doubles up to a ceiling, so a target that takes longer is not hammered.
const (
	waitFirstPause = 100 * time.Millisecond
	waitMaxPause   = time.Second
)

// WithWaitForTarget makes a call wait up to maxWait for its target to come up on the bus. While the
// call fails because nobody is subscribed to the target (nats.ErrNoResponders), it is sent again
// after a pause (100 ms, doubling up to 1 s); once maxWait has passed it returns that error, as a
// call without the option would have at once. Nothing else is retried - a timeout, an error reply
// from the target (a refusal, overloaded) or any other failure is returned as it happens - so a
// message the target has received is never sent again. Every attempt is a fresh call with the
// timeout given to Call; maxWait is the wait for the target on top of it. A maxWait of 0 or less
// does not wait.
//
// From a handler (Ctx.Call) the wait also ends at the deadline of the message being handled, if it
// has one: there is no point waiting for a target after the caller waiting for this handler has
// given up. Mind that the handler waits inside the thrall's mailbox: the thrall handles no other
// message meanwhile.
//
// Across a leaf node and a hub a missing target may surface as a timeout rather than as no
// responders; such a call is then not retried (the safe direction). Cast and CastConfirmed ignore
// the option: a publish never learns whether anybody received it.
func WithWaitForTarget(maxWait time.Duration) SendOption {
	return func(o *sendOpts) { o.waitForTarget = maxWait }
}

// OnWaitingForTarget registers a function called each time a call made with WithWaitForTarget
// found no target and is about to pause before trying again, with the target and how long the call
// has waited so far - for an edge that wants to tell its user the system is still coming up. It
// runs on the calling goroutine, so it should return quickly.
func OnWaitingForTarget(notify func(target string, waited time.Duration)) SendOption {
	return func(o *sendOpts) { o.onWaitingForTarget = notify }
}

// callWaitingForTarget runs attempt until it does not fail for want of a target, or until the wait
// is over: maxWait from now, or the deadline of the message a handler is handling (notAfter),
// whichever comes first. No attempt starts after that; the last error is returned unchanged, so
// errors.Is(err, nats.ErrNoResponders) still holds for the caller.
func callWaitingForTarget(target string, o sendOpts, attempt func() (json.RawMessage, error)) (json.RawMessage, error) {
	start := time.Now()
	until := start.Add(o.waitForTarget)
	if !o.notAfter.IsZero() && o.notAfter.Before(until) {
		until = o.notAfter
	}
	pause := waitFirstPause
	for {
		reply, err := attempt()
		if !errors.Is(err, nats.ErrNoResponders) {
			return reply, err
		}
		left := time.Until(until)
		if left <= 0 {
			return nil, err
		}
		if o.onWaitingForTarget != nil {
			o.onWaitingForTarget(target, time.Since(start))
		}
		time.Sleep(min(pause, left))
		if !time.Now().Before(until) {
			return nil, err
		}
		pause = min(2*pause, waitMaxPause)
	}
}
