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
// after a pause (100 ms, doubling up to 1 s, the last one cut short so that the last attempt is
// made when maxWait ends); if that attempt finds no target either, it returns that error, as a
// call without the option would have at once. Nothing else is retried - a timeout, an error reply
// from the target (a refusal, overloaded) or any other failure is returned as it happens - so a
// message the target has received is never sent again. Every attempt is a fresh call with the
// timeout given to Call; maxWait is the wait for the target on top of it. A maxWait of 0 or less
// does not wait.
//
// From a handler (Ctx.Call) the wait also ends at the deadline of the message being handled, if it
// has one and it comes first: there is no point waiting for a target after the caller waiting for
// this handler has given up, so the call gives up as soon as no further attempt fits before that
// deadline. Mind that the handler waits inside the thrall's mailbox: the thrall handles no other
// message meanwhile, and a drain waits for it too.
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
// runs on the calling goroutine, so it should return quickly; a panic in it propagates from Call.
func OnWaitingForTarget(notify func(target string, waited time.Duration)) SendOption {
	return func(o *sendOpts) { o.onWaitingForTarget = notify }
}

// callWaitingForTarget runs attempt until it does not fail for want of a target, or until the wait
// is over. The wait ends maxWait from now, and the last attempt is made at that instant. From a
// handler it may end earlier, at the deadline of the message being handled (notAfter); no attempt
// is made at that instant, since the caller of the handler has given up by then, so the call gives
// up as soon as the next attempt would not start before it. The last error is returned unchanged,
// so errors.Is(err, nats.ErrNoResponders) still holds for the caller.
func callWaitingForTarget(target string, o sendOpts, attempt func() (json.RawMessage, error)) (json.RawMessage, error) {
	start := time.Now()
	until := start.Add(o.waitForTarget)
	attemptAtEnd := true
	if !o.notAfter.IsZero() && o.notAfter.Before(until) {
		until, attemptAtEnd = o.notAfter, false
	}
	pause := waitFirstPause
	for final := false; ; {
		reply, err := attempt()
		if !errors.Is(err, nats.ErrNoResponders) || final {
			return reply, err
		}
		left := time.Until(until)
		if left <= 0 {
			return nil, err
		}
		if left <= pause {
			if !attemptAtEnd {
				return nil, err // the next attempt would not start before the handler's caller gives up
			}
			final = true // the pause ends with the wait, and so does the attempt after it
		}
		if o.onWaitingForTarget != nil {
			o.onWaitingForTarget(target, time.Since(start))
		}
		time.Sleep(min(pause, left))
		pause = min(2*pause, waitMaxPause)
	}
}
