package thrall

import (
	"time"

	"github.com/hamicek/aether/internal/wire"
)

// callPool is what a concurrent web thrall has in place of serialized handling for its calls: it
// runs up to limit handlers at once and makes the rest wait their turn.
//
// How many calls may wait is bounded by the mailbox: a call stays in it - counted in its depth -
// from its admission until it is answered, whether it runs, waits for a slot or is dropped. How
// long a call waits is bounded by its caller. Every call the pool is given waits on its own
// goroutine for a free slot; if its deadline passes first, it is dropped right then - unexecuted,
// accounted and answered exactly as the deadline gate drops a call - so calls nobody waits for any
// more do not pile up behind slow handlers. A call that carries no deadline waits as long as it
// takes, as it always has. Slots are handed out in arrival order in practice, but a concurrent
// thrall makes no ordering promise between requests.
type callPool struct {
	slots chan struct{} // one token per running handler
	gate  deadlineGate
	stats *mailboxStats
}

func newCallPool(limit int, gate deadlineGate, stats *mailboxStats) *callPool {
	return &callPool{slots: make(chan struct{}, limit), gate: gate, stats: stats}
}

// submit takes one admitted call and returns at once. handle runs on the call's own goroutine
// when a slot is free and the call's caller is still waiting; otherwise the call is dropped and
// respond carries the deadline_exceeded reply. Either way the letter is done once the call is
// answered, which is what a drain waits for.
func (p *callPool) submit(l *letter, e wire.Envelope, respond func(wire.Envelope), handle func()) {
	go func() {
		defer l.done()
		if overdue, expired := p.acquire(e); expired {
			p.gate.expire(e, overdue, respond)
			return
		}
		defer p.release()
		// The slot may have come free at the very moment the deadline passed; the gate decides,
		// as it does for serialized handling, at the last moment before the handler would run.
		if p.gate.drop(e, respond) {
			return
		}
		p.stats.started()
		defer p.stats.end(l.received)
		handle()
	}()
}

// acquire waits for a free slot. It reports expired - with how long past its deadline the call is -
// when the call's deadline (plus the skew tolerance) passes first; the slot is then not taken.
func (p *callPool) acquire(e wire.Envelope) (overdue time.Duration, expired bool) {
	wait, bounded := p.gate.expiresIn(e, time.Now())
	if !bounded {
		p.slots <- struct{}{}
		return 0, false
	}
	// One past the tolerance, so that a call dropped here is expired by the gate's own rule
	// (strictly later than deadline + skew).
	timer := time.NewTimer(wait + time.Millisecond)
	defer timer.Stop()
	select {
	case p.slots <- struct{}{}:
		return 0, false
	case <-timer.C:
		overdue, _ = e.Expired(time.Now(), p.gate.skew)
		return overdue, true
	}
}

func (p *callPool) release() { <-p.slots }
