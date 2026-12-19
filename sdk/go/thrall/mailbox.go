package thrall

// The mailbox is the one place a thrall's calls and casts enter: every behaviour (GenServer, web,
// FSM, event manager) reads its messages through it. It is bounded - by a message count and a byte
// total (see wire.DefaultMailboxMax) - and it decides at the moment a message arrives: a message it
// admits is held until its handler has finished with it, a message it cannot hold is turned away
// at once. A refused call is answered "overloaded" (retryable: nothing was queued or run), a
// refused cast is dropped and counted. Supervision (ctl) and info never pass through it, so the
// lord can always reach a thrall, however full its mailbox.
//
// The TS and Python SDKs implement the same mailbox to the same rules: what is admitted, what
// mailbox_depth means, and the words of the overload log lines.

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/wire"
)

// mailboxLimits bound a thrall's mailbox: how many messages it may hold and how many bytes those
// messages may add up to.
type mailboxLimits struct {
	max      int
	maxBytes int64
}

// mailboxLimitsFromEnv reads the limits the lord injected (or the thrall inherited from the lord's
// environment). A value that is not a positive integer is ignored rather than trusted, and the
// default applies.
func mailboxLimitsFromEnv() mailboxLimits {
	limits := mailboxLimits{max: wire.DefaultMailboxMax, maxBytes: wire.DefaultMailboxMaxBytes}
	if n, ok := positiveFromEnv(wire.EnvMailboxMax, strconv.IntSize); ok {
		limits.max = int(n)
	}
	if n, ok := positiveFromEnv(wire.EnvMailboxMaxBytes, 64); ok {
		limits.maxBytes = n
	}
	return limits
}

// positiveFromEnv reads an env variable as a positive integer that fits bitSize bits. Every SDK
// reads these limits by the same rule: only a non-empty run of ASCII decimal digits counts - no
// sign, no spaces, no exponent - so a value one SDK accepts no other SDK ignores.
func positiveFromEnv(key string, bitSize int) (int64, bool) {
	v := os.Getenv(key)
	if v == "" || strings.TrimLeft(v, "0123456789") != "" {
		return 0, false
	}
	n, err := strconv.ParseInt(v, 10, bitSize)
	return n, err == nil && n > 0
}

// mailboxStats collects the thrall's self-metrics reported on each heartbeat, apart from what the
// mailbox itself knows (its depth): how many messages have a handler running right now (running),
// how long the most recent one took from its admission (latency), how many have been processed in
// total, how many calls were dropped unexecuted because their deadline had passed, how many
// messages the mailbox turned away because it was full, and how many durable casts were given up as
// poison (see deliveries.go).
//
// A handled message is accounted with started when its turn comes and its handler is about to run,
// and end when the handler has returned. A call dropped before its turn is accounted with expire
// instead. Neither releases the message from the mailbox: that is the letter's done.
type mailboxStats struct {
	running    atomic.Int64
	processed  atomic.Uint64
	expired    atomic.Uint64
	panics     atomic.Uint64 // handler crashes contained by a web thrall
	overloaded atomic.Uint64 // calls refused because the mailbox was full
	dropped    atomic.Uint64 // casts dropped because the mailbox was full
	poison     atomic.Uint64 // durable casts given up as poison
	lastNs     atomic.Int64  // duration of the most recent message, from admission to handled, in ns
}

// started marks the message's turn: it stops waiting and its handler runs. Paired with end.
func (s *mailboxStats) started() {
	s.running.Add(1)
}

// end records a handled message; received is when the mailbox admitted it.
func (s *mailboxStats) end(received time.Time) {
	s.lastNs.Store(int64(time.Since(received)))
	s.processed.Add(1)
	s.running.Add(-1)
}

// expire accounts a call that left the mailbox without being handled because its caller had
// stopped waiting: it is not a processed message nor a latency sample.
func (s *mailboxStats) expire() {
	s.expired.Add(1)
}

// snapshot reads the counters. The depth and the mailbox limit are the mailbox's to add (see
// mailbox.snapshot); a thrall without a mailbox (an edge) reports them as zero.
func (s *mailboxStats) snapshot() wire.HeartbeatMetrics {
	return wire.HeartbeatMetrics{
		MailboxLatencyMs: float64(s.lastNs.Load()) / float64(time.Millisecond),
		ProcessedTotal:   s.processed.Load(),
		ExpiredTotal:     s.expired.Load(),
		InFlight:         int(s.running.Load()),
		PanicsTotal:      s.panics.Load(),
		OverloadedTotal:  s.overloaded.Load(),
		DroppedTotal:     s.dropped.Load(),
		PoisonTotal:      s.poison.Load(),
	}
}

// metricsSource is what a heartbeat reports: a thrall's mailbox, or bare stats for a thrall that
// has none.
type metricsSource interface {
	snapshot() wire.HeartbeatMetrics
}

// letter is one message the mailbox holds, from its admission until done.
type letter struct {
	mb       *mailbox
	msg      *nats.Msg // the core message, for its subject and reply; nil for a message held by hold
	data     []byte
	size     int64
	received time.Time
	subject  string   // the subject of a message held by hold that has one (a durable cast)
	caller   Identity // who sent it, once open has read it; unknown while identities are off
}

// done releases the message from the mailbox once it has been dealt with - handled, refused by its
// handler, expired in the gate, whatever the outcome. Called exactly once per letter.
func (l *letter) done() { l.mb.release(l) }

// admission is the mailbox's verdict on an arriving message.
type admission int

const (
	admitted admission = iota
	refused            // the mailbox is full
	closing            // the mailbox has stopped taking messages (a drain)
)

// mailbox is a thrall's bounded mailbox. Core messages arrive on async subscriptions; the
// subscription callback admits or refuses each one and queues what it admits for a single worker,
// which hands the messages on in arrival order (so a serialized thrall stays FIFO). A message can
// also be held without passing through the queue (hold): one the thrall has already taken
// elsewhere and cannot refuse, such as a durable cast or a state timeout. Everything held counts
// toward the limits until its letter is done.
type mailbox struct {
	limits mailboxLimits
	stats  *mailboxStats
	log    *slog.Logger

	identified bool // the bus runs with identities; set before the mailbox runs

	mu     sync.Mutex
	ready  sync.Cond // signalled when a letter is queued or the mailbox closes
	queue  []*letter // admitted core messages the worker has not taken yet, oldest first
	depth  int       // messages held: queued, being handled, or held outside the queue
	bytes  int64     // their total size
	closed bool      // a drain began: nothing more is admitted
	subs   []*nats.Subscription

	// The overload episode under way, if any: it starts with the first message turned away and
	// ends once the mailbox is down to half of both its limits. Logged at both ends, never in
	// between.
	full    bool
	refused uint64 // calls refused in this episode
	dropped uint64 // casts dropped in this episode

	// released is closed at the next release, or when the mailbox closes; nil while nobody waits.
	released chan struct{}

	// held counts the letters not yet done, so a drain can wait for every admitted message.
	held sync.WaitGroup
}

func newMailbox(limits mailboxLimits, stats *mailboxStats, log *slog.Logger) *mailbox {
	mb := &mailbox{limits: limits, stats: stats, log: log}
	mb.ready.L = &mb.mu
	return mb
}

// subscribe makes subject a source of the mailbox. The subscription is asynchronous, so the
// mailbox decides on each message the moment the client library hands it over; the library's own
// pending limit stays in place behind the mailbox as the last line of defense, counted in the
// heartbeat's nats_dropped_total. The library must not decide before the mailbox does, so both of
// its limits leave room:
//   - the message limit is never below the library's default: its reader queues a whole socket
//     read before the callback sees any of it, and a limit of max would drop the tail of one burst
//     (a call among it would time out instead of being answered overloaded);
//   - the byte limit leaves room for one message of the largest size the bus carries on top of the
//     mailbox's own, so the library never drops a message only for being large - a message the
//     mailbox would admit into an empty mailbox.
//
// Memory stays bounded by the byte limit.
func (mb *mailbox) subscribe(nc *nats.Conn, subject string) error {
	sub, err := nc.Subscribe(subject, mb.receive)
	if err != nil {
		return err
	}
	if err := sub.SetPendingLimits(libraryPendingMsgs(mb.limits.max), libraryPendingBytes(mb.limits.maxBytes, nc.MaxPayload())); err != nil {
		_ = sub.Unsubscribe()
		return fmt.Errorf("mailbox %s: pending limits: %w", subject, err)
	}
	mb.mu.Lock()
	mb.subs = append(mb.subs, sub)
	mb.mu.Unlock()
	return nil
}

// libraryPendingMsgs is the client library's pending message limit behind a mailbox of mailboxMax
// messages: the library's own default, or mailboxMax when that is larger.
func libraryPendingMsgs(mailboxMax int) int {
	return max(mailboxMax, nats.DefaultSubPendingMsgsLimit)
}

// libraryPendingBytes is the client library's pending byte limit behind a mailbox of maxBytes: room
// for one message of maxPayload on top. It saturates rather than wrap, since nats.go reads a
// negative limit as no limit at all.
func libraryPendingBytes(maxBytes, maxPayload int64) int {
	if maxBytes > int64(math.MaxInt)-maxPayload {
		return math.MaxInt
	}
	return int(maxBytes + maxPayload)
}

// receive is the subscription callback: the mailbox's single point of admission. Only calls and
// casts are mailbox messages; anything else on the subject (info) is out of band and ignored, as it
// always was. A call the mailbox cannot hold is answered at once; nothing about it runs - no
// handler, no idempotency cache, no deadline gate.
func (mb *mailbox) receive(msg *nats.Msg) {
	verb := mb.verbOf(msg.Subject)
	if verb != "call" && verb != "cast" {
		return
	}
	if mb.identified && !mayAnswer(msg) {
		mb.logForeign(msg.Subject, "it wants its reply elsewhere than in an inbox of its sender")
		return
	}
	// A call without a reply subject has nobody to answer, so if it cannot be held it goes the
	// way of a cast.
	call := verb == "call" && msg.Reply != ""
	if mb.offer(msg, call) != refused || !call {
		return
	}
	var e wire.Envelope
	if json.Unmarshal(msg.Data, &e) != nil {
		return // not an envelope: an admitted one would not be answered either
	}
	_ = msg.Respond(mustJSON(overloadedReply(e, mb.limits.max, mb.limits.maxBytes)))
}

// offer admits msg and queues it for the worker, or refuses it and counts the refusal. An empty
// mailbox admits any message, so a large one cannot be shut out for good. Once the mailbox has
// closed for a drain, a message still delivered is neither admitted nor counted: the thrall has
// stopped listening, and it is the same as one sent a moment later, which finds nobody.
func (mb *mailbox) offer(msg *nats.Msg, call bool) admission {
	size := int64(len(msg.Data))
	mb.mu.Lock()
	defer mb.mu.Unlock()
	if mb.closed {
		return closing
	}
	if mb.depth > 0 && (mb.depth >= mb.limits.max || mb.bytes+size > mb.limits.maxBytes) {
		mb.refuseLocked(call)
		return refused
	}
	mb.queue = append(mb.queue, mb.admitLocked(msg, msg.Data))
	mb.ready.Signal()
	return admitted
}

// hold admits a message the mailbox may not refuse because the thrall has already taken it: a
// durable cast fetched from its consumer, an FSM state timeout. It counts toward the depth and the
// bytes like any other, and the caller hands it to its handler itself; the worker's queue is not
// involved. It reports false once the mailbox has closed for a drain - the message must then be
// left alone (a durable cast stays unacknowledged and is redelivered).
func (mb *mailbox) hold(data []byte) (*letter, bool) {
	mb.mu.Lock()
	defer mb.mu.Unlock()
	if mb.closed {
		return nil, false
	}
	return mb.admitLocked(nil, data), true
}

func (mb *mailbox) admitLocked(msg *nats.Msg, data []byte) *letter {
	l := &letter{mb: mb, msg: msg, data: data, size: int64(len(data)), received: time.Now()}
	mb.depth++
	mb.bytes += l.size
	mb.held.Add(1)
	return l
}

// refuseLocked counts a message turned away and opens an overload episode if none is under way.
func (mb *mailbox) refuseLocked(call bool) {
	if !mb.full {
		mb.full, mb.refused, mb.dropped = true, 0, 0
		mb.log.Warn(fmt.Sprintf("mailbox full (%d messages, %d bytes; limit %d messages, %d bytes): refusing calls and dropping casts",
			mb.depth, mb.bytes, mb.limits.max, mb.limits.maxBytes))
	}
	if call {
		mb.refused++
		mb.stats.overloaded.Add(1)
	} else {
		mb.dropped++
		mb.stats.dropped.Add(1)
	}
}

// release takes a finished message out of the mailbox. It closes the overload episode once the
// mailbox is down to half of both its limits - not at the first free slot, so a mailbox hovering at
// a limit logs one episode rather than one per message, whichever limit it hovers at - and wakes
// whoever waits for a release.
func (mb *mailbox) release(l *letter) {
	mb.mu.Lock()
	mb.depth--
	mb.bytes -= l.size
	if mb.full && mb.depth <= mb.limits.max/2 && mb.bytes <= mb.limits.maxBytes/2 {
		mb.full = false
		mb.log.Info(fmt.Sprintf("mailbox recovered: refused %d calls and dropped %d casts while full", mb.refused, mb.dropped))
	}
	if mb.released != nil {
		close(mb.released)
		mb.released = nil
	}
	mb.mu.Unlock()
	mb.held.Done()
}

// vacancy is how many messages a reader that takes them in batches - the durable consumer - may
// take into the mailbox now, at most want. Every SDK sizes a durable batch by this same rule:
//   - no more than the places left under the message limit;
//   - once the reader knows how large its messages run (largest, the largest of its previous batch;
//     0 while unknown), no more than fit into the bytes left under the byte limit at that size, so
//     a batch of large casts does not push the mailbox past its byte limit and shut out every
//     call for as long as the backlog lasts;
//   - an empty mailbox has room for one message however large, as it admits any core message.
//
// When there is no room, wake is closed at the next release or when the mailbox closes for a
// drain; the room is then to be asked again. The room and wake are read under one lock, so a
// release in between cannot be missed, and a reader with no room waits instead of spinning.
func (mb *mailbox) vacancy(want int, largest int64) (room int, wake <-chan struct{}) {
	mb.mu.Lock()
	defer mb.mu.Unlock()
	if mb.closed {
		return 0, closedChan
	}
	room = min(want, max(mb.limits.max-mb.depth, 0))
	if largest > 0 {
		freeBytes := max(mb.limits.maxBytes-mb.bytes, 0)
		room = int(min(int64(room), freeBytes/largest))
	}
	if mb.depth == 0 {
		room = max(room, 1)
	}
	if room > 0 {
		return room, nil
	}
	if mb.released == nil {
		mb.released = make(chan struct{})
	}
	return 0, mb.released
}

// isClosed reports whether the mailbox has closed for a drain and takes nothing more.
func (mb *mailbox) isClosed() bool {
	mb.mu.Lock()
	defer mb.mu.Unlock()
	return mb.closed
}

// closedChan is a channel that is always closed, for a wait that is already over.
var closedChan = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// run starts the worker: it takes the queued messages one at a time, in arrival order, and hands
// each to deliver, which owns the letter from then on and must see that it is done - before it
// returns for a serialized thrall, later for a call it passes to a concurrent pool. The worker
// returns once the mailbox has closed and its queue is empty.
func (mb *mailbox) run(deliver func(*letter)) {
	go func() {
		for {
			l, ok := mb.next()
			if !ok {
				return
			}
			deliver(l)
		}
	}()
}

// next waits for the oldest queued letter. It reports false only when the mailbox has closed and
// nothing is left in the queue.
func (mb *mailbox) next() (*letter, bool) {
	mb.mu.Lock()
	defer mb.mu.Unlock()
	for len(mb.queue) == 0 {
		if mb.closed {
			return nil, false
		}
		mb.ready.Wait()
	}
	l := mb.queue[0]
	mb.queue[0] = nil // the slot must not keep a handled message alive
	mb.queue = mb.queue[1:]
	return l, true
}

// close begins a drain: the subscriptions are closed first, so a message sent from now on finds
// nobody listening (a caller is told so at once) and the messages the library still buffered are
// never handed over; then the mailbox stops admitting. What it already admitted stays and is
// worked off - see wait.
func (mb *mailbox) close() {
	mb.mu.Lock()
	subs := mb.subs
	mb.mu.Unlock()
	for _, sub := range subs {
		_ = sub.Unsubscribe()
	}
	mb.mu.Lock()
	defer mb.mu.Unlock()
	if mb.closed {
		return
	}
	mb.closed = true
	mb.ready.Broadcast()
	if mb.released != nil {
		close(mb.released)
		mb.released = nil
	}
}

// wait blocks until every message the mailbox admitted is done. Called after close, when nothing
// can be admitted any more.
func (mb *mailbox) wait() { mb.held.Wait() }

// snapshot is the heartbeat's view of the thrall: the counters, plus the depth - the messages the
// mailbox holds and those the client library has received but not yet handed to it - and the
// limit to read the depth against. nats_dropped_total is what the library itself discarded.
func (mb *mailbox) snapshot() wire.HeartbeatMetrics {
	// The counters (in_flight among them) are read before the depth: a message that starts in
	// between then shows as held and not yet running, never as more running than held.
	m := mb.stats.snapshot()
	mb.mu.Lock()
	depth, subs := mb.depth, mb.subs
	mb.mu.Unlock()
	waiting, natsDropped := 0, 0
	for _, sub := range subs {
		// Both fail once a drain has closed the subscription; it then has nothing waiting.
		if n, _, err := sub.Pending(); err == nil {
			waiting += n
		}
		if n, err := sub.Dropped(); err == nil {
			natsDropped += n
		}
	}
	m.MailboxDepth = depth + waiting
	m.MailboxMax = mb.limits.max
	m.NatsDroppedTotal = uint64(natsDropped)
	return m
}

// listen connects a thrall's mailbox to its subjects and starts the worker that hands each
// admitted message to deliver. A non-durable thrall reads call and cast from one wildcard
// subscription. A durable thrall reads its calls from the call subject and its casts from the
// durable consumer, which holds each cast in the mailbox while durableCast handles it; info stays
// outside the mailbox.
//
// It returns finish, the first half of a drain: the mailbox closes, the readers outside it return,
// and every message already admitted is done - after it, nothing runs any more but what the caller
// itself starts.
func listen(links links, app, name string, durable bool, mb *mailbox, deliver func(*letter),
	durableCast func(*letter, func()), log *slog.Logger, stop <-chan struct{}) (finish func(), err error) {
	// The readers outside the mailbox. A durable consumer may be acknowledging the cast it has just
	// handled when the stop comes; the drain waits for that too.
	var readers sync.WaitGroup
	read := func(loop func()) {
		readers.Add(1)
		go func() {
			defer readers.Done()
			loop()
		}()
	}
	finish = func() {
		mb.close()
		readers.Wait()
		mb.wait()
	}

	nc := links.bus
	mb.identified = identity.Of(nc) != ""
	mb.run(deliver)
	if !durable {
		return finish, mb.subscribe(nc, dataSubject(nc, app, name))
	}
	if err := mb.subscribe(nc, callSubject(nc, app, name)); err != nil {
		return finish, err
	}
	infoSub, err := nc.SubscribeSync(wire.Info(app, name))
	if err != nil {
		return finish, err
	}
	read(func() { verbLoop(infoSub, stop, func(*nats.Msg) {}) }) // TODO handleInfo
	read(func() { consumeDurableCast(links, app, name, log, stop, mb, durableCast) })
	return finish, nil
}
