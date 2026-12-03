package thrall

// Tests of the bounded mailbox. The first half drives the mailbox directly - admission, the
// overload episode and its log lines, room for the durable consumer, the drain - with hand-made
// messages and no bus. The second half runs real thralls of every behaviour against an embedded
// ether: what a caller and a sender see when the mailbox is full, what the heartbeat reports, and
// that a drain finishes what was admitted. Whatever has to happen "while the mailbox is full" is
// arranged with a handler held on a channel, never with a sleep.

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/obs"
	"github.com/hamicek/aether/internal/wire"
)

// testMailbox is a mailbox with the default limits, for tests that only need somewhere to hold
// messages.
func testMailbox() *mailbox {
	return newMailbox(mailboxLimits{max: wire.DefaultMailboxMax, maxBytes: wire.DefaultMailboxMaxBytes}, &mailboxStats{}, discardLogger())
}

func castMsg(size int) *nats.Msg {
	return &nats.Msg{Subject: wire.Cast("ae", "box"), Data: make([]byte, size)}
}

func callMsg(size int) *nats.Msg {
	return &nats.Msg{Subject: wire.Call("ae", "box"), Reply: "_INBOX.test", Data: make([]byte, size)}
}

// take returns the oldest queued letter, failing the test when there is none.
func take(t *testing.T, mb *mailbox) *letter {
	t.Helper()
	mb.mu.Lock()
	queued := len(mb.queue)
	mb.mu.Unlock()
	if queued == 0 {
		t.Fatal("the mailbox queue is empty")
	}
	l, _ := mb.next()
	return l
}

func TestMailboxLimitsFromEnv(t *testing.T) {
	defaults := mailboxLimits{max: wire.DefaultMailboxMax, maxBytes: wire.DefaultMailboxMaxBytes}
	cases := []struct {
		max, maxBytes string
		want          mailboxLimits
	}{
		{"50", "1048576", mailboxLimits{max: 50, maxBytes: 1 << 20}},
		{"007", "0100", mailboxLimits{max: 7, maxBytes: 100}},
		{"7", "", mailboxLimits{max: 7, maxBytes: wire.DefaultMailboxMaxBytes}},
		{"9223372036854775807", "9223372036854775807", mailboxLimits{max: 1<<63 - 1, maxBytes: 1<<63 - 1}},
	}
	// Only a non-empty run of ASCII digits with a positive value that fits counts, the same in
	// every SDK; anything else leaves the default.
	for _, invalid := range []string{"", "0", "000", "-5", "+5", " 5", "5 ", "abc", "1.5", "1e3", "12abc", "0x10", "٥",
		"9223372036854775808", "99999999999999999999"} {
		cases = append(cases, struct {
			max, maxBytes string
			want          mailboxLimits
		}{invalid, invalid, defaults})
	}
	for _, tc := range cases {
		t.Setenv(wire.EnvMailboxMax, tc.max)
		t.Setenv(wire.EnvMailboxMaxBytes, tc.maxBytes)
		if got := mailboxLimitsFromEnv(); got != tc.want {
			t.Errorf("%s=%q %s=%q: limits = %+v, want %+v", wire.EnvMailboxMax, tc.max, wire.EnvMailboxMaxBytes, tc.maxBytes, got, tc.want)
		}
	}
}

// TestMailboxAdmission pins the admission rule: a message enters while the mailbox holds fewer
// than max messages and it keeps the total within maxBytes; an empty mailbox admits anything. A
// refused call and a refused cast are counted apart, and what was admitted leaves in arrival order.
func TestMailboxAdmission(t *testing.T) {
	stats := &mailboxStats{}
	mb := newMailbox(mailboxLimits{max: 3, maxBytes: 100}, stats, discardLogger())

	if got := mb.offer(castMsg(500), false); got != admitted {
		t.Fatalf("an empty mailbox must admit a message larger than its byte limit, got %v", got)
	}
	if got := mb.offer(castMsg(1), false); got != refused {
		t.Fatalf("a message past the byte limit must be refused, got %v", got)
	}
	take(t, mb).done()

	first, second := castMsg(40), castMsg(60)
	for _, msg := range []*nats.Msg{first, second} {
		if got := mb.offer(msg, false); got != admitted {
			t.Fatalf("a message within both limits was refused (%v)", got)
		}
	}
	if got := mb.offer(castMsg(1), false); got != refused {
		t.Fatalf("100 bytes held, limit 100: one more byte must be refused, got %v", got)
	}
	if got := mb.offer(callMsg(0), true); got != admitted {
		t.Fatalf("an empty message still fits under the byte limit, got %v", got)
	}
	if got := mb.offer(callMsg(0), true); got != refused {
		t.Fatalf("3 messages held, limit 3: the fourth must be refused, got %v", got)
	}

	m := mb.snapshot()
	if m.MailboxDepth != 3 || m.MailboxMax != 3 || m.OverloadedTotal != 1 || m.DroppedTotal != 2 {
		t.Fatalf("snapshot = %+v, want depth 3 of 3, 1 call refused, 2 casts dropped", m)
	}
	if l := take(t, mb); l.msg != first {
		t.Fatal("the mailbox must hand messages over in arrival order")
	}
	if l := take(t, mb); l.msg != second {
		t.Fatal("the mailbox must hand messages over in arrival order")
	}
}

// TestMailboxReleaseFreesItsPlace: a message holds its place until done, whatever happened to it,
// and its place is then free again for both limits.
func TestMailboxReleaseFreesItsPlace(t *testing.T) {
	mb := newMailbox(mailboxLimits{max: 2, maxBytes: 10}, &mailboxStats{}, discardLogger())
	for range 2 {
		if mb.offer(castMsg(5), false) != admitted {
			t.Fatal("a message within the limits was refused")
		}
	}
	l := take(t, mb)
	if mb.offer(castMsg(5), false) != refused {
		t.Fatal("a message taken by the worker but not done must still hold its place")
	}
	l.done()
	if mb.offer(castMsg(5), false) != admitted {
		t.Fatal("a done message must free its place")
	}
	if got := mb.snapshot().MailboxDepth; got != 2 {
		t.Fatalf("depth = %d, want 2", got)
	}
}

// TestMailboxOverloadEpisodeLogs: one warn line when the mailbox starts turning messages away, one
// info line with the episode's counts once it is down to half its limit, nothing in between - and
// a new episode is logged again.
func TestMailboxOverloadEpisodeLogs(t *testing.T) {
	var buf bytes.Buffer
	mb := newMailbox(mailboxLimits{max: 4, maxBytes: 1000}, &mailboxStats{}, obs.NewWithWriter(&buf))
	for range 4 {
		mb.offer(castMsg(10), false)
	}
	mb.offer(callMsg(10), true)
	mb.offer(castMsg(10), false)
	mb.offer(castMsg(10), false)

	const full = "mailbox full (4 messages, 40 bytes; limit 4 messages, 1000 bytes): refusing calls and dropping casts"
	if got := strings.Count(buf.String(), "mailbox full"); got != 1 || !strings.Contains(buf.String(), full) {
		t.Fatalf("want exactly one %q, log:\n%s", full, buf.String())
	}
	if !strings.Contains(buf.String(), "level=WARN") {
		t.Errorf("the start of an episode is a warning, log:\n%s", buf.String())
	}

	take(t, mb).done()           // 3 held: above half the limit, the episode goes on...
	mb.offer(castMsg(10), false) // ...and a message admitted meanwhile does not end it either
	take(t, mb).done()           // 3 held again
	if strings.Contains(buf.String(), "recovered") {
		t.Fatalf("an episode must not end above half the limit, log:\n%s", buf.String())
	}
	take(t, mb).done() // 2 held: half the limit, the episode ends
	take(t, mb).done() // 1 held: no second end

	const recovered = "mailbox recovered: refused 1 calls and dropped 2 casts while full"
	if got := strings.Count(buf.String(), "mailbox recovered"); got != 1 || !strings.Contains(buf.String(), recovered) {
		t.Fatalf("want exactly one %q, log:\n%s", recovered, buf.String())
	}
	if !strings.Contains(buf.String(), "level=INFO") {
		t.Errorf("the end of an episode is info, log:\n%s", buf.String())
	}

	for mb.snapshot().MailboxDepth < 4 {
		mb.offer(castMsg(10), false)
	}
	mb.offer(castMsg(10), false)
	if got := strings.Count(buf.String(), "mailbox full"); got != 2 {
		t.Fatalf("a second episode must be logged again, got %d starts, log:\n%s", got, buf.String())
	}
}

// TestMailboxOverloadEpisodeByBytes: an episode opened because the bytes ran out lasts until the
// bytes are down to half their limit too, not only the count. A mailbox hovering at its byte limit
// with a few large messages - refusing one, handling one, admitting one, over and over - logs one
// episode, not a warning and an info line per message.
func TestMailboxOverloadEpisodeByBytes(t *testing.T) {
	var buf bytes.Buffer
	mb := newMailbox(mailboxLimits{max: 100, maxBytes: 1000}, &mailboxStats{}, obs.NewWithWriter(&buf))
	for range 3 {
		if mb.offer(castMsg(300), false) != admitted {
			t.Fatal("a message within both limits was refused")
		}
	}
	for round := range 5 {
		if mb.offer(callMsg(300), true) != refused {
			t.Fatalf("round %d: 900 of 1000 bytes held, a message of 300 must be refused", round)
		}
		take(t, mb).done() // 2 messages and 600 bytes held: far below half the count, above half the bytes
		if mb.offer(castMsg(300), false) != admitted {
			t.Fatalf("round %d: 600 of 1000 bytes held, a message of 300 must be admitted", round)
		}
	}
	if got := strings.Count(buf.String(), "mailbox full"); got != 1 {
		t.Fatalf("a mailbox hovering at its byte limit must log one episode, got %d starts, log:\n%s", got, buf.String())
	}
	if strings.Contains(buf.String(), "recovered") {
		t.Fatalf("an episode must not end while the bytes are above half their limit, log:\n%s", buf.String())
	}

	take(t, mb).done() // 600 bytes: above half, the episode goes on
	take(t, mb).done() // 300 bytes: half the byte limit and well under half the count, it ends
	take(t, mb).done()
	const recovered = "mailbox recovered: refused 5 calls and dropped 0 casts while full"
	if got := strings.Count(buf.String(), "mailbox recovered"); got != 1 || !strings.Contains(buf.String(), recovered) {
		t.Fatalf("want exactly one %q once the mailbox drained, log:\n%s", recovered, buf.String())
	}
}

// isClosedChan reports whether c has been closed, without waiting.
func isClosedChan(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// TestMailboxVacancyByCount is the room the durable consumer fetches into, by the message limit:
// how many more messages fit, at most the batch it wants, and a channel to wait on when none does.
func TestMailboxVacancyByCount(t *testing.T) {
	mb := newMailbox(mailboxLimits{max: 2, maxBytes: 1000}, &mailboxStats{}, discardLogger())
	if room, _ := mb.vacancy(128, 0); room != 2 {
		t.Fatalf("room = %d, want 2", room)
	}
	if room, _ := mb.vacancy(1, 0); room != 1 {
		t.Fatalf("room = %d, want no more than the batch asked for", room)
	}

	held, ok := mb.hold([]byte("durable"))
	if !ok {
		t.Fatal("hold refused on an open mailbox")
	}
	mb.offer(castMsg(1), false)
	room, wake := mb.vacancy(128, 0)
	if room != 0 || wake == nil || isClosedChan(wake) {
		t.Fatalf("a full mailbox reported room %d (wake closed: %v)", room, wake != nil && isClosedChan(wake))
	}
	held.done()
	if !isClosedChan(wake) {
		t.Fatal("releasing a message must wake whoever waits for room")
	}

	// Held messages count toward the limit even past it: the consumer has already taken them.
	for range 3 {
		if _, ok := mb.hold(nil); !ok {
			t.Fatal("hold refused on an open mailbox")
		}
	}
	if room, _ := mb.vacancy(128, 0); room != 0 || mb.snapshot().MailboxDepth != 4 {
		t.Fatalf("room = %d, depth = %d; want 0 and 4", room, mb.snapshot().MailboxDepth)
	}
	if mb.offer(castMsg(1), false) != refused {
		t.Fatal("held messages must count toward the limit")
	}
	_, waiting := mb.vacancy(128, 0)
	mb.close()
	if !isClosedChan(waiting) {
		t.Fatal("a drain must wake whoever waits for room")
	}
	if room, wake := mb.vacancy(128, 0); room != 0 || !isClosedChan(wake) {
		t.Fatalf("a closed mailbox must have no room and nothing to wait for, got room %d", room)
	}
}

// TestMailboxVacancyByBytes: once the consumer knows how large its casts run, the room is also
// what fits into the bytes left at that size. With the bytes used up and places left by count,
// there is no room and the wait lasts until a message leaves - it is not over at once, which would
// spin the consumer. An empty mailbox has room for one cast however large.
func TestMailboxVacancyByBytes(t *testing.T) {
	mb := newMailbox(mailboxLimits{max: 100, maxBytes: 1000}, &mailboxStats{}, discardLogger())
	if room, _ := mb.vacancy(128, 0); room != 100 {
		t.Fatalf("room with sizes unknown = %d, want the 100 places left by count", room)
	}
	if room, _ := mb.vacancy(128, 300); room != 3 {
		t.Fatalf("room for casts of 300 bytes in 1000 = %d, want 3", room)
	}
	if room, _ := mb.vacancy(128, 5000); room != 1 {
		t.Fatalf("an empty mailbox has room for one cast larger than its byte limit, got %d", room)
	}

	first, _ := mb.hold(make([]byte, 600))
	second, _ := mb.hold(make([]byte, 300))
	if room, _ := mb.vacancy(128, 50); room != 2 {
		t.Fatalf("room for casts of 50 bytes in the 100 left = %d, want 2", room)
	}
	room, wake := mb.vacancy(128, 300)
	if room != 0 || wake == nil {
		t.Fatalf("900 of 1000 bytes held: room for a cast of 300 = %d, want 0", room)
	}
	if isClosedChan(wake) {
		t.Fatal("no room by bytes while places are left by count: the wait must not be over at once")
	}
	first.done()
	if !isClosedChan(wake) {
		t.Fatal("a release must wake whoever waits for room")
	}
	if room, _ := mb.vacancy(128, 300); room != 2 {
		t.Fatalf("300 of 1000 bytes held: room for casts of 300 = %d, want 2", room)
	}

	// Past the byte limit (a held message cannot be refused) the room is none, not negative.
	over, _ := mb.hold(make([]byte, 2000))
	if room, _ := mb.vacancy(128, 1); room != 0 {
		t.Fatalf("room past the byte limit = %d, want 0", room)
	}
	over.done()
	second.done()
}

// TestMailboxCloseKeepsWhatWasAdmitted: once closed, the mailbox takes nothing more - not a core
// message, not a held one - but the worker still gets everything already queued, and wait returns
// only when all of it is done.
func TestMailboxCloseKeepsWhatWasAdmitted(t *testing.T) {
	stats := &mailboxStats{}
	mb := newMailbox(mailboxLimits{max: 10, maxBytes: 1000}, stats, discardLogger())
	for range 3 {
		mb.offer(castMsg(1), false)
	}
	if mb.isClosed() {
		t.Fatal("an open mailbox reports itself closed")
	}
	mb.close()
	if !mb.isClosed() {
		t.Fatal("a closed mailbox does not report itself closed")
	}
	if got := mb.offer(castMsg(1), false); got != closing {
		t.Fatalf("a closed mailbox admitted a message (%v)", got)
	}
	if _, ok := mb.hold(nil); ok {
		t.Fatal("a closed mailbox held a message")
	}
	if m := mb.snapshot(); m.DroppedTotal != 0 || m.OverloadedTotal != 0 {
		t.Fatalf("a message arriving during a drain is not an overload: %+v", m)
	}

	var handled atomic.Int32
	mb.run(func(l *letter) {
		handled.Add(1)
		l.done()
	})
	waited := make(chan struct{})
	go func() {
		mb.wait()
		close(waited)
	}()
	select {
	case <-waited:
	case <-time.After(clientTimeout):
		t.Fatal("wait did not return after the queued messages were done")
	}
	if got := handled.Load(); got != 3 {
		t.Fatalf("the worker handled %d of the 3 admitted messages", got)
	}
}

// TestMailboxSetsTheLibraryPendingLimits: the client library's own buffer stays bounded behind the
// mailbox, with room for one message of the bus's largest size on top of the mailbox's byte limit.
func TestMailboxSetsTheLibraryPendingLimits(t *testing.T) {
	eth := dispatchEther(t)
	mb := newMailbox(mailboxLimits{max: 7, maxBytes: 1000}, &mailboxStats{}, discardLogger())
	if err := mb.subscribe(eth.Conn(), wire.Data("ae", "box")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mb.close)
	msgLimit, byteLimit, err := mb.subs[0].PendingLimits()
	if err != nil {
		t.Fatal(err)
	}
	if want := 1000 + int(eth.Conn().MaxPayload()); msgLimit != nats.DefaultSubPendingMsgsLimit || byteLimit != want {
		t.Fatalf("library pending limits = %d messages, %d bytes; want %d and %d", msgLimit, byteLimit, nats.DefaultSubPendingMsgsLimit, want)
	}
}

func TestLibraryPendingMsgsKeepsABurstReserve(t *testing.T) {
	if got := libraryPendingMsgs(1); got != nats.DefaultSubPendingMsgsLimit {
		t.Errorf("libraryPendingMsgs(1) = %d, want the library default %d", got, nats.DefaultSubPendingMsgsLimit)
	}
	if big := nats.DefaultSubPendingMsgsLimit * 2; libraryPendingMsgs(big) != big {
		t.Errorf("libraryPendingMsgs(%d) = %d, want the mailbox limit itself", big, libraryPendingMsgs(big))
	}
}

// TestBurstBehindAFullMailboxIsDecidedByTheMailbox: a burst of casts and a call sent back to back
// into a full mailbox reaches the mailbox whole. The client library queues a whole socket read
// before the callback sees any of it, so with a pending limit of max it would drop the tail of the
// burst itself: the call would then time out instead of being answered overloaded.
func TestBurstBehindAFullMailboxIsDecidedByTheMailbox(t *testing.T) {
	const burst = 300
	t.Setenv(wire.EnvMailboxMax, "1")
	eth := dispatchEther(t)
	nc := eth.Conn()
	awaitBeat := heartbeats(t, nc, "box")
	release, entered := make(chan struct{}), make(chan struct{}, 1)
	var ticks atomic.Int32
	runThrall(t, eth, "ae", "box", func() error { return Start(boxDef(release, entered, &ticks)) })
	client := NewClient(nc, "ae")

	holdMailbox(t, client, "box", entered)
	for i := range burst {
		if err := client.Cast("box", "tick", i); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := client.Call("box", "size", "behind the burst", 2*time.Second); !IsOverloaded(err) {
		t.Fatalf("a call at the end of a burst into a full mailbox = %v, want overloaded", err)
	}
	beat := awaitBeat("the burst counted", func(m wire.HeartbeatMetrics) bool {
		return m.DroppedTotal == burst && m.OverloadedTotal == 1
	})
	if beat.NatsDroppedTotal != 0 {
		t.Errorf("the client library dropped %d messages itself; the mailbox must decide on all of them", beat.NatsDroppedTotal)
	}
	close(release)
}

func TestLibraryPendingBytesSaturates(t *testing.T) {
	if got := libraryPendingBytes(1000, 1<<20); got != 1000+1<<20 {
		t.Errorf("libraryPendingBytes(1000, 1 MiB) = %d", got)
	}
	if got := libraryPendingBytes(math.MaxInt64, 1<<20); got != math.MaxInt {
		t.Errorf("a limit past what an int holds must saturate, got %d", got)
	}
}

// boxDef is a thrall whose mailbox a test can fill on purpose: the call "hold" blocks until
// released, so whatever is sent meanwhile waits behind it; "size" answers how large its payload
// was; the cast "tick" counts.
func boxDef(release <-chan struct{}, entered chan<- struct{}, ticks *atomic.Int32) Def[struct{}] {
	return Def[struct{}]{
		Init: func(*Ctx) (struct{}, error) { return struct{}{}, nil },
		HandleCall: map[string]CallFn[struct{}]{
			"hold": func(_ json.RawMessage, s struct{}, _ *Ctx) (any, struct{}, error) {
				entered <- struct{}{}
				<-release
				return "released", s, nil
			},
			"size": func(p json.RawMessage, s struct{}, _ *Ctx) (any, struct{}, error) {
				return len(p), s, nil
			},
		},
		HandleCast: map[string]CastFn[struct{}]{
			"tick": func(_ json.RawMessage, s struct{}, _ *Ctx) (struct{}, error) {
				ticks.Add(1)
				return s, nil
			},
		},
	}
}

// TestFullMailboxRefusesACallAtOnce: a call to a thrall whose mailbox is full is answered at once
// with a retryable, typed "overloaded" - not left to time out - and never runs. A caller built
// before the error type existed reads it as the plain error it has always got.
func TestFullMailboxRefusesACallAtOnce(t *testing.T) {
	t.Setenv(wire.EnvMailboxMax, "1")
	eth := dispatchEther(t)
	nc := eth.Conn()
	awaitBeat := heartbeats(t, nc, "box")
	release, entered := make(chan struct{}), make(chan struct{}, 1)
	var ticks atomic.Int32
	runThrall(t, eth, "ae", "box", func() error { return Start(boxDef(release, entered, &ticks)) })
	client := NewClient(nc, "ae")

	holdMailbox(t, client, "box", entered)

	asked := time.Now()
	_, err := client.Call("box", "size", "never runs", 5*time.Second)
	if !IsOverloaded(err) {
		t.Fatalf("a call to a full mailbox = %v, want overloaded", err)
	}
	if waited := time.Since(asked); waited > time.Second {
		t.Errorf("the caller waited %v: a full mailbox must answer at once", waited)
	}
	var ce *CallError
	if !errors.As(err, &ce) || !ce.Retryable || ce.Type != ErrOverloaded {
		t.Fatalf("overloaded error = %+v", ce)
	}
	if !strings.Contains(ce.Message, "at most 1 messages") {
		t.Errorf("the reply must name the limit, got %q", ce.Message)
	}

	_, errText := oldCall(t, nc, "ae", "box", "size", "old")
	if !strings.HasPrefix(errText, "overloaded: mailbox full") {
		t.Errorf("an old caller's view of an overload = %q", errText)
	}

	beat := awaitBeat("the refused calls", func(m wire.HeartbeatMetrics) bool { return m.OverloadedTotal == 2 })
	if beat.MailboxMax != 1 || beat.MailboxDepth != 1 || beat.DroppedTotal != 0 {
		t.Fatalf("heartbeat while full = %+v", beat)
	}

	close(release)
	if got, err := CallInto[int](client, "box", "size", "runs", clientTimeout); err != nil || got != len(`"runs"`) {
		t.Fatalf("a call once the mailbox has room = %d, %v", got, err)
	}
}

// TestCastFloodIsHandledOrCounted: casts sent into a full mailbox are dropped, and none is lost
// without trace - every cast sent was either handled or counted, by the mailbox or by the client
// library behind it.
func TestCastFloodIsHandledOrCounted(t *testing.T) {
	const limit, sent = 5, 300
	t.Setenv(wire.EnvMailboxMax, strconv.Itoa(limit))
	eth := dispatchEther(t)
	nc := eth.Conn()
	awaitBeat := heartbeats(t, nc, "box")
	release, entered := make(chan struct{}), make(chan struct{}, 1)
	var ticks atomic.Int32
	runThrall(t, eth, "ae", "box", func() error { return Start(boxDef(release, entered, &ticks)) })
	client := NewClient(nc, "ae")

	holdMailbox(t, client, "box", entered)
	for i := range sent {
		if err := client.Cast("box", "tick", i); err != nil {
			t.Fatal(err)
		}
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	// Wait until every cast is accounted while the mailbox is still held: those it admitted are
	// waiting in it, the rest were turned away.
	held := awaitBeat("every cast held or dropped", func(m wire.HeartbeatMetrics) bool {
		return m.MailboxDepth+int(m.DroppedTotal+m.NatsDroppedTotal) == 1+sent
	})
	if held.MailboxDepth != limit || held.DroppedTotal == 0 {
		t.Fatalf("heartbeat while full = %+v, want depth %d and casts dropped", held, limit)
	}

	close(release)
	idle := awaitBeat("the admitted casts handled", func(m wire.HeartbeatMetrics) bool { return m.MailboxDepth == 0 })
	handled := int(ticks.Load())
	if handled != limit-1 {
		t.Fatalf("handled %d casts, want the %d that fit behind the held call", handled, limit-1)
	}
	if accounted := handled + int(idle.DroppedTotal+idle.NatsDroppedTotal); accounted != sent {
		t.Fatalf("handled %d + dropped %d + dropped by the library %d = %d, want %d sent",
			handled, idle.DroppedTotal, idle.NatsDroppedTotal, accounted, sent)
	}
}

// TestMailboxByteLimit: a message that would take the mailbox past its byte limit is refused, but
// the same message is admitted into an empty mailbox, so a large one never gets stuck.
func TestMailboxByteLimit(t *testing.T) {
	t.Setenv(wire.EnvMailboxMaxBytes, "4096")
	eth := dispatchEther(t)
	nc := eth.Conn()
	awaitBeat := heartbeats(t, nc, "box")
	release, entered := make(chan struct{}), make(chan struct{}, 1)
	var ticks atomic.Int32
	runThrall(t, eth, "ae", "box", func() error { return Start(boxDef(release, entered, &ticks)) })
	client := NewClient(nc, "ae")
	large := strings.Repeat("x", 64<<10) // 16 times the byte limit

	holdMailbox(t, client, "box", entered)
	if _, err := client.Call("box", "size", large, clientTimeout); !IsOverloaded(err) {
		t.Fatalf("a call past the byte limit = %v, want overloaded", err)
	}
	if err := client.Cast("box", "tick", large); err != nil {
		t.Fatal(err)
	}
	beat := awaitBeat("the large cast dropped", func(m wire.HeartbeatMetrics) bool { return m.DroppedTotal == 1 })
	if beat.OverloadedTotal != 1 || beat.NatsDroppedTotal != 0 {
		t.Fatalf("heartbeat = %+v: the mailbox, not the library, must turn large messages away", beat)
	}

	close(release)
	awaitBeat("an empty mailbox", func(m wire.HeartbeatMetrics) bool { return m.MailboxDepth == 0 })
	got, err := CallInto[int](client, "box", "size", large, clientTimeout)
	if err != nil || got != len(large)+2 {
		t.Fatalf("a large call into an empty mailbox = %d, %v; want it handled", got, err)
	}
}

// TestMailboxDepthCountsEveryWaitingMessage: the heartbeat's depth is the message in its handler
// plus every message waiting behind it, and in_flight tells the one from the others.
func TestMailboxDepthCountsEveryWaitingMessage(t *testing.T) {
	const waiting = 7
	eth := dispatchEther(t)
	nc := eth.Conn()
	awaitBeat := heartbeats(t, nc, "box")
	release, entered := make(chan struct{}), make(chan struct{}, 1)
	var ticks atomic.Int32
	runThrall(t, eth, "ae", "box", func() error { return Start(boxDef(release, entered, &ticks)) })
	client := NewClient(nc, "ae")

	holdMailbox(t, client, "box", entered)
	for i := range waiting {
		if err := client.Cast("box", "tick", i); err != nil {
			t.Fatal(err)
		}
	}
	beat := awaitBeat("the held call and the waiting casts", func(m wire.HeartbeatMetrics) bool { return m.MailboxDepth == waiting+1 })
	if beat.InFlight != 1 || beat.MailboxMax != wire.DefaultMailboxMax {
		t.Fatalf("heartbeat = %+v, want one in flight and the default limit", beat)
	}
	close(release)
	awaitBeat("an empty mailbox", func(m wire.HeartbeatMetrics) bool { return m.MailboxDepth == 0 && m.InFlight == 0 })
	if got := ticks.Load(); got != waiting {
		t.Fatalf("handled %d casts, want %d", got, waiting)
	}
}

// TestWebPoolRespectsTheMailboxLimit: a concurrent web thrall's running and waiting requests count
// toward the mailbox, so once it is full a further request is refused at once instead of joining
// an unbounded queue of goroutines.
func TestWebPoolRespectsTheMailboxLimit(t *testing.T) {
	t.Setenv(wire.EnvMailboxMax, "3")
	eth := dispatchEther(t)
	awaitBeat := heartbeats(t, eth.Conn(), "web")
	s := &site{gate: newGate()}
	runThrall(t, eth, "ae", "web", func() error { return StartWeb(serveDef(s, 2)) })
	client := NewClient(eth.Conn(), "ae")

	a, b := get(client, "web", "/slow/a", clientTimeout), get(client, "web", "/slow/b", clientTimeout)
	s.gate.awaitEntered(t, "a")
	s.gate.awaitEntered(t, "b")
	c := get(client, "web", "/fast", clientTimeout)
	awaitBeat("two running and one waiting for a slot", func(m wire.HeartbeatMetrics) bool { return m.MailboxDepth == 3 && m.InFlight == 2 })

	refused := awaitOutcome(t, "a request to a full mailbox", get(client, "web", "/fast", clientTimeout))
	if !IsOverloaded(refused.err) {
		t.Fatalf("a request to a full web thrall = %+v, want overloaded", refused)
	}

	s.gate.letGo("a")
	s.gate.letGo("b")
	for i, done := range []<-chan outcome{a, b, c} {
		mustOK(t, "request "+strconv.Itoa(i), awaitOutcome(t, "request", done))
	}
	awaitBeat("the refusal counted, the mailbox empty", func(m wire.HeartbeatMetrics) bool {
		return m.OverloadedTotal == 1 && m.MailboxDepth == 0
	})
}

// TestFSMRespectsTheMailboxLimit: a state machine's mailbox is bounded the same way.
func TestFSMRespectsTheMailboxLimit(t *testing.T) {
	t.Setenv(wire.EnvMailboxMax, "1")
	eth := dispatchEther(t)
	nc := eth.Conn()
	awaitBeat := heartbeats(t, nc, "door")
	release, entered := make(chan struct{}), make(chan struct{}, 1)
	door := FSM[int]{
		Initial: "idle",
		Init:    func(*Ctx) (int, error) { return 0, nil },
		States: map[string]State[int]{
			"idle": {On: map[string]Reaction[int]{
				"hold": {Fn: func(_ Event, d int, _ *Ctx) (Outcome[int], error) {
					entered <- struct{}{}
					<-release
					return Outcome[int]{Data: d, Reply: "released"}, nil
				}},
				"knock": {Fn: func(_ Event, d int, _ *Ctx) (Outcome[int], error) {
					return Outcome[int]{Data: d + 1, Reply: d + 1}, nil
				}},
			}},
		},
	}
	runThrall(t, eth, "ae", "door", func() error { return StartFSM(door) })
	client := NewClient(nc, "ae")

	holdMailbox(t, client, "door", entered)
	if _, err := client.Call("door", "knock", nil, clientTimeout); !IsOverloaded(err) {
		t.Fatalf("a call to a full state machine = %v, want overloaded", err)
	}
	if err := client.Cast("door", "knock", nil); err != nil {
		t.Fatal(err)
	}
	awaitBeat("one call refused and one cast dropped", func(m wire.HeartbeatMetrics) bool {
		return m.OverloadedTotal == 1 && m.DroppedTotal == 1 && m.MailboxMax == 1
	})

	close(release)
	if got, err := CallInto[int](client, "door", "knock", nil, clientTimeout); err != nil || got != 1 {
		t.Fatalf("the first knock that got in = %d, %v; the refused ones must not have run", got, err)
	}
}

// TestEventManagerRespectsTheMailboxLimit: an event manager's mailbox is bounded the same way; a
// flood of events beyond it is dropped and counted, and a call is refused before it could be told
// that events are async.
func TestEventManagerRespectsTheMailboxLimit(t *testing.T) {
	const limit, flood = 2, 10
	t.Setenv(wire.EnvMailboxMax, strconv.Itoa(limit))
	eth := dispatchEther(t)
	nc := eth.Conn()
	awaitBeat := heartbeats(t, nc, "bus")
	release, entered := make(chan struct{}), make(chan struct{}, 1)
	var seen atomic.Int32
	manager := EventManager{Handlers: []Handler{{
		Name: "counter",
		HandleEvent: func(ev Event, s any, _ *Ctx) (any, error) {
			if seen.Add(1) == 1 {
				entered <- struct{}{}
				<-release
			}
			return s, nil
		},
	}}}
	runThrall(t, eth, "ae", "bus", func() error { return StartEvent(manager) })
	client := NewClient(nc, "ae")

	if err := client.Cast("bus", "first", nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(clientTimeout):
		t.Fatal("the first event never reached its handler")
	}
	for range flood {
		if err := client.Cast("bus", "more", nil); err != nil {
			t.Fatal(err)
		}
	}
	held := awaitBeat("the flood accounted", func(m wire.HeartbeatMetrics) bool {
		return m.MailboxDepth+int(m.DroppedTotal+m.NatsDroppedTotal) == 1+flood
	})
	if held.MailboxDepth != limit || held.DroppedTotal == 0 {
		t.Fatalf("heartbeat while full = %+v, want depth %d and events dropped", held, limit)
	}
	if _, err := client.Call("bus", "more", nil, clientTimeout); !IsOverloaded(err) {
		t.Fatalf("a call to a full event manager = %v, want overloaded", err)
	}

	close(release)
	awaitBeat("the admitted events handled", func(m wire.HeartbeatMetrics) bool {
		return m.MailboxDepth == 0 && m.ProcessedTotal == limit
	})
	if got := seen.Load(); got != limit {
		t.Fatalf("the handler saw %d events, want the %d the mailbox admitted", got, limit)
	}
	// A call that gets in is answered when its turn comes, and is not an event handled.
	var ce *CallError
	if _, err := client.Call("bus", "more", nil, clientTimeout); !errors.As(err, &ce) || ce.Type != "events_async" {
		t.Fatalf("a call to an event manager with room = %v, want events_async", err)
	}
	// The call has been answered, so the next beat with an empty mailbox would already count it.
	if beat := awaitBeat("an empty mailbox", func(m wire.HeartbeatMetrics) bool { return m.MailboxDepth == 0 }); beat.ProcessedTotal != limit {
		t.Fatalf("processed_total = %d, want only the %d events (calls are not events)", beat.ProcessedTotal, limit)
	}
}

// startStoppable runs a thrall the test drains itself, and returns the channel Start's result
// arrives on once it is ready.
func startStoppable(t *testing.T, eth *ether.Ether, name string, start func() error) <-chan error {
	t.Helper()
	t.Setenv("AETHER_NATS_URL", eth.URL())
	t.Setenv("AETHER_APP", "ae")
	t.Setenv("AETHER_NAME", name)
	t.Setenv(obs.EnvHeartbeatIntervalMs, "100")
	stopped := make(chan error, 1)
	go func() { stopped <- start() }()

	probe := NewClient(eth.Conn(), "ae")
	deadline := time.Now().Add(clientTimeout)
	for {
		_, err := probe.Call(name, "_ready_probe", nil, 200*time.Millisecond)
		var ce *CallError
		if errors.As(err, &ce) {
			return stopped
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not become ready: %v", name, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestDrainFinishesEveryAdmittedMessage: a drain stops admitting at once, but everything the
// mailbox already admitted - the call in its handler and every message queued behind it - is
// handled before the thrall stops.
func TestDrainFinishesEveryAdmittedMessage(t *testing.T) {
	const queued = 5
	// Room for exactly the held call and the queued casts, so the overloaded answer to one more
	// call proves that all of them were admitted before the drain.
	t.Setenv(wire.EnvMailboxMax, strconv.Itoa(queued+1))
	eth := dispatchEther(t)
	nc := eth.Conn()
	release, entered := make(chan struct{}), make(chan struct{}, 1)
	var ticks atomic.Int32
	stopped := startStoppable(t, eth, "box", func() error { return Start(boxDef(release, entered, &ticks)) })
	client := NewClient(nc, "ae")

	held := make(chan error, 1)
	go func() {
		_, err := client.Call("box", "hold", nil, 10*time.Second)
		held <- err
	}()
	select {
	case <-entered:
	case <-time.After(clientTimeout):
		t.Fatal("the hold call never reached its handler")
	}
	for i := range queued {
		if err := client.Cast("box", "tick", i); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := client.Call("box", "size", nil, clientTimeout); !IsOverloaded(err) {
		t.Fatalf("one call more than the mailbox holds = %v, want overloaded", err)
	}

	drain, _ := json.Marshal(wire.Envelope{V: 1, Kind: wire.KindCtl, Op: "drain"})
	if err := nc.Publish(wire.Ctl("box"), drain); err != nil {
		t.Fatal(err)
	}
	// The drain has closed the subscriptions once a call finds nobody listening.
	deadline := time.Now().Add(clientTimeout)
	for {
		_, err := client.Call("box", "size", nil, 200*time.Millisecond)
		if errors.Is(err, nats.ErrNoResponders) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("a call during the drain = %v, want %v", err, nats.ErrNoResponders)
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case err := <-stopped:
		t.Fatalf("the thrall stopped with its mailbox still full (err %v)", err)
	default:
	}

	close(release)
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("drain ended with: %v", err)
		}
	case <-time.After(clientTimeout):
		t.Fatal("the thrall did not stop after its mailbox was worked off")
	}
	if err := <-held; err != nil {
		t.Errorf("the call in hand when the drain began = %v, want it answered", err)
	}
	if got := ticks.Load(); got != queued {
		t.Fatalf("handled %d of the %d casts admitted before the drain", got, queued)
	}
}
