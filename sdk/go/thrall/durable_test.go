package thrall

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/wire"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// durableCastEnv provisions the durable cast stream the lord would create (stream over the
// cast subject) on an embedded NATS with JetStream, and returns the connection plus a
// JetStream context for publishing numbered casts.
func durableCastEnv(t *testing.T, app, name string) (*nats.Conn, nats.JetStreamContext) {
	t.Helper()
	eth, err := ether.Start(context.Background(), ether.Config{Mode: "embedded"})
	if err != nil {
		t.Fatalf("ether.Start: %v", err)
	}
	t.Cleanup(eth.Stop)
	nc := eth.Conn()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatalf("JetStream: %v", err)
	}
	if _, err := js.AddStream(&nats.StreamConfig{
		Name:      wire.Stream(app, name),
		Subjects:  []string{wire.Cast(app, name)},
		Retention: nats.LimitsPolicy,
		Storage:   nats.MemoryStorage,
	}); err != nil {
		t.Fatalf("AddStream: %v", err)
	}
	return nc, js
}

// TestDurableCastPreservesFIFO enqueues more casts than a single batch holds and proves the
// batched consumer drains all of them, in arrival order, across batch boundaries.
func TestDurableCastPreservesFIFO(t *testing.T) {
	const (
		app   = "dur"
		name  = "q"
		total = 500 // > durableBatchSize, so FIFO is exercised across multiple batches
	)
	nc, js := durableCastEnv(t, app, name)

	for i := 0; i < total; i++ {
		payload := []byte(fmt.Sprintf(`{"v":1,"kind":"cast","op":"inc","payload":{"n":%d}}`, i))
		if _, err := js.Publish(wire.Cast(app, name), payload); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}

	var (
		mu   sync.Mutex
		got  []int
		done = make(chan struct{})
	)
	processCast := func(l *letter, _ func()) {
		var e struct {
			Payload struct {
				N int `json:"n"`
			} `json:"payload"`
		}
		if err := json.Unmarshal(l.data, &e); err != nil {
			t.Errorf("unmarshal cast: %v", err)
			return
		}
		mu.Lock()
		got = append(got, e.Payload.N)
		reached := len(got) == total
		mu.Unlock()
		if reached {
			close(done)
		}
	}

	stop := make(chan struct{})
	go consumeDurableCast(oneLink(nc), app, name, discardLogger(), stop, testMailbox(), processCast)

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		mu.Lock()
		n := len(got)
		mu.Unlock()
		t.Fatalf("timed out: drained %d/%d casts", n, total)
	}
	close(stop)

	mu.Lock()
	defer mu.Unlock()
	if len(got) != total {
		t.Fatalf("drained %d casts, want %d (no-loss violated)", len(got), total)
	}
	for i, n := range got {
		if n != i {
			t.Fatalf("cast at position %d = %d, want %d (FIFO violated)", i, n, i)
		}
	}
}

// TestDurableCastAttachesToPreexistingConsumer proves upgrade safety: a durable consumer left
// by an earlier SDK version (created without the ack tuning) has a different stored ack config,
// which nats.go refuses to reconcile. The consumer must still attach and drain rather than erroring
// out and going silent.
func TestDurableCastAttachesToPreexistingConsumer(t *testing.T) {
	const (
		app   = "dur"
		name  = "legacy"
		total = 50
	)
	nc, js := durableCastEnv(t, app, name)

	// Create the consumer the pre-AE-065 way: no AckWait/MaxAckPending, so it takes the server
	// defaults that differ from the tuned values consumeDurableCast now requests.
	if _, err := js.AddConsumer(wire.Stream(app, name), &nats.ConsumerConfig{
		Durable:       name,
		AckPolicy:     nats.AckExplicitPolicy,
		FilterSubject: wire.Cast(app, name),
		DeliverPolicy: nats.DeliverAllPolicy,
	}); err != nil {
		t.Fatalf("AddConsumer (legacy): %v", err)
	}
	for i := 0; i < total; i++ {
		if _, err := js.Publish(wire.Cast(app, name), []byte(fmt.Sprintf(`{"payload":{"n":%d}}`, i))); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}

	var (
		mu   sync.Mutex
		got  int
		done = make(chan struct{})
	)
	processCast := func(*letter, func()) {
		mu.Lock()
		got++
		reached := got == total
		mu.Unlock()
		if reached {
			close(done)
		}
	}

	stop := make(chan struct{})
	go consumeDurableCast(oneLink(nc), app, name, discardLogger(), stop, testMailbox(), processCast)

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		mu.Lock()
		n := got
		mu.Unlock()
		t.Fatalf("attach-and-drain stalled at %d/%d - consumeDurableCast likely errored on the pre-existing consumer", n, total)
	}
	close(stop)
}

// A message with a Status header and no data looks like a word of the server's. More of them than the
// server hands out unacknowledged would hold up every cast stored after them.
func TestDurableCastBehindMessagesWithAStatus(t *testing.T) {
	const app, name, count = "dur", "status", durableMaxAckPending + 8
	nc, js := durableCastEnv(t, app, name)
	for i := range count {
		storeStatusMessage(t, js, wire.Cast(app, name), statusHeaders[i%len(statusHeaders)])
	}
	publishNumberedCasts(t, js, app, name, 1)

	last := startDurable(t, nc, app, name)
	awaitCastBehind(t, last, count, 5*time.Second)
	awaitConsumer(t, js, app, name, "everything acknowledged", func(ci *nats.ConsumerInfo) bool {
		return ci.NumAckPending == 0 && ci.NumPending == 0
	})
}

// A mailbox that such messages blocked under an earlier SDK version frees itself: they are delivered
// again once their ack wait is over.
func TestDurableCastFreesABlockedMailbox(t *testing.T) {
	const app, name, count = "dur", "blocked", 32
	nc, js := durableCastEnv(t, app, name)
	stream := wire.Stream(app, name)
	if _, err := js.AddConsumer(stream, &nats.ConsumerConfig{
		Durable: name, FilterSubject: wire.Cast(app, name), AckPolicy: nats.AckExplicitPolicy, AckWait: time.Second, MaxAckPending: count,
	}); err != nil {
		t.Fatalf("AddConsumer: %v", err)
	}
	for range count {
		storeStatusMessage(t, js, wire.Cast(app, name), "404")
	}
	publishNumberedCasts(t, js, app, name, 1)
	// As nats.go does it: take them all and acknowledge none.
	if msgs, _, err := fetchWithin(openPuller(t, nc, stream, name), 5*time.Second, count); err != nil || len(msgs) != count {
		t.Fatalf("fetched %d messages, %v, want %d", len(msgs), err, count)
	}
	awaitConsumer(t, js, app, name, "the mailbox to be blocked", func(ci *nats.ConsumerInfo) bool {
		return ci.NumAckPending == count && ci.NumPending == 1
	})

	last := startDurable(t, nc, app, name)
	awaitCastBehind(t, last, count, 15*time.Second)
	awaitConsumer(t, js, app, name, "everything acknowledged", func(ci *nats.ConsumerInfo) bool {
		return ci.NumAckPending == 0 && ci.NumPending == 0
	})
}

// A consumer that refuses every fetch, here one configured by hand for smaller batches, is asked again
// after a pause, and the log says why nothing comes.
func TestDurableCastPausesAfterARefusal(t *testing.T) {
	const app, name = "dur", "refused"
	nc, js := durableCastEnv(t, app, name)
	if _, err := js.AddConsumer(wire.Stream(app, name), &nats.ConsumerConfig{
		Durable: name, FilterSubject: wire.Cast(app, name), AckPolicy: nats.AckExplicitPolicy, MaxRequestBatch: 10,
	}); err != nil {
		t.Fatalf("AddConsumer: %v", err)
	}
	log, logs := newRecordingLogger()
	stop, finished := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(finished)
		consumeDurableCast(oneLink(nc), app, name, log, stop, testMailbox(), func(*letter, func()) {})
	}()
	time.Sleep(durableRetryPause + durableRetryPause/2)
	refused := 0
	for _, w := range logs.at(slog.LevelWarn) {
		if strings.Contains(w.msg, "fetching durable casts failed") && strings.Contains(w.attrs["err"], "409") {
			refused++
		}
	}
	if refused < 1 || refused > 3 {
		t.Errorf("%d refused fetches logged, want one for each pause", refused)
	}
	// A stop does not wait for the pause to end.
	start := time.Now()
	close(stop)
	<-finished
	if took := time.Since(start); took > durableRetryPause/4 {
		t.Errorf("stopped after %v", took)
	}
}

// An empty mailbox is no refusal: nothing is logged, and a cast does not wait for a pause to end.
func TestDurableCastIdleIsNotARefusal(t *testing.T) {
	const app, name = "dur", "idle"
	nc, js := durableCastEnv(t, app, name)
	log, logs := newRecordingLogger()
	stop, finished := make(chan struct{}), make(chan struct{})
	handled := make(chan struct{}, 1)
	go func() {
		defer close(finished)
		consumeDurableCast(oneLink(nc), app, name, log, stop, testMailbox(), func(*letter, func()) { handled <- struct{}{} })
	}()
	time.Sleep(durableFetchMaxWait + durableFetchMaxWait/5) // past the end of the first fetch
	publishNumberedCasts(t, js, app, name, 1)
	start := time.Now()
	select {
	case <-handled:
		if took := time.Since(start); took > durableRetryPause/4 {
			t.Errorf("the cast waited %v", took)
		}
	case <-time.After(5 * time.Second):
		t.Error("the cast did not arrive")
	}
	close(stop)
	<-finished
	if warned := logs.at(slog.LevelWarn); len(warned) != 0 {
		t.Errorf("logged %+v, want nothing", warned)
	}
}

// startDurable runs the durable consumer until the test ends and returns the data of what it handles.
func startDurable(t *testing.T, nc *nats.Conn, app, name string) <-chan string {
	t.Helper()
	handled := make(chan string, 1000)
	stop, finished := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(finished)
		consumeDurableCast(oneLink(nc), app, name, discardLogger(), stop, testMailbox(), func(l *letter, _ func()) { handled <- string(l.data) })
	}()
	t.Cleanup(func() {
		close(stop)
		<-finished
	})
	return handled
}

// awaitCastBehind waits for count empty messages to be handled and then for the cast after them.
func awaitCastBehind(t *testing.T, handled <-chan string, count int, wait time.Duration) {
	t.Helper()
	deadline := time.After(wait)
	for empty := 0; ; {
		select {
		case data := <-handled:
			if data == "" {
				empty++
				continue
			}
			if empty < count {
				t.Errorf("%d messages came before the cast, want %d", empty, count)
			}
			return
		case <-deadline:
			t.Fatalf("the cast did not arrive, %d of the %d messages before it did", empty, count)
		}
	}
}

// TestDurableCastStopsOnEmptyStream proves the consumer neither blocks nor processes anything
// on an empty stream, and returns promptly once stop is closed.
func TestDurableCastStopsOnEmptyStream(t *testing.T) {
	const app, name = "dur", "idle"
	nc, _ := durableCastEnv(t, app, name)

	stop := make(chan struct{})
	returned := make(chan struct{})
	go func() {
		consumeDurableCast(oneLink(nc), app, name, discardLogger(), stop, testMailbox(), func(*letter, func()) {
			t.Error("no cast should be processed on an empty stream")
		})
		close(returned)
	}()

	// Let the loop spin through at least one empty fetch before we ask it to stop.
	time.Sleep(50 * time.Millisecond)
	close(stop)

	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("consumeDurableCast did not return after stop")
	}
}

// TestDurableCastStopsInsideABatch: a drain must not make a durable thrall work through the batch
// it has already fetched. With a backlog that is up to 128 handlers, which outlasts the lord's
// grace period, so the process would be killed inside a handler and never terminate properly. The
// consumer stops after the cast it is handling; the rest of the batch stays unacknowledged and is
// redelivered to the next process, and only gives up the places it held in the mailbox.
func TestDurableCastStopsInsideABatch(t *testing.T) {
	const (
		app     = "dur"
		name    = "draining"
		backlog = 40 // well inside one batch
	)
	nc, js := durableCastEnv(t, app, name)
	for i := 0; i < backlog; i++ {
		if _, err := js.Publish(wire.Cast(app, name), []byte(fmt.Sprintf(`{"payload":{"n":%d}}`, i))); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}

	stop := make(chan struct{})
	mb := testMailbox()
	handled := 0       // touched only by the consumer goroutine until it has returned
	heldInHandler := 0 // likewise
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		consumeDurableCast(oneLink(nc), app, name, discardLogger(), stop, mb, func(*letter, func()) {
			handled++
			if handled == 1 {
				heldInHandler = mb.snapshot().MailboxDepth
				close(stop) // the drain arrives while the first cast of the batch is being handled
			}
		})
	}()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("consumeDurableCast did not return after stop")
	}
	if handled != 1 {
		t.Fatalf("the consumer handled %d casts after the drain began, want it to stop after the one in hand", handled)
	}
	if heldInHandler != backlog {
		t.Fatalf("the mailbox held %d messages while the first cast was handled, want the whole batch of %d", heldInHandler, backlog)
	}
	if depth := mb.snapshot().MailboxDepth; depth != 0 {
		t.Fatalf("the mailbox still holds %d messages after the drain, want the unhandled casts' places given up", depth)
	}

	// The cast in hand was acknowledged; the rest of the fetched batch was not, so it comes back.
	var pending int
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ci, err := js.ConsumerInfo(wire.Stream(app, name), name)
		if err != nil {
			t.Fatalf("ConsumerInfo: %v", err)
		}
		if pending = ci.NumAckPending + int(ci.NumPending); pending == backlog-1 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("casts still owed after the drain = %d, want %d (all but the one handled)", pending, backlog-1)
}

// TestDurableCastIdleStopIsImmediate: an idle durable consumer returns as soon as it is told to
// stop, instead of waiting out the fetch it is blocked in.
func TestDurableCastIdleStopIsImmediate(t *testing.T) {
	nc, _ := durableCastEnv(t, "dur", "idle")
	stop := make(chan struct{})
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		consumeDurableCast(oneLink(nc), "dur", "idle", discardLogger(), stop, testMailbox(), func(*letter, func()) {})
	}()
	time.Sleep(150 * time.Millisecond) // the consumer exists and is inside a fetch

	began := time.Now()
	close(stop)
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("consumeDurableCast did not return after stop")
	}
	if took := time.Since(began); took > 200*time.Millisecond {
		t.Errorf("an idle durable consumer took %v to stop, want it to stop at once", took)
	}
}

// publishNumberedCasts stores casts {"payload":{"n":i}} for i in [0, total) in the durable stream.
func publishNumberedCasts(t *testing.T, js nats.JetStreamContext, app, name string, total int) {
	t.Helper()
	for i := 0; i < total; i++ {
		if _, err := js.Publish(wire.Cast(app, name), []byte(fmt.Sprintf(`{"payload":{"n":%d}}`, i))); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
}

// castNumber reads n back from a cast published by publishNumberedCasts.
func castNumber(t *testing.T, l *letter) int {
	var e struct {
		Payload struct {
			N int `json:"n"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(l.data, &e); err != nil {
		t.Errorf("unmarshal cast: %v", err)
	}
	return e.Payload.N
}

func consumerInfo(t *testing.T, js nats.JetStreamContext, app, name string) *nats.ConsumerInfo {
	t.Helper()
	ci, err := js.ConsumerInfo(wire.Stream(app, name), name)
	if err != nil {
		t.Fatalf("ConsumerInfo: %v", err)
	}
	return ci
}

// awaitConsumer polls the durable consumer until its info satisfies cond, failing the test with
// what describes the awaited state when it does not within a few seconds.
func awaitConsumer(t *testing.T, js nats.JetStreamContext, app, name, what string, cond func(*nats.ConsumerInfo) bool) *nats.ConsumerInfo {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		ci := consumerInfo(t, js, app, name)
		if cond(ci) {
			return ci
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: consumer has %d ack pending, %d pending, %d delivered", what, ci.NumAckPending, ci.NumPending, ci.Delivered.Consumer)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// nextEntered waits for the next cast to enter its handler and returns its number.
func nextEntered(t *testing.T, entered <-chan int) int {
	t.Helper()
	select {
	case n := <-entered:
		return n
	case <-time.After(5 * time.Second):
		t.Fatal("no cast entered its handler")
		return -1
	}
}

// TestDurableCastReportsProgressOnSlowCasts: casts handled for longer than the consumer's AckWait -
// the one in its handler and the one waiting behind it - are not given up by the server. The
// consumer exists beforehand with an AckWait of one second, unlike the one the SDK would create,
// so the SDK must read the real AckWait back to report progress in time.
//
// A serialized consumer has no pull request open while it works through a batch, so the server
// would have nobody to redeliver an expired cast to and the ack would still land. What exposes an
// expired cast is a second puller on the same durable - another process of the thrall, a restart
// overlapping the old one: it must get nothing while the batch is in hand.
func TestDurableCastReportsProgressOnSlowCasts(t *testing.T) {
	const (
		app      = "dur"
		name     = "slow"
		total    = 2
		ackWait  = time.Second
		handling = 2500 * time.Millisecond // each cast, so the second waits as long again for its turn
	)
	nc, js := durableCastEnv(t, app, name)
	if _, err := js.AddConsumer(wire.Stream(app, name), &nats.ConsumerConfig{
		Durable:       name,
		AckPolicy:     nats.AckExplicitPolicy,
		AckWait:       ackWait,
		FilterSubject: wire.Cast(app, name),
		DeliverPolicy: nats.DeliverAllPolicy,
	}); err != nil {
		t.Fatalf("AddConsumer: %v", err)
	}
	publishNumberedCasts(t, js, app, name, total)

	var (
		mu      sync.Mutex
		handled = map[int]int{}
		entered = make(chan struct{}, total)
		done    = make(chan struct{})
	)
	processCast := func(l *letter, _ func()) {
		n := castNumber(t, l)
		entered <- struct{}{}
		time.Sleep(handling)
		mu.Lock()
		defer mu.Unlock()
		handled[n]++
		if len(handled) == total && handled[n] == 1 {
			close(done)
		}
	}

	stop := make(chan struct{})
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		consumeDurableCast(oneLink(nc), app, name, discardLogger(), stop, testMailbox(), processCast)
	}()
	defer func() {
		close(stop)
		<-returned
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no cast entered its handler")
	}
	awaitConsumer(t, js, app, name, "the consumer fetches the backlog in one batch", func(ci *nats.ConsumerInfo) bool {
		return ci.NumAckPending == total && ci.NumPending == 0
	})

	rival, err := js.PullSubscribe(wire.Cast(app, name), name, nats.Bind(wire.Stream(app, name), name))
	if err != nil {
		t.Fatalf("second puller: %v", err)
	}
	defer func() { _ = rival.Unsubscribe() }()
	// Listen for redeliveries for as long as the batch is in hand, less a margin for its last ack.
	stolen, err := rival.Fetch(total, nats.MaxWait(total*handling-500*time.Millisecond))
	if len(stolen) > 0 {
		t.Fatalf("the server redelivered %d casts still being handled (AckWait %v, handler %v)", len(stolen), ackWait, handling)
	}
	if err != nil && !errors.Is(err, nats.ErrTimeout) {
		t.Fatalf("second puller: %v", err)
	}

	select {
	case <-done:
	case <-time.After(total*handling + 5*time.Second):
		t.Fatal("the slow casts were not all handled")
	}
	ci := awaitConsumer(t, js, app, name, "every cast acknowledged", func(ci *nats.ConsumerInfo) bool {
		return ci.NumAckPending == 0 && ci.NumPending == 0
	})
	if ci.NumRedelivered != 0 || ci.Delivered.Consumer != total {
		t.Fatalf("redelivered %d, delivered %d; want each of the %d casts delivered once", ci.NumRedelivered, ci.Delivered.Consumer, total)
	}
	mu.Lock()
	defer mu.Unlock()
	for n := 0; n < total; n++ {
		if handled[n] != 1 {
			t.Fatalf("cast %d handled %d times, want once", n, handled[n])
		}
	}
}

// TestDurableCastFetchesOnlyIntoFreePlaces: the consumer fetches no more casts than the mailbox
// has room for, holds a fetched batch in the mailbox as a whole, and with the mailbox full fetches
// nothing at all - the casts wait in the stream, not in the thrall - until a place frees up. Once
// there is room again everything is handled, in order, and nothing is lost.
func TestDurableCastFetchesOnlyIntoFreePlaces(t *testing.T) {
	const (
		app   = "dur"
		name  = "full"
		limit = 4
		total = 12
	)
	nc, js := durableCastEnv(t, app, name)
	publishNumberedCasts(t, js, app, name, total)

	mb := newMailbox(mailboxLimits{max: limit, maxBytes: wire.DefaultMailboxMaxBytes}, &mailboxStats{}, discardLogger())
	// Core work in hand fills the mailbox before the consumer starts.
	var busy []*letter
	for range limit {
		l, ok := mb.hold(nil)
		if !ok {
			t.Fatal("hold refused on an open mailbox")
		}
		busy = append(busy, l)
	}

	var (
		mu       sync.Mutex
		got      []int
		maxDepth int
		entered  = make(chan int, total)
		proceed  = make(chan struct{}, total)
		done     = make(chan struct{})
	)
	processCast := func(l *letter, _ func()) {
		n := castNumber(t, l)
		depth := mb.snapshot().MailboxDepth
		entered <- n
		<-proceed
		mu.Lock()
		defer mu.Unlock()
		got = append(got, n)
		maxDepth = max(maxDepth, depth)
		if len(got) == total {
			close(done)
		}
	}
	stop := make(chan struct{})
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		consumeDurableCast(oneLink(nc), app, name, discardLogger(), stop, mb, processCast)
	}()
	defer func() {
		close(stop)
		close(proceed) // a handler still waiting must not hold up the stop
		<-returned
	}()

	// A full mailbox: the consumer waits for room and fetches nothing.
	time.Sleep(durableFetchMaxWait)
	if ci := consumerInfo(t, js, app, name); ci.Delivered.Consumer != 0 {
		t.Fatalf("the consumer fetched %d casts into a full mailbox", ci.Delivered.Consumer)
	}
	select {
	case n := <-entered:
		t.Fatalf("cast %d was handled while the mailbox was full", n)
	default:
	}

	// One place frees up: exactly one cast is fetched.
	busy[0].done()
	if n := nextEntered(t, entered); n != 0 {
		t.Fatalf("first cast handled = %d, want 0", n)
	}
	awaitConsumer(t, js, app, name, "one cast fetched into the one free place", func(ci *nats.ConsumerInfo) bool {
		return ci.NumAckPending == 1 && ci.Delivered.Consumer == 1
	})

	// The rest of the mailbox frees up: the next batch fills it, and is held as a whole while its
	// first cast is handled.
	for _, l := range busy[1:] {
		l.done()
	}
	proceed <- struct{}{}
	if n := nextEntered(t, entered); n != 1 {
		t.Fatalf("second cast handled = %d, want 1", n)
	}
	awaitConsumer(t, js, app, name, "a batch as large as the mailbox", func(ci *nats.ConsumerInfo) bool {
		return ci.NumAckPending == limit && ci.Delivered.Consumer == 1+limit
	})
	if depth := mb.snapshot().MailboxDepth; depth != limit {
		t.Fatalf("depth = %d while a batch of %d is in hand, want the whole batch held", depth, limit)
	}

	for range total - 1 {
		proceed <- struct{}{}
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the casts were not all handled once the mailbox had room")
	}
	ci := awaitConsumer(t, js, app, name, "every cast acknowledged", func(ci *nats.ConsumerInfo) bool {
		return ci.NumAckPending == 0 && ci.NumPending == 0
	})
	if ci.Delivered.Consumer != total {
		t.Fatalf("delivered %d, want each of the %d casts once", ci.Delivered.Consumer, total)
	}
	mu.Lock()
	defer mu.Unlock()
	if maxDepth > limit {
		t.Fatalf("depth reached %d, over the limit of %d", maxDepth, limit)
	}
	for i, n := range got {
		if n != i {
			t.Fatalf("cast at position %d = %d, want %d (lost or out of order)", i, n, i)
		}
	}
}

// publishSizedCasts stores count casts of exactly size bytes each in the durable stream.
func publishSizedCasts(t *testing.T, js nats.JetStreamContext, app, name string, count, size int) {
	t.Helper()
	for i := range count {
		if _, err := js.Publish(wire.Cast(app, name), make([]byte, size)); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
}

// heldBytes reads the bytes the mailbox holds.
func heldBytes(mb *mailbox) int64 {
	mb.mu.Lock()
	defer mb.mu.Unlock()
	return mb.bytes
}

// TestDurableCastBatchSizedByBytes: a backlog of large casts must not hold the mailbox past its
// byte limit, or every core call is refused for as long as the backlog lasts. From the second batch
// on, once the consumer knows how large its casts run, a batch takes only what fits into the bytes
// left, and a call arriving while it is worked off is admitted.
func TestDurableCastBatchSizedByBytes(t *testing.T) {
	const (
		app      = "dur"
		name     = "large"
		castSize = 10 << 10
		maxBytes = 1 << 20
		backlog  = 600 // several batches
	)
	nc, js := durableCastEnv(t, app, name)
	publishSizedCasts(t, js, app, name, backlog, castSize)

	mb := newMailbox(mailboxLimits{max: 10000, maxBytes: maxBytes}, &mailboxStats{}, discardLogger())
	var (
		handled    int   // touched only by the consumer goroutine until done is closed
		firstBatch int   // the casts held while the first one was handled: the first batch
		mostHeld   int64 // the most bytes held after the first batch
		refused    int   // calls refused after the first batch
		done       = make(chan struct{})
	)
	processCast := func(*letter, func()) {
		handled++
		if handled == 1 {
			firstBatch = mb.snapshot().MailboxDepth
		} else if handled > firstBatch {
			mostHeld = max(mostHeld, heldBytes(mb))
			if mb.offer(callMsg(64), true) == admitted {
				if l, ok := mb.next(); ok {
					l.done()
				}
			} else {
				refused++
			}
		}
		if handled == backlog {
			close(done)
		}
	}
	stop := make(chan struct{})
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		consumeDurableCast(oneLink(nc), app, name, discardLogger(), stop, mb, processCast)
	}()
	defer func() {
		close(stop)
		<-returned
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the backlog was not drained")
	}
	if firstBatch >= backlog {
		t.Fatalf("the first batch took the whole backlog of %d; the test needs several batches", backlog)
	}
	if mostHeld > maxBytes+castSize {
		t.Errorf("after the first batch the mailbox held %d bytes, want at most the limit %d and one cast", mostHeld, maxBytes)
	}
	if refused > 0 {
		t.Errorf("%d calls were refused while the backlog was worked off, want every one admitted", refused)
	}
}

// TestDurableCastLargerThanTheByteLimit: a cast larger than the whole byte limit is still taken
// and handled, also once the consumer knows its casts run that large: an empty mailbox has room
// for one, as it admits any core message.
func TestDurableCastLargerThanTheByteLimit(t *testing.T) {
	const (
		app      = "dur"
		name     = "huge"
		castSize = 5000
	)
	nc, js := durableCastEnv(t, app, name)
	mb := newMailbox(mailboxLimits{max: 10, maxBytes: 1000}, &mailboxStats{}, discardLogger())
	handled := make(chan int, 2)
	stop := make(chan struct{})
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		consumeDurableCast(oneLink(nc), app, name, discardLogger(), stop, mb, func(l *letter, _ func()) {
			handled <- len(l.data)
		})
	}()
	defer func() {
		close(stop)
		<-returned
	}()

	for i := range 2 { // the second after the consumer has seen the first: its size is known
		publishSizedCasts(t, js, app, name, 1, castSize)
		select {
		case size := <-handled:
			if size != castSize {
				t.Fatalf("cast %d handled with %d bytes, want %d", i, size, castSize)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("cast %d, larger than the byte limit, was not handled", i)
		}
	}
	awaitConsumer(t, js, app, name, "both casts acknowledged", func(ci *nats.ConsumerInfo) bool {
		return ci.NumAckPending == 0 && ci.NumPending == 0 && ci.Delivered.Consumer == 2
	})
}

// TestDurableCastWaitsForBytes: with places left by count but no bytes left for a cast of the size
// the consumer has seen, it fetches nothing and waits for a message to leave the mailbox - it does
// not fetch past the byte limit, nor spin - and once one leaves, it takes the backlog.
func TestDurableCastWaitsForBytes(t *testing.T) {
	const (
		app      = "dur"
		name     = "bytes"
		castSize = 300
	)
	nc, js := durableCastEnv(t, app, name)
	mb := newMailbox(mailboxLimits{max: 100, maxBytes: 1000}, &mailboxStats{}, discardLogger())
	// A core call in hand holds most of the bytes for the whole test, until released below.
	if mb.offer(callMsg(800), true) != admitted {
		t.Fatal("an empty mailbox refused a call")
	}
	busy := take(t, mb)

	handled := make(chan struct{}, 8)
	stop := make(chan struct{})
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		consumeDurableCast(oneLink(nc), app, name, discardLogger(), stop, mb, func(*letter, func()) {
			handled <- struct{}{}
		})
	}()
	defer func() {
		close(stop)
		<-returned
	}()

	// The first cast is fetched while its size is unknown, which tells the consumer the size.
	publishSizedCasts(t, js, app, name, 1, castSize)
	select {
	case <-handled:
	case <-time.After(5 * time.Second):
		t.Fatal("the first cast was not handled")
	}
	awaitConsumer(t, js, app, name, "the first cast acknowledged", func(ci *nats.ConsumerInfo) bool {
		return ci.NumAckPending == 0 && ci.Delivered.Consumer == 1
	})

	// 800 of 1000 bytes held: no room for a cast of 300, though 99 places are left by count.
	const more = 3
	publishSizedCasts(t, js, app, name, more, castSize)
	time.Sleep(durableFetchMaxWait)
	if ci := consumerInfo(t, js, app, name); ci.Delivered.Consumer != 1 || ci.NumPending != more {
		t.Fatalf("with no bytes left the consumer fetched: %d delivered, %d pending; want 1 and %d", ci.Delivered.Consumer, ci.NumPending, more)
	}

	busy.done()
	for i := range more {
		select {
		case <-handled:
		case <-time.After(5 * time.Second):
			t.Fatalf("cast %d of the backlog was not handled once the bytes were free", i)
		}
	}
}
