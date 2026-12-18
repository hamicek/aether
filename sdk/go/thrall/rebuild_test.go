package thrall

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/wire"
)

// embeddedCtx starts an embedded NATS with JetStream, provisions the retention event log stream
// (as the lord would), and returns a Ctx wired to it.
func embeddedCtx(t *testing.T, app, name string) *Ctx {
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
		Name:      wire.EventLogStream(app, name),
		Subjects:  []string{wire.EventLog(app, name)},
		Retention: nats.LimitsPolicy,
		Storage:   nats.MemoryStorage,
	}); err != nil {
		t.Fatalf("AddStream: %v", err)
	}
	return &Ctx{NATS: nc, App: app, Name: name}
}

func TestRebuildEmptyLogReturnsInitial(t *testing.T) {
	ctx := embeddedCtx(t, "es", "empty")
	got, err := Rebuild(ctx, 7, func(json.RawMessage, int) (int, error) { return 0, nil })
	if err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	if got != 7 {
		t.Errorf("empty log rebuild = %d, want 7 (initial)", got)
	}
}

func TestAppendAndRebuild(t *testing.T) {
	ctx := embeddedCtx(t, "es", "acct")
	for _, delta := range []int{10, 5, 3} {
		if err := ctx.Append(map[string]int{"delta": delta}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	fold := func(payload json.RawMessage, balance int) (int, error) {
		var e struct {
			Delta int `json:"delta"`
		}
		if err := json.Unmarshal(payload, &e); err != nil {
			return balance, err
		}
		return balance + e.Delta, nil
	}
	got, err := Rebuild(ctx, 0, fold)
	if err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	if got != 18 {
		t.Errorf("rebuilt balance = %d, want 18", got)
	}
}

// TestRebuildBoundedLog checks the purged-log edge case: a stream that keeps only the last few
// messages (retention MaxMsgs) still rebuilds from the retained ones, reaching LastSeq, and does
// not hang on the fetch wait.
func TestRebuildBoundedLog(t *testing.T) {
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
	const app, name = "es", "bounded"
	if _, err := js.AddStream(&nats.StreamConfig{
		Name:      wire.EventLogStream(app, name),
		Subjects:  []string{wire.EventLog(app, name)},
		Retention: nats.LimitsPolicy,
		Storage:   nats.MemoryStorage,
		MaxMsgs:   2, // keep only the last 2 events
	}); err != nil {
		t.Fatalf("AddStream: %v", err)
	}
	ctx := &Ctx{NATS: nc, App: app, Name: name}
	for _, n := range []int{1, 2, 3, 4, 5} {
		if err := ctx.Append(map[string]int{"n": n}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	fold := func(payload json.RawMessage, acc []int) ([]int, error) {
		var e struct {
			N int `json:"n"`
		}
		_ = json.Unmarshal(payload, &e)
		return append(acc, e.N), nil
	}
	start := time.Now()
	got, err := Rebuild(ctx, []int{}, fold)
	if err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	if want := []int{4, 5}; !reflect.DeepEqual(got, want) {
		t.Errorf("bounded rebuild = %v, want %v (only the retained tail)", got, want)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("rebuild of a purged log took %s - it should not hang on the fetch wait", elapsed)
	}
}

// TestAppendDedupKey proves DedupKey deduplicates within the stream's duplicate window: two
// Appends with the same key land as one message, a different key as another.
func TestAppendDedupKey(t *testing.T) {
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
	const app, name = "es", "dedup"
	if _, err := js.AddStream(&nats.StreamConfig{
		Name:       wire.EventLogStream(app, name),
		Subjects:   []string{wire.EventLog(app, name)},
		Retention:  nats.LimitsPolicy,
		Storage:    nats.MemoryStorage,
		Duplicates: time.Minute, // explicit dedup window, as the lord provisions
	}); err != nil {
		t.Fatalf("AddStream: %v", err)
	}
	ctx := &Ctx{NATS: nc, App: app, Name: name}

	// Same key twice -> one record.
	for i := 0; i < 2; i++ {
		if err := ctx.Append(map[string]int{"delta": 10}, DedupKey("cmd-1")); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	// A different key -> a second record.
	if err := ctx.Append(map[string]int{"delta": 20}, DedupKey("cmd-2")); err != nil {
		t.Fatalf("Append: %v", err)
	}
	si, err := js.StreamInfo(wire.EventLogStream(app, name))
	if err != nil {
		t.Fatalf("StreamInfo: %v", err)
	}
	if si.State.Msgs != 2 {
		t.Errorf("stream msgs = %d, want 2 (the duplicate cmd-1 append deduplicated)", si.State.Msgs)
	}
}

// TestCommandKeyDedupEndToEnd drives the command-key pattern through a live thrall: a cast
// handler appends with DedupKey(ctx.MsgID), so redelivery of the SAME message (same envelope id)
// writes one event, while a distinct message writes another. It also proves ctx.MsgID reaches
// the handler. Casts are republished until one is appended (readiness) - since the dedup key is
// the constant envelope id, extra deliveries collapse to a single record.
func TestCommandKeyDedupEndToEnd(t *testing.T) {
	nc, srv := embeddedNATS(t)
	const app, name = "test", "acct"
	js, err := nc.JetStream()
	if err != nil {
		t.Fatalf("JetStream: %v", err)
	}
	if _, err := js.AddStream(&nats.StreamConfig{
		Name:       wire.EventLogStream(app, name),
		Subjects:   []string{wire.EventLog(app, name)},
		Retention:  nats.LimitsPolicy,
		Storage:    nats.MemoryStorage,
		Duplicates: time.Minute,
	}); err != nil {
		t.Fatalf("AddStream: %v", err)
	}

	var mu sync.Mutex
	var seenMsgID string
	def := Def[int]{
		Name: name,
		Init: func(*Ctx) (int, error) { return 0, nil },
		HandleCast: map[string]CastFn[int]{
			"move": func(payload json.RawMessage, state int, ctx *Ctx) (int, error) {
				mu.Lock()
				seenMsgID = ctx.MsgID
				mu.Unlock()
				// Command-key: the message id makes a redelivered command idempotent.
				if err := ctx.Append(payload, DedupKey(ctx.MsgID)); err != nil {
					return state, err
				}
				return state, nil
			},
		},
	}
	t.Setenv("AETHER_NATS_URL", srv.ClientURL())
	t.Setenv("AETHER_APP", app)
	go func() { _ = Start(def) }()

	streamMsgs := func() uint64 {
		si, err := js.StreamInfo(wire.EventLogStream(app, name))
		if err != nil {
			t.Fatalf("StreamInfo: %v", err)
		}
		return si.State.Msgs
	}
	// castUntil republishes the same envelope until the stream reaches wantMsgs (or times out),
	// tolerating the thrall not yet being subscribed and, thanks to the constant dedup key,
	// collapsing every delivery of this id to a single record.
	castUntil := func(id string, delta, wantMsgs int) {
		t.Helper()
		env := wire.Envelope{V: 1, ID: id, Kind: wire.KindCast, Op: "move",
			Payload: json.RawMessage(fmt.Sprintf(`{"delta":%d}`, delta))}
		data, _ := json.Marshal(env)
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if err := nc.Publish(wire.Cast(app, name), data); err != nil {
				t.Fatalf("publish cast: %v", err)
			}
			if streamMsgs() >= uint64(wantMsgs) {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("stream never reached %d msgs (got %d) for id %q", wantMsgs, streamMsgs(), id)
	}

	castUntil("cmd-1", 10, 1) // readiness + first record; duplicates of cmd-1 collapse to one
	castUntil("cmd-2", 20, 2) // a distinct command adds a second record

	if got := streamMsgs(); got != 2 {
		t.Errorf("event log msgs = %d, want 2 (cmd-1 deduplicated, cmd-2 distinct)", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if seenMsgID == "" {
		t.Error("ctx.MsgID was not exposed to the handler")
	}
}

func TestRebuildPreservesOrder(t *testing.T) {
	ctx := embeddedCtx(t, "es", "seq")
	for i := 0; i < 5; i++ {
		if err := ctx.Append(map[string]int{"n": i}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	fold := func(payload json.RawMessage, acc []int) ([]int, error) {
		var e struct {
			N int `json:"n"`
		}
		if err := json.Unmarshal(payload, &e); err != nil {
			return acc, err
		}
		return append(acc, e.N), nil
	}
	got, err := Rebuild(ctx, []int{}, fold)
	if err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	if want := []int{0, 1, 2, 3, 4}; !reflect.DeepEqual(got, want) {
		t.Errorf("replay order = %v, want %v", got, want)
	}
}

// testFetchWait stands in for the production fetch wait in tests whose replay has to sit out a
// fetch that gets no events, so they stay fast.
const testFetchWait = 300 * time.Millisecond

// collectN is a fold that records the "n" field of every replayed event, in order.
func collectN(payload json.RawMessage, acc []int) ([]int, error) {
	var e struct {
		N int `json:"n"`
	}
	if err := json.Unmarshal(payload, &e); err != nil {
		return acc, err
	}
	return append(acc, e.N), nil
}

// TestAppendRejectDuplicate proves RejectDuplicate turns a deduplicated Append into ErrDuplicate
// while the log keeps only the first event, and that a fresh key still succeeds with the option.
func TestAppendRejectDuplicate(t *testing.T) {
	ctx := embeddedCtx(t, "es", "reject")
	if err := ctx.Append(map[string]int{"n": 1}, DedupKey("cmd-1"), RejectDuplicate()); err != nil {
		t.Fatalf("first Append: %v", err)
	}
	err := ctx.Append(map[string]int{"n": 2}, DedupKey("cmd-1"), RejectDuplicate())
	if !errors.Is(err, ErrDuplicate) {
		t.Fatalf("duplicate Append err = %v, want ErrDuplicate", err)
	}
	if err := ctx.Append(map[string]int{"n": 3}, DedupKey("cmd-2"), RejectDuplicate()); err != nil {
		t.Fatalf("Append with a fresh key: %v", err)
	}

	got, err := Rebuild(ctx, []int{}, collectN)
	if err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	if want := []int{1, 3}; !reflect.DeepEqual(got, want) {
		t.Errorf("log = %v, want %v (the rejected duplicate must not be stored)", got, want)
	}
}

// TestRebuildDeletedMessages checks that messages deleted from the log (DeleteMsg) are skipped:
// the remaining ones are folded and the replay ends at once, even when the deleted message was
// the last sequence of the log, which the replay can therefore never reach.
func TestRebuildDeletedMessages(t *testing.T) {
	cases := []struct {
		name    string
		deleted []uint64
		want    []int
	}{
		{name: "tail", deleted: []uint64{5}, want: []int{1, 2, 3, 4}},
		{name: "middle", deleted: []uint64{3}, want: []int{1, 2, 4, 5}},
		{name: "middle and tail", deleted: []uint64{3, 5}, want: []int{1, 2, 4}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := embeddedCtx(t, "es", "deleted")
			for n := 1; n <= 5; n++ {
				if err := ctx.Append(map[string]int{"n": n}); err != nil {
					t.Fatalf("Append: %v", err)
				}
			}
			js, err := ctx.NATS.JetStream()
			if err != nil {
				t.Fatalf("JetStream: %v", err)
			}
			for _, seq := range tc.deleted {
				if err := js.DeleteMsg(wire.EventLogStream(ctx.App, ctx.Name), seq); err != nil {
					t.Fatalf("DeleteMsg(%d): %v", seq, err)
				}
			}

			start := time.Now()
			got, err := Rebuild(ctx, []int{}, collectN)
			if err != nil {
				t.Fatalf("Rebuild: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("rebuild = %v, want %v", got, tc.want)
			}
			if elapsed := time.Since(start); elapsed > 2*time.Second {
				t.Errorf("rebuild took %s - it must end at the last remaining message, not on the fetch wait", elapsed)
			}
		})
	}
}

// An event with a Status header and no data looks like a word of the server's. It belongs to the replay
// like any other; what it means is for the fold to say.
func TestRebuildHandsOverEventsWithAStatus(t *testing.T) {
	for _, tc := range []struct{ name, want string }{
		{"start", "_,1,2"}, {"middle", "1,_,2"}, {"end", "1,2,_"}, {"only", "_"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := embeddedCtx(t, "es", "status")
			js, err := ctx.NATS.JetStream()
			if err != nil {
				t.Fatalf("JetStream: %v", err)
			}
			for _, event := range strings.Split(tc.want, ",") {
				if event == "_" {
					storeStatusMessage(t, js, wire.EventLog(ctx.App, ctx.Name), "404")
				} else if _, err := js.Publish(wire.EventLog(ctx.App, ctx.Name), []byte(event)); err != nil {
					t.Fatalf("store event %s: %v", event, err)
				}
			}
			start := time.Now()
			got, err := Rebuild(ctx, nil, func(payload json.RawMessage, state []string) ([]string, error) {
				if len(payload) == 0 {
					return append(state, "_"), nil
				}
				return append(state, string(payload)), nil
			})
			if err != nil {
				t.Fatalf("Rebuild: %v", err)
			}
			if events := strings.Join(got, ","); events != tc.want {
				t.Errorf("replayed %s, want %s", events, tc.want)
			}
			if took := time.Since(start); took > 2*time.Second {
				t.Errorf("the replay took %v", took)
			}
		})
	}
}

// An event that the server sent but the replay never got leaves a gap in what is delivered. The events
// behind it must not pass for the whole log.
func TestRebuildNoticesLostEvents(t *testing.T) {
	ctx := embeddedCtx(t, "es", "lost")
	js, err := ctx.NATS.JetStream()
	if err != nil {
		t.Fatalf("JetStream: %v", err)
	}
	const total, lost = replayBatch + 44, 10
	for i := range total {
		if _, err := js.Publish(wire.EventLog(ctx.App, ctx.Name), []byte(strconv.Itoa(i))); err != nil {
			t.Fatal(err)
		}
	}
	stream := wire.EventLogStream(ctx.App, ctx.Name)
	folded := 0
	_, err = Rebuild(ctx, 0, func(_ json.RawMessage, state int) (int, error) {
		if folded++; folded == 1 {
			// The first batch is here; somebody else takes the events that come next.
			for name := range js.ConsumerNames(stream) {
				if msgs, _, err := fetchWithin(openPuller(t, ctx.NATS, stream, name), 5*time.Second, lost); err != nil || len(msgs) != lost {
					t.Errorf("took %d events, %v", len(msgs), err)
				}
			}
		}
		return state + 1, nil
	})
	if !errors.Is(err, ErrReplayIncomplete) || !strings.Contains(fmt.Sprint(err), "10 delivered events did not arrive") {
		t.Errorf("replayed %d of %d events: %v, want %v", folded, total, err, ErrReplayIncomplete)
	}
	if folded != replayBatch {
		t.Errorf("folded %d events, want the %d before the gap", folded, replayBatch)
	}
}

// TestRebuildPurgedLogReturnsInitial checks that a log whose every message was purged rebuilds
// to the initial state, although its last sequence is still non-zero.
func TestRebuildPurgedLogReturnsInitial(t *testing.T) {
	ctx := embeddedCtx(t, "es", "purged")
	for n := 1; n <= 3; n++ {
		if err := ctx.Append(map[string]int{"n": n}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	js, err := ctx.NATS.JetStream()
	if err != nil {
		t.Fatalf("JetStream: %v", err)
	}
	if err := js.PurgeStream(wire.EventLogStream(ctx.App, ctx.Name)); err != nil {
		t.Fatalf("PurgeStream: %v", err)
	}
	got, err := Rebuild(ctx, []int{}, collectN)
	if err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("purged log rebuild = %v, want the empty initial state", got)
	}
}

// TestRebuildIncompleteReplay makes the replay lose its consumer mid-log: a log longer than one
// fetch batch, whose fold deletes the replay consumer on the first event, so the batch already
// fetched is folded and the next fetch fails. Rebuild must report ErrReplayIncomplete instead of
// returning the partial state as if it were the whole log.
func TestRebuildIncompleteReplay(t *testing.T) {
	ctx := embeddedCtx(t, "es", "incomplete")
	const total = replayBatch + 44
	for n := 1; n <= total; n++ {
		if err := ctx.Append(map[string]int{"n": n}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	js, err := ctx.NATS.JetStream()
	if err != nil {
		t.Fatalf("JetStream: %v", err)
	}
	stream := wire.EventLogStream(ctx.App, ctx.Name)
	deleteConsumers := func() error {
		for name := range js.ConsumerNames(stream) {
			if err := js.DeleteConsumer(stream, name); err != nil {
				return fmt.Errorf("DeleteConsumer(%q): %w", name, err)
			}
		}
		return nil
	}

	folded := 0
	fold := func(_ json.RawMessage, state int) (int, error) {
		folded++
		if folded == 1 {
			if err := deleteConsumers(); err != nil {
				t.Errorf("delete replay consumer: %v", err)
			}
		}
		return state + 1, nil
	}
	// The fetch after the deleted consumer can only time out; keep that wait short.
	_, err = rebuild(ctx, 0, fold, testFetchWait)
	if !errors.Is(err, ErrReplayIncomplete) {
		t.Fatalf("Rebuild err = %v, want ErrReplayIncomplete", err)
	}
	if folded != replayBatch {
		t.Errorf("folded %d events, want %d (the batch fetched before the consumer was deleted)", folded, replayBatch)
	}
}

// TestRebuildLogPurgedDuringReplay purges the log from inside the fold, on the first event of a
// log longer than one fetch batch. The events of the batch already fetched still report the
// purged ones as pending, so the replay waits for more; when the fetch times out, the replay
// consumer has nothing left to deliver, so the replay is complete with the batch folded.
func TestRebuildLogPurgedDuringReplay(t *testing.T) {
	ctx := embeddedCtx(t, "es", "purgedmid")
	const total = 600
	for n := 1; n <= total; n++ {
		if err := ctx.Append(map[string]int{"n": n}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	js, err := ctx.NATS.JetStream()
	if err != nil {
		t.Fatalf("JetStream: %v", err)
	}
	stream := wire.EventLogStream(ctx.App, ctx.Name)

	purged := false
	fold := func(payload json.RawMessage, acc []int) ([]int, error) {
		if !purged {
			purged = true
			if err := js.PurgeStream(stream); err != nil {
				return acc, fmt.Errorf("PurgeStream: %w", err)
			}
		}
		return collectN(payload, acc)
	}
	start := time.Now()
	got, err := rebuild(ctx, []int{}, fold, testFetchWait)
	if err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	want := make([]int, replayBatch) // events 1..replayBatch: the batch fetched before the purge
	for i := range want {
		want[i] = i + 1
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("folded %d events, want events 1..%d (the batch fetched before the purge)", len(got), replayBatch)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("rebuild took %s - it should end after a single fetch wait", elapsed)
	}
}

// TestRebuildReplayConsumerOutlivesSlowFold checks the replay consumer's inactive threshold from
// inside the fold. Without one the server deletes an ephemeral consumer after 5 s without a
// fetch, which a slow fold of a whole batch can exceed, and the replay then fails. Proving that
// end to end would make the test sit out the server's 5 s, so it asserts the configuration.
func TestRebuildReplayConsumerOutlivesSlowFold(t *testing.T) {
	ctx := embeddedCtx(t, "es", "slowfold")
	if err := ctx.Append(map[string]int{"n": 1}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	js, err := ctx.NATS.JetStream()
	if err != nil {
		t.Fatalf("JetStream: %v", err)
	}
	stream := wire.EventLogStream(ctx.App, ctx.Name)

	var thresholds []time.Duration
	fold := func(_ json.RawMessage, state int) (int, error) {
		for ci := range js.ConsumersInfo(stream) {
			thresholds = append(thresholds, ci.Config.InactiveThreshold)
		}
		return state + 1, nil
	}
	if _, err := Rebuild(ctx, 0, fold); err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	if want := []time.Duration{replayInactiveThreshold}; !reflect.DeepEqual(thresholds, want) {
		t.Errorf("replay consumer inactive thresholds = %v, want %v", thresholds, want)
	}
}
