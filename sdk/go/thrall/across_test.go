package thrall

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/wire"
)

// storedAcross is a thrall with a mailbox and an event log in the account of the state, as the lord
// provisions them.
type storedAcross struct {
	eth  *ether.Ether
	js   nats.JetStreamContext // the lord's
	ctx  *Ctx
	cast string // where others cast to the thrall
}

func storeAcross(t *testing.T) *storedAcross {
	t.Helper()
	b := startIdentifiedBus(t)
	js, err := b.eth.State().JetStream()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []nats.StreamConfig{
		{Name: wire.Stream("app", "me"), Subjects: []string{wire.CastsFromAnyone("app", "me")}, Retention: nats.WorkQueuePolicy},
		{Name: wire.EventLogStream("app", "me"), Subjects: []string{wire.EventLog("app", "me")}, AllowDirect: true},
	} {
		if _, err := js.AddStream(&c); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := js.AddConsumer(wire.Stream("app", "me"), &nats.ConsumerConfig{Durable: "me", AckPolicy: nats.AckExplicitPolicy}); err != nil {
		t.Fatal(err)
	}
	if err := b.eth.Identities().OpenMailbox("me"); err != nil {
		t.Fatal(err)
	}
	keys, err := b.eth.Identities().Issue(ether.Rights{App: "app", Name: "me", Calls: []identity.Rule{{Target: identity.Any}}, Durable: true, EventLog: true, Replay: true, KV: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AETHER_APP", "app")
	t.Setenv("AETHER_NAME", "me")
	t.Setenv(wire.EnvNkey, keys.Bus)
	t.Setenv(wire.EnvNkeyStorage, keys.Storage)
	t.Setenv(wire.EnvNkeyKV, keys.KV)
	t.Setenv(wire.EnvRights, `{"calls":["*"],"replay":true}`)
	l, err := connect(b.eth.URL(), "me", discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.abandon)
	processClient.Store(NewClient(l.bus, "app"))
	return &storedAcross{eth: b.eth, js: js, ctx: &Ctx{NATS: l.app, links: l, App: "app", Name: "me"}, cast: wire.CastFrom("app", "me", "other", "op")}
}

func (s *storedAcross) publish(t *testing.T, subject string, data ...string) {
	t.Helper()
	for _, d := range data {
		if _, err := s.js.Publish(subject, []byte(d)); err != nil {
			t.Fatal(err)
		}
	}
}

func (s *storedAcross) puller(t *testing.T) *puller {
	t.Helper()
	p, err := newPuller(s.ctx.links.storage, wire.StateAPI, wire.Stream("app", "me"), "me")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.close)
	return p
}

// An empty cast is a cast like any other: nothing behind it is lost on the way between the accounts.
func TestPullAcrossAccounts(t *testing.T) {
	s := storeAcross(t)
	var sent []string
	for i := range 100 {
		sent = append(sent, fmt.Sprint(i), "")
	}
	s.publish(t, s.cast, sent...)
	p := s.puller(t)
	var got []string
	for len(got) < len(sent) {
		msgs, _, err := fetchWithin(p, 2*time.Second, durableBatchSize)
		if err != nil {
			t.Fatalf("after %d casts: %v", len(got), err)
		}
		if len(msgs) > durableBatchSize {
			t.Fatalf("%d casts, asked for %d", len(msgs), durableBatchSize)
		}
		for _, m := range msgs {
			got = append(got, string(m.Data))
			if err := m.AckSync(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if !slices.Equal(got, sent) {
		t.Errorf("received %q, want %q", got, sent)
	}
	ci, err := s.js.ConsumerInfo(wire.Stream("app", "me"), "me")
	if err != nil || ci.NumPending != 0 || ci.NumAckPending != 0 || ci.NumRedelivered != 0 {
		t.Errorf("the consumer is left with %+v, %v", ci, err)
	}
}

func TestPullAcrossAccountsWaitsForTheFirstMessage(t *testing.T) {
	s := storeAcross(t)
	p := s.puller(t)
	if _, took, err := fetchWithin(p, 300*time.Millisecond, 10); !errors.Is(err, nats.ErrTimeout) || took < 200*time.Millisecond {
		t.Fatalf("an empty mailbox: %v after %s", err, took)
	}
	time.AfterFunc(200*time.Millisecond, func() { _, _ = s.js.Publish(s.cast, []byte("late")) })
	msgs, took, err := fetchWithin(p, 5*time.Second, 10)
	if err != nil || dataOf(msgs) != "late" || took > 2*time.Second {
		t.Errorf("fetched %q after %s, %v", dataOf(msgs), took, err)
	}
}

// The consumer hands out no more than MaxAckPending messages, though it says that others wait.
func TestPullAcrossAccountsEndsAtTheAckLimit(t *testing.T) {
	s := storeAcross(t)
	stream := wire.Stream("app", "me")
	if _, err := s.js.UpdateConsumer(stream, &nats.ConsumerConfig{Durable: "me", AckPolicy: nats.AckExplicitPolicy, MaxAckPending: 3}); err != nil {
		t.Fatal(err)
	}
	s.publish(t, s.cast, "1", "2", "3", "4", "5")
	msgs, took, err := fetchWithin(s.puller(t), 3*time.Second, 10)
	if err != nil || dataOf(msgs) != "1,2,3" || took > time.Second {
		t.Errorf("fetched %q after %s, %v", dataOf(msgs), took, err)
	}
}

func collectRaw(payload json.RawMessage, acc []string) ([]string, error) {
	return append(acc, string(payload)), nil
}

func TestRebuildAcrossAccounts(t *testing.T) {
	s := storeAcross(t)
	log := wire.EventLog("app", "me")
	if got, err := Rebuild(s.ctx, []string(nil), collectRaw); err != nil || len(got) != 0 {
		t.Errorf("an empty log: %q, %v", got, err)
	}
	var want []string
	for i := range 2*replayBatch + 10 {
		want = append(want, fmt.Sprint(i))
	}
	want[3], want[replayBatch] = "", ""
	s.publish(t, log, want...)
	if got, err := Rebuild(s.ctx, []string(nil), collectRaw); err != nil || !slices.Equal(got, want) {
		t.Errorf("replayed %d events, %v, want %d", len(got), err, len(want))
	}

	// Deleted events are no gap, wherever they are.
	stream := wire.EventLogStream("app", "me")
	for _, seq := range []int{len(want), replayBatch + 1, 5, 1} {
		if err := s.js.DeleteMsg(stream, uint64(seq)); err != nil {
			t.Fatal(err)
		}
		want = slices.Delete(want, seq-1, seq)
	}
	if got, err := Rebuild(s.ctx, []string(nil), collectRaw); err != nil || !slices.Equal(got, want) {
		t.Errorf("replayed %d events, %v, want the %d left", len(got), err, len(want))
	}

	// What is appended while the thrall replays is not its past, but a log purged meanwhile is at its end.
	got, err := Rebuild(s.ctx, []string(nil), func(payload json.RawMessage, acc []string) ([]string, error) {
		if len(acc) == 0 {
			if err := s.js.PurgeStream(stream); err != nil {
				t.Error(err)
			}
		}
		return append(acc, string(payload)), nil
	})
	if err != nil || len(got) == 0 || !slices.Equal(got, want[:len(got)]) {
		t.Errorf("a log purged during the replay: %d events, %v", len(got), err)
	}
	if got, err := Rebuild(s.ctx, []string(nil), collectRaw); err != nil || len(got) != 0 {
		t.Errorf("a purged log: %q, %v", got, err)
	}
}

// Events larger than one batch holds come in more of them.
func TestRebuildOfLargeEventsAcrossAccounts(t *testing.T) {
	s := storeAcross(t)
	const total = 20
	large := strings.Repeat("x", 900<<10)
	for range total {
		s.publish(t, wire.EventLog("app", "me"), large)
	}
	got, err := Rebuild(s.ctx, 0, func(payload json.RawMessage, n int) (int, error) { return n + len(payload), nil })
	if err != nil || got != total*len(large) {
		t.Errorf("replayed %d bytes, %v, want %d", got, err, total*len(large))
	}
}

// The server adds its headers to those an event was stored with. An event that has some of the same names is
// an event all the same.
func TestRebuildOfEventsWithHeadersAcrossAccounts(t *testing.T) {
	s := storeAcross(t)
	log := wire.EventLog("app", "me")
	var want []string
	for _, header := range [][2]string{{"Status", "404"}, {"Status", "204"}, {"Status", "500"}, {"Description", "x"},
		{"Nats-Sequence", "77"}, {"Nats-Sequence", "x"}, {"Nats-Last-Sequence", "7"}, {"Nats-Num-Pending", "0"}} {
		m := nats.NewMsg(log)
		m.Header.Set(header[0], header[1])
		m.Data = []byte(strings.Join(header[:], ": "))
		if _, err := s.js.PublishMsg(m); err != nil {
			t.Fatal(err)
		}
		want = append(want, string(m.Data))
	}
	if got, err := Rebuild(s.ctx, []string(nil), collectRaw); err != nil || !slices.Equal(got, want) {
		t.Errorf("replayed %q, %v, want %q", got, err, want)
	}
}

// An event that did not arrive must not be passed over, whether others follow it in the batch or not.
func TestRebuildNoticesLostEventsAcrossAccounts(t *testing.T) {
	const total = replayBatch + 10
	for what, lost := range map[string]int{"first": 1, "in a batch": 7, "last of a batch": replayBatch, "last": total} {
		t.Run(what, func(t *testing.T) {
			ctx := embeddedCtx(t, "es", "lost")
			js, err := ctx.NATS.JetStream()
			if err != nil {
				t.Fatal(err)
			}
			stream := wire.EventLogStream(ctx.App, ctx.Name)
			info, err := js.StreamInfo(stream)
			if err != nil {
				t.Fatal(err)
			}
			info.Config.AllowDirect = true
			if _, err := js.UpdateStream(&info.Config); err != nil {
				t.Fatal(err)
			}
			for i := range total {
				if _, err := js.Publish(wire.EventLog(ctx.App, ctx.Name), []byte(strconv.Itoa(i))); err != nil {
					t.Fatal(err)
				}
			}
			loseAnswer(t, ctx.NATS, lost)
			folded, err := rebuildDirectly(ctx, 0, func(json.RawMessage, int) (int, error) { return 0, nil }, testFetchWait)
			if !errors.Is(err, ErrReplayIncomplete) {
				t.Errorf("replayed to %d: %v, want %v", folded, err, ErrReplayIncomplete)
			}
		})
	}
}

// loseAnswer stands between a thrall and the state, and loses the event with the given sequence.
func loseAnswer(t *testing.T, nc *nats.Conn, lost int) {
	t.Helper()
	sub, err := nc.Subscribe(wire.StateAPI+">", func(request *nats.Msg) {
		answers, err := nc.SubscribeSync(nc.NewInbox())
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = answers.Unsubscribe() }()
		inside := defaultAPI + strings.TrimPrefix(request.Subject, wire.StateAPI)
		if err := nc.PublishRequest(inside, answers.Subject, request.Data); err != nil {
			t.Error(err)
			return
		}
		for {
			m, err := answers.NextMsg(5 * time.Second)
			if errors.Is(err, nats.ErrConnectionClosed) {
				return // the replay gave up and the test is over
			}
			if err != nil {
				t.Error(err)
				return
			}
			if m.Header.Get("Nats-Sequence") != strconv.Itoa(lost) {
				_ = nc.PublishMsg(&nats.Msg{Subject: request.Reply, Header: m.Header, Data: m.Data})
			}
			if m.Header.Get("Nats-Sequence") == "" {
				return
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
}

// Calls and casts do not go over the connection a thrall with the kv grant finds in its Ctx, and neither do
// the events of the app. What takes that connection finds the right one by itself.
func TestKVThrallReachesOthersOverCtxNATS(t *testing.T) {
	s := storeAcross(t)
	if s.ctx.NATS == s.ctx.links.bus {
		t.Fatal("the thrall has no connection of its own to the JetStream of the app")
	}
	client := NewClient(s.ctx.NATS, "app").With(WithTrace("t"))
	if err := client.CastConfirmed("me", "op", nil, 2*time.Second); err != nil {
		t.Errorf("a cast of a client over Ctx.NATS: %v", err)
	}

	stream := NewSSEStream(s.ctx)
	events := wire.Info("app", "me") // one of the subjects the thrall may hear
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _ = stream.ServeClient(w, r, events) }))
	defer ts.Close()
	lines, cancel := sseClient(t, ts.URL)
	defer cancel()
	if err := s.ctx.links.bus.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := s.eth.Conn().Publish(events, []byte("heard")); err != nil {
		t.Fatal(err)
	}
	if got := waitForData(t, lines, 2*time.Second); got != "data: heard" {
		t.Errorf("the stream sent %q", got)
	}
}

// A thrall that lost its streams or the JetStream of the app for good would look healthy and do nothing, so
// it ends and the lord starts it again. Its own drain is no loss.
func TestThrallEndsWithALostConnection(t *testing.T) {
	for name, of := range map[string]func(links) *nats.Conn{
		"storage": func(l links) *nats.Conn { return l.storage },
		"kv":      func(l links) *nats.Conn { return l.app },
	} {
		t.Run(name, func(t *testing.T) {
			exits := captureExit(t)
			s := storeAcross(t)
			of(s.ctx.links).Close()
			select {
			case code := <-exits:
				if code != 1 {
					t.Errorf("exit status %d", code)
				}
			case <-time.After(2 * time.Second):
				t.Error("the thrall goes on")
			}
		})
	}
	t.Run("drain", func(t *testing.T) {
		exits := captureExit(t)
		s := storeAcross(t)
		if err := s.ctx.links.close(); err != nil {
			t.Fatal(err)
		}
		select {
		case code := <-exits:
			t.Errorf("a drained thrall exited with %d", code)
		case <-time.After(300 * time.Millisecond):
		}
		if !s.ctx.links.storage.IsClosed() || !s.ctx.links.app.IsClosed() {
			t.Error("the drain left a connection open")
		}
	})
}
