package thrall

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/wire"
)

// statusHeaders are values that a message stored by anybody may have in its Status header: those the
// server uses, and one it does not.
var statusHeaders = []string{"100", "404", "408", "409", "503", "nonsense"}

// storeStatusMessage stores a message with a Status header and no data.
func storeStatusMessage(t *testing.T, js nats.JetStreamContext, subject, status string) {
	t.Helper()
	if _, err := js.PublishMsg(&nats.Msg{Subject: subject, Header: nats.Header{"Status": {status}}}); err != nil {
		t.Fatalf("store a message with status %s: %v", status, err)
	}
}

func storeCast(t *testing.T, js nats.JetStreamContext, data string) {
	t.Helper()
	if _, err := js.Publish(wire.Cast("pull", "w"), []byte(data)); err != nil {
		t.Fatalf("store %q: %v", data, err)
	}
}

// pullEnv is a stream with a consumer, and a puller reading from it.
func pullEnv(t *testing.T) (*puller, nats.JetStreamContext) {
	t.Helper()
	nc, js := durableCastEnv(t, "pull", "w")
	stream := wire.Stream("pull", "w")
	if _, err := js.AddConsumer(stream, &nats.ConsumerConfig{Durable: "w", AckPolicy: nats.AckExplicitPolicy}); err != nil {
		t.Fatalf("AddConsumer: %v", err)
	}
	return openPuller(t, nc, stream, "w"), js
}

func openPuller(t *testing.T, nc *nats.Conn, stream, consumer string) *puller {
	t.Helper()
	p, err := newPuller(nc, defaultAPI, stream, consumer)
	if err != nil {
		t.Fatalf("newPuller: %v", err)
	}
	t.Cleanup(p.close)
	return p
}

// fetchWithin fetches with a deadline and reports how long it took.
func fetchWithin(p *puller, wait time.Duration, batch int) ([]*nats.Msg, time.Duration, error) {
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	start := time.Now()
	msgs, err := p.fetch(ctx, batch)
	return msgs, time.Since(start), err
}

func dataOf(msgs []*nats.Msg) string {
	var all []string
	for _, m := range msgs {
		all = append(all, string(m.Data))
	}
	return strings.Join(all, ",")
}

// A stored message is delivered whatever its headers say, and can be acknowledged.
func TestPullDeliversMessagesWithAStatus(t *testing.T) {
	p, js := pullEnv(t)
	for _, status := range statusHeaders {
		storeStatusMessage(t, js, wire.Cast("pull", "w"), status)
	}
	storeCast(t, js, "last")

	msgs, _, err := fetchWithin(p, 5*time.Second, 100)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(msgs) != len(statusHeaders)+1 {
		t.Fatalf("fetched %d messages, want %d", len(msgs), len(statusHeaders)+1)
	}
	for i, m := range msgs {
		if i < len(statusHeaders) && m.Header.Get("Status") != statusHeaders[i] {
			t.Errorf("message %d has status %q, want %q", i, m.Header.Get("Status"), statusHeaders[i])
		}
		if err := m.AckSync(); err != nil {
			t.Errorf("acknowledge message %d: %v", i, err)
		}
	}
	if ci := consumerInfo(t, js, "pull", "w"); ci.NumAckPending != 0 || ci.NumPending != 0 {
		t.Errorf("%d unacknowledged and %d undelivered, want none", ci.NumAckPending, ci.NumPending)
	}
}

// The batch is a limit, not something to wait for.
func TestPullDoesNotWaitForAFullBatch(t *testing.T) {
	p, js := pullEnv(t)
	for i := range 5 {
		storeCast(t, js, fmt.Sprint(i))
	}
	for _, want := range []string{"0,1,2", "3,4"} {
		msgs, took, err := fetchWithin(p, 10*time.Second, 3)
		if err != nil || dataOf(msgs) != want {
			t.Fatalf("fetched %q, %v, want %q", dataOf(msgs), err, want)
		}
		if took > 2*time.Second {
			t.Errorf("fetching %q took %v", want, took)
		}
	}
}

func TestPullWaitsForTheFirstMessage(t *testing.T) {
	p, js := pullEnv(t)
	if msgs, took, err := fetchWithin(p, 300*time.Millisecond, 10); !errors.Is(err, nats.ErrTimeout) || len(msgs) > 0 || took < 260*time.Millisecond {
		t.Fatalf("an empty stream: %q, %v after %v, want a timeout near the deadline", dataOf(msgs), err, took)
	}
	if p.requests != 1 {
		t.Errorf("%d requests for one wait, want 1", p.requests)
	}
	go func() {
		time.Sleep(200 * time.Millisecond)
		_, _ = js.Publish(wire.Cast("pull", "w"), []byte("late"))
	}()
	if msgs, took, err := fetchWithin(p, 10*time.Second, 10); err != nil || dataOf(msgs) != "late" || took > 2*time.Second {
		t.Fatalf("fetched %q, %v after %v, want the message as it came", dataOf(msgs), err, took)
	}
}

func TestPullEndsWhenCancelled(t *testing.T) {
	p, js := pullEnv(t)
	storeCast(t, js, "x")
	over, end := context.WithTimeout(context.Background(), time.Minute)
	end()
	// Nothing may be handed out to a fetch that is over: it would come again only after the ack wait.
	if _, err := p.fetch(over, 10); !errors.Is(err, context.Canceled) {
		t.Errorf("fetch after the cancellation: %v, want %v", err, context.Canceled)
	}
	if msgs, _, err := fetchWithin(p, 5*time.Second, 10); err != nil || dataOf(msgs) != "x" || p.requests != 1 {
		t.Errorf("fetched %q, %v with %d requests, want the message with one", dataOf(msgs), err, p.requests)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	time.AfterFunc(100*time.Millisecond, cancel)
	start := time.Now()
	if _, err := p.fetch(ctx, 10); !errors.Is(err, context.Canceled) {
		t.Errorf("fetch: %v, want %v", err, context.Canceled)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("the fetch went on for %v", took)
	}
}

// What was on its way when a fetch gave up belongs to the next one.
func TestPullKeepsWhatCameLate(t *testing.T) {
	p, js := pullEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	time.AfterFunc(100*time.Millisecond, cancel)
	if _, err := p.fetch(ctx, 10); !errors.Is(err, context.Canceled) {
		t.Fatalf("fetch: %v", err)
	}
	// The server still holds the abandoned request and answers it.
	storeCast(t, js, "late")
	for deadline := time.Now().Add(5 * time.Second); len(p.answers) == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the message did not arrive")
		}
	}
	if msgs, took, err := fetchWithin(p, 10*time.Second, 10); err != nil || dataOf(msgs) != "late" || took > 2*time.Second {
		t.Fatalf("fetched %q, %v after %v, want the late message at once", dataOf(msgs), err, took)
	}
}

// More than the server is willing to hold for a client at once would get the thrall disconnected.
func TestPullLimitsABatchInBytes(t *testing.T) {
	p, js := pullEnv(t)
	const size, total = 900_000, 20
	for i := range total {
		if _, err := js.Publish(wire.Cast("pull", "w"), append([]byte{byte(i)}, make([]byte, size)...)); err != nil {
			t.Fatal(err)
		}
	}
	for next := 0; next < total; {
		msgs, took, err := fetchWithin(p, 10*time.Second, 100)
		if err != nil {
			t.Fatalf("after %d messages: %v", next, err)
		}
		if len(msgs)*size > pullMaxBytes || took > 5*time.Second {
			t.Errorf("%d messages of %d bytes in one batch after %v, want at most %d bytes at once", len(msgs), size, took, pullMaxBytes)
		}
		for _, m := range msgs {
			if m.Data[0] != byte(next) {
				t.Fatalf("message %d came in place of %d", m.Data[0], next)
			}
			next++
		}
	}
}

// The largest message that can be stored fits into a batch, or it would never be delivered.
func TestPullDeliversTheLargestMessage(t *testing.T) {
	p, js := pullEnv(t)
	if min := int(p.nc.MaxPayload()); p.maxBytes() < min+pullOverhead {
		t.Errorf("a batch holds %d bytes, a message may have %d", p.maxBytes(), min)
	}
	if _, err := js.Publish(wire.Cast("pull", "w"), make([]byte, p.nc.MaxPayload())); err != nil {
		t.Fatal(err)
	}
	if msgs, _, err := fetchWithin(p, 5*time.Second, 10); err != nil || len(msgs) != 1 {
		t.Errorf("fetched %d messages, %v", len(msgs), err)
	}
}

// Whoever has seen the names nats.go gives to inboxes can compute the next one, so a part of this one
// comes from elsewhere.
func TestPullInboxCannotBeGuessed(t *testing.T) {
	p, _ := pullEnv(t)
	other := openPuller(t, p.nc, "none", "none")
	secret := func(p *puller) string {
		tokens := strings.Split(strings.TrimSuffix(p.inbox, "."), ".")
		return tokens[len(tokens)-1]
	}
	for _, s := range []string{secret(p), secret(other)} {
		if b, err := hex.DecodeString(s); err != nil || len(b) < 16 {
			t.Errorf("the inbox ends in %q, want 128 random bits", s)
		}
	}
	if secret(p) == secret(other) {
		t.Error("two inboxes share their secret")
	}
}

// A limit of the subscription's own would make it drop messages that were asked for.
func TestPullHasNoLimitButTheRequests(t *testing.T) {
	p, _ := pullEnv(t)
	if msgs, bytes, err := p.sub.PendingLimits(); err != nil || msgs != -1 || bytes != -1 {
		t.Errorf("the subscription holds at most %d messages and %d bytes (%v), want no limit", msgs, bytes, err)
	}
}

// What the server really says ends a fetch and is never handed out as a message.
func TestPullReportsADeletedConsumer(t *testing.T) {
	p, js := pullEnv(t)
	time.AfterFunc(100*time.Millisecond, func() { _ = js.DeleteConsumer(wire.Stream("pull", "w"), "w") })
	msgs, took, err := fetchWithin(p, 10*time.Second, 10)
	if err == nil || !strings.Contains(err.Error(), "409") || len(msgs) > 0 {
		t.Errorf("deleted during a fetch: %d messages, %v, want status 409", len(msgs), err)
	}
	if took > 5*time.Second {
		t.Errorf("noticed after %v", took)
	}
	if msgs, _, err := fetchWithin(p, 500*time.Millisecond, 10); err == nil || len(msgs) > 0 {
		t.Errorf("deleted before a fetch: %d messages, %v, want an error", len(msgs), err)
	}
}

// scriptedConsumer answers the requests of a puller in place of the server, whose rarer answers come
// only under circumstances that are hard to bring about.
func scriptedConsumer(t *testing.T, answer func(n int, r pullRequest, say func(subject, status string), deliver func(data string), request *nats.Msg)) *puller {
	t.Helper()
	nc, _ := durableCastEnv(t, "pull", "w")
	p := openPuller(t, nc, "none", "none")
	p.next = "scripted.next"
	n := 0
	sub, err := nc.Subscribe(p.next, func(request *nats.Msg) {
		var r pullRequest
		if err := json.Unmarshal(request.Data, &r); err != nil {
			t.Errorf("request %s: %v", request.Data, err)
		}
		n++
		answer(n, r, func(subject, status string) {
			_ = nc.PublishMsg(&nats.Msg{Subject: subject, Header: nats.Header{"Status": {status}}})
		}, func(data string) {
			_ = nc.PublishMsg(&nats.Msg{Subject: request.Reply, Reply: "ack.x", Data: []byte(data)})
		}, request)
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	return p
}

// Turned away while other requests wait for what there is, the fetch asks again and waits with them.
func TestPullAsksAgainAndWaits(t *testing.T) {
	for _, status := range []string{statusNoMessages, statusTimeout} {
		p := scriptedConsumer(t, func(n int, r pullRequest, say func(string, string), deliver func(string), request *nats.Msg) {
			switch {
			case n == 1 && r.NoWait && r.Batch == 10:
				say(request.Reply, status)
			case n == 2 && !r.NoWait && r.Batch == 1:
				deliver("x")
			default:
				t.Errorf("request %d: %+v", n, r)
			}
		})
		if msgs, _, err := fetchWithin(p, 5*time.Second, 10); err != nil || dataOf(msgs) != "x" {
			t.Errorf("after %s fetched %q, %v", status, dataOf(msgs), err)
		}
	}
}

// Even when the server keeps answering that there is nothing, a fetch makes no more than two requests.
func TestPullDoesNotAskForever(t *testing.T) {
	asked := make(chan struct{}, 1000)
	p := scriptedConsumer(t, func(_ int, _ pullRequest, say func(string, string), _ func(string), request *nats.Msg) {
		asked <- struct{}{}
		say(request.Reply, statusTimeout)
	})
	if _, took, err := fetchWithin(p, 300*time.Millisecond, 10); !errors.Is(err, nats.ErrTimeout) || took < 260*time.Millisecond {
		t.Errorf("fetch: %v after %v, want a timeout near the deadline", err, took)
	}
	if len(asked) != 2 {
		t.Errorf("%d requests, want 2", len(asked))
	}
}

// The end of an earlier request says nothing about the present one.
func TestPullIgnoresTheEndOfAnEarlierRequest(t *testing.T) {
	p := scriptedConsumer(t, func(n int, _ pullRequest, say func(string, string), deliver func(string), request *nats.Msg) {
		inbox := request.Reply[:strings.LastIndex(request.Reply, ".")+1]
		say(inbox+"earlier", "409")
		deliver("a")
		say(inbox+"earlier", statusTimeout)
		deliver("b")
		say(request.Reply, statusTimeout)
	})
	if msgs, _, err := fetchWithin(p, 5*time.Second, 10); err != nil || dataOf(msgs) != "a,b" {
		t.Errorf("fetched %q, %v, want both messages", dataOf(msgs), err)
	}
}

func TestPullReportsARefusal(t *testing.T) {
	for _, status := range []string{"400", "409", "503"} {
		p := scriptedConsumer(t, func(_ int, _ pullRequest, say func(string, string), _ func(string), request *nats.Msg) {
			say(request.Reply, status)
		})
		if msgs, took, err := fetchWithin(p, 5*time.Second, 10); err == nil || !strings.Contains(err.Error(), status) || len(msgs) > 0 || took > 2*time.Second {
			t.Errorf("status %s: %d messages, %v after %v", status, len(msgs), err, took)
		}
	}
}

func TestPullNeedsADeadline(t *testing.T) {
	p, _ := pullEnv(t)
	if _, err := p.fetch(context.Background(), 1); !errors.Is(err, nats.ErrNoDeadlineContext) {
		t.Errorf("fetch without a deadline: %v", err)
	}
}
