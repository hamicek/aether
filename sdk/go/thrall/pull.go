package thrall

// A fetch from a pull consumer, in place of nats.go's Subscription.Fetch.
//
// Subscription.Fetch takes any message that has a Status header and no data for a word of the server's,
// also one that somebody stored in the stream that way. It drops it without telling the caller, so
// nobody acknowledges it: enough of them (MaxAckPending) block a durable mailbox for good, and a replay
// of an event log goes on without the event. That holds up to v1.56. nats-io/nats.go#2297 changes it in
// Fetch, but NextMsg, through which Fetch reads, still takes a stored message with status 503 for a
// missing responder. The jetstream package of nats.go does not read through NextMsg, so once aether
// requires a release with that change, this file can give way to it.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
)

// What the server says in the Status header when a request ends without a message.
const (
	statusNoMessages = "404"
	statusTimeout    = "408" // expired, or other requests of the consumer wait for what there is
)

// puller fetches the messages of one pull consumer. It is for one goroutine.
type puller struct {
	nc       *nats.Conn
	next     string // where the consumer takes requests for messages
	inbox    string // the subject prefix of the answers, with the dot
	sub      *nats.Subscription
	answers  chan *nats.Msg // everything that came to the inbox, in order
	closed   chan struct{}
	requests uint64 // made so far; numbers the subject of each one's answers
}

// pullRequest is the body of a request for messages, as the JetStream API defines it.
type pullRequest struct {
	Batch   int           `json:"batch"`
	Expires time.Duration `json:"expires"`
	NoWait  bool          `json:"no_wait,omitempty"`
}

func newPuller(nc *nats.Conn, stream, consumer string) (*puller, error) {
	p := &puller{nc: nc, next: "$JS.API.CONSUMER.MSG.NEXT." + stream + "." + consumer, inbox: nc.NewInbox() + ".",
		answers: make(chan *nats.Msg, durableBatchSize), closed: make(chan struct{})}
	var err error
	if p.sub, err = nc.Subscribe(p.inbox+"*", p.receive); err != nil {
		return nil, fmt.Errorf("pull from consumer %s of stream %s: %w", consumer, stream, err)
	}
	// Only what was asked for arrives, so the batch is the limit. One of its own the subscription would
	// keep by dropping messages, and a batch of large ones can exceed the default.
	if err := p.sub.SetPendingLimits(-1, -1); err != nil {
		p.close()
		return nil, fmt.Errorf("pull from consumer %s of stream %s: %w", consumer, stream, err)
	}
	return p, nil
}

// close ends the subscription. The consumer stays; what it has handed out and nobody acknowledged is
// delivered again.
func (p *puller) close() {
	_ = p.sub.Unsubscribe()
	close(p.closed)
}

// receive takes what comes to the inbox. What does not fit into answers waits in the subscription.
func (p *puller) receive(m *nats.Msg) {
	select {
	case p.answers <- m:
	case <-p.closed:
	}
}

// fetch returns what the consumer has to deliver, at most batch messages. It waits for the first one
// until shortly before the deadline that ctx must have: nats.ErrTimeout means that none came in time.
// It does not wait for the batch to fill up.
func (p *puller) fetch(ctx context.Context, batch int) ([]*nats.Msg, error) {
	// The previous fetch may have given up while its messages were on the way.
	if msgs := p.arrived(batch); len(msgs) > 0 {
		return msgs, nil
	}
	const noWait = true
	request, expires, err := p.request(ctx, batch, noWait)
	if err != nil {
		return nil, err
	}
	msgs := make([]*nats.Msg, 0, batch)
	for asked := 1; len(msgs) < batch; {
		var m *nats.Msg
		select {
		case m = <-p.answers:
		case <-ctx.Done():
			if len(msgs) > 0 {
				return msgs, nil
			}
			return nil, gaveUp(ctx.Err())
		}
		if !isStatus(m) {
			msgs = append(msgs, m)
			continue
		}
		if m.Subject != request {
			continue // the end of a request that an earlier fetch did not wait for
		}
		if len(msgs) > 0 {
			break // that was all there is
		}
		switch status := m.Header.Get("Status"); status {
		case statusNoMessages, statusTimeout:
			if !time.Now().Before(expires) {
				return nil, nats.ErrTimeout
			}
			if asked > 1 {
				continue // asking over and over would not bring a message any sooner
			}
			// Turned away before its time: other requests wait for what there is. One that waits with
			// them is answered only once it has been filled, so it asks for a single message.
			asked, batch = 2, 1
			if request, expires, err = p.request(ctx, batch, !noWait); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("the server refused to deliver: %s %s", status, m.Header.Get("Description"))
		}
	}
	return msgs, nil
}

// arrived returns the messages that are here already, at most batch of them.
func (p *puller) arrived(batch int) []*nats.Msg {
	var msgs []*nats.Msg
	for len(msgs) < batch {
		select {
		case m := <-p.answers:
			if !isStatus(m) {
				msgs = append(msgs, m)
			}
		default:
			return msgs
		}
	}
	return msgs
}

// request asks the consumer for messages. It returns the subject under which the server reports on the
// request and the time when the request expires: a little before ctx, so that the server does not
// deliver to a fetch that has just given up.
func (p *puller) request(ctx context.Context, batch int, noWait bool) (subject string, expires time.Time, err error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return "", time.Time{}, nats.ErrNoDeadlineContext
	}
	if err := ctx.Err(); err != nil {
		return "", time.Time{}, gaveUp(err)
	}
	now := time.Now()
	wait := deadline.Sub(now) * 9 / 10
	body, err := json.Marshal(pullRequest{Batch: batch, Expires: wait, NoWait: noWait})
	if err != nil {
		return "", time.Time{}, err
	}
	p.requests++
	subject = p.inbox + strconv.FormatUint(p.requests, 10)
	return subject, now.Add(wait), p.nc.PublishRequest(p.next, subject, body)
}

// gaveUp names the end of a context the way nats.go does: a deadline that has passed is a timeout.
func gaveUp(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return nats.ErrTimeout
	}
	return err
}

// isStatus tells a word of the server's about a request from a message of the stream. Each of them
// may carry a Status header and no data, but only a message of the stream says where it is to be
// acknowledged.
func isStatus(m *nats.Msg) bool { return m.Reply == "" }
