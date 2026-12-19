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
	"strings"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/identity"
)

// defaultAPI is the prefix an account takes the requests of its own JetStream under.
const defaultAPI = "$JS.API."

// What the server says in the Status header when a request ends without a message.
const (
	statusNoMessages = "404"
	statusTimeout    = "408" // expired, or other requests of the consumer wait for what there is
)

// pullMaxBytes limits a batch in bytes. A server disconnects a client to which it has more to send than
// its max_pending, 64 MB by default, and what was on the way is then lost until it is delivered again.
const pullMaxBytes = 8 << 20

// pullSinglyMaxBytes limits the messages asked for at once when each is asked for on its own. How large
// they are is not known beforehand, so each counts for the largest there can be. Identities exist only on
// the embedded server, whose max_pending is the default.
const pullSinglyMaxBytes = 32 << 20

// pullOverhead is room for what the server counts into a message's size besides its headers and data:
// the subject and the ack subject.
const pullOverhead = 8 << 10

// pullMoreWait is how long a fetch that has a message already waits for more of them. A consumer at its
// limit of unacknowledged messages keeps a request to itself until it expires.
const pullMoreWait = 100 * time.Millisecond

// puller fetches the messages of one pull consumer. It is for one goroutine.
type puller struct {
	nc       *nats.Conn
	across   bool   // the stream is in another account; see fetchSingly
	next     string // where the consumer takes requests for messages
	inbox    string // the subject prefix of the answers, with the dot
	sub      *nats.Subscription
	answers  chan *nats.Msg // everything that came to the inbox, in order
	closed   chan struct{}
	requests uint64 // made so far; numbers the subject of each one's answers
}

// pullRequest is the body of a request for messages, as the JetStream API defines it.
type pullRequest struct {
	Batch    int           `json:"batch"`
	MaxBytes int           `json:"max_bytes"`
	Expires  time.Duration `json:"expires"`
	NoWait   bool          `json:"no_wait,omitempty"`
}

func newPuller(nc *nats.Conn, api, stream, consumer string) (*puller, error) {
	// Any thrall may publish into any inbox, and the name nats.go gives one can be computed from another.
	secret, err := identity.NewSecret()
	if err != nil {
		return nil, err
	}
	p := &puller{nc: nc, across: api != defaultAPI, next: api + "CONSUMER.MSG.NEXT." + stream + "." + consumer, inbox: nc.NewInbox() + "." + secret + ".",
		answers: make(chan *nats.Msg, durableBatchSize), closed: make(chan struct{})}
	if p.sub, err = nc.Subscribe(p.inbox+"*", p.receive); err != nil {
		return nil, fmt.Errorf("pull from consumer %s of stream %s: %w", consumer, stream, err)
	}
	// Only what was asked for arrives, so the requests are the limit. One of its own the subscription
	// would keep by dropping messages.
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
// It does not wait for the batch to fill up, and large messages come in batches of fewer.
func (p *puller) fetch(ctx context.Context, batch int) ([]*nats.Msg, error) {
	// The previous fetch may have given up while its messages were on the way.
	if msgs := p.arrived(batch); len(msgs) > 0 {
		return msgs, nil
	}
	if p.across {
		return p.fetchSingly(ctx, batch)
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
			break // that was all there is, or all that fits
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

// fetchSingly is fetch from a stream in another account: it asks for each message on its own. To the
// server an empty message is the end of an answer on its way between accounts, and a stored message may
// be empty. What comes after it in a batch would be lost until the consumer delivers it again, and each
// such loss counts as a failed delivery.
func (p *puller) fetchSingly(ctx context.Context, batch int) ([]*nats.Msg, error) {
	const noWait = true
	earlier := p.requests
	if _, _, err := p.request(ctx, 1, !noWait); err != nil {
		return nil, err
	}
	msgs := make([]*nats.Msg, 0, batch)
	window := max(1, pullSinglyMaxBytes/int(p.nc.MaxPayload()))
	more := true // until a request comes back without a message
	for unanswered := 1; unanswered > 0; {
		select {
		case m := <-p.answers:
			if isStatus(m) {
				if n, err := strconv.ParseUint(strings.TrimPrefix(m.Subject, p.inbox), 10, 64); err == nil && n <= earlier {
					continue // the end of a request that an earlier fetch did not wait for
				}
				unanswered--
				more = false
				if status := m.Header.Get("Status"); len(msgs) == 0 && status != statusNoMessages && status != statusTimeout {
					return nil, fmt.Errorf("the server refused to deliver: %s %s", status, m.Header.Get("Description"))
				}
				continue
			}
			unanswered--
			msgs = append(msgs, m)
		case <-ctx.Done():
			if len(msgs) > 0 {
				return msgs, nil
			}
			return nil, gaveUp(ctx.Err())
		}
		// Ask for more as the answers come, half a window at a time.
		if !more || unanswered > window/2 {
			continue
		}
		last, err := msgs[len(msgs)-1].Metadata()
		if err != nil {
			more = false
			continue
		}
		// The requests on the way have a claim on what the last message says is pending behind it.
		waiting := int(min(last.NumPending, uint64(batch)))
		soon, done := context.WithTimeout(ctx, pullMoreWait)
		for range min(window, batch-len(msgs), waiting) - unanswered {
			if _, _, err := p.request(soon, 1, noWait); err != nil {
				more = false // what has come is worth more than the reason there is no more
				break
			}
			unanswered++
		}
		done()
	}
	if len(msgs) == 0 {
		return nil, nats.ErrTimeout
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
	body, err := json.Marshal(pullRequest{Batch: batch, MaxBytes: p.maxBytes(), Expires: wait, NoWait: noWait})
	if err != nil {
		return "", time.Time{}, err
	}
	p.requests++
	subject = p.inbox + strconv.FormatUint(p.requests, 10)
	return subject, now.Add(wait), p.nc.PublishRequest(p.next, subject, body)
}

// maxBytes is the limit of a batch in bytes. A single message always fits, or it would never come.
func (p *puller) maxBytes() int { return max(pullMaxBytes, int(p.nc.MaxPayload())+pullOverhead) }

// gaveUp names the end of a context the way nats.go does: a deadline that has passed is a timeout.
func gaveUp(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return nats.ErrTimeout
	}
	return err
}

// isStatus tells a word of the server's about a request from a message of the stream. Each of them
// may carry a Status header and no data, but only a message of the stream says where it is to be
// acknowledged. Nobody but the server knows the inbox, so nobody else can send either.
func isStatus(m *nats.Msg) bool { return m.Reply == "" }
