package identity

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/wire"
)

// noResponders is the status the server answers with when nobody is subscribed to a request's subject.
const noResponders = "503"

// Request sends a request over nc and waits for the reply, as nc.Request does. Every thrall may publish
// into every inbox, since anybody may have called it, so what keeps a thrall from answering a question
// put to another one is that it cannot know where the answer is expected. nc.Request does not give
// that: it tells the replies of a connection apart by numbers that can be computed from any one of
// them. With an identity the name under which a reply is expected is therefore a secret of its own for
// each request.
func Request(nc *nats.Conn, subject string, data []byte, timeout time.Duration) (*nats.Msg, error) {
	caller := Of(nc)
	if caller == "" {
		return nc.Request(subject, data, timeout)
	}
	r, err := repliesOf(nc, caller)
	if err != nil {
		return nil, err
	}
	secret, err := NewSecret()
	if err != nil {
		return nil, err
	}
	reply := r.expect(secret)
	defer r.forget(secret)
	if err := nc.PublishRequest(subject, r.inbox+secret, data); err != nil {
		return nil, err
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case msg := <-reply:
		if len(msg.Data) == 0 && msg.Header.Get("Status") == noResponders {
			return nil, nats.ErrNoResponders
		}
		return msg, nil
	case <-r.closed:
		return nil, nats.ErrConnectionClosed
	case <-timer.C:
		return nil, nats.ErrTimeout
	}
}

// NewSecret returns 128 random bits as a subject token, for an inbox that nobody is to guess.
func NewSecret() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("identity: name of an inbox: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// replies hands the replies that arrive on one connection to the requests waiting for them. They share
// a subscription, because one for each request would double the time a call takes.
type replies struct {
	start  sync.Once
	err    error         // why the subscription failed; set by start
	inbox  string        // the subject prefix of all of them, with the dot
	closed chan struct{} // closed with the subscription, that is, with the connection

	mu      sync.Mutex
	waiting map[string]chan *nats.Msg // by secret
}

// connections holds the replies of every open connection with an identity.
var connections sync.Map // *nats.Conn -> *replies

func repliesOf(nc *nats.Conn, caller string) (*replies, error) {
	found, ok := connections.Load(nc)
	if !ok {
		found, _ = connections.LoadOrStore(nc, &replies{closed: make(chan struct{}), waiting: map[string]chan *nats.Msg{}})
	}
	r := found.(*replies)
	r.start.Do(func() {
		if r.err = r.subscribe(nc, caller); r.err != nil {
			connections.Delete(nc) // the next request tries again
		}
	})
	return r, r.err
}

func (r *replies) subscribe(nc *nats.Conn, caller string) error {
	secret, err := NewSecret()
	if err != nil {
		return err
	}
	r.inbox = wire.IdentityInbox(caller) + "." + secret + "."
	sub, err := nc.Subscribe(r.inbox+"*", r.receive)
	if err != nil {
		return err
	}
	sub.SetClosedHandler(func(string) {
		connections.Delete(nc)
		close(r.closed)
	})
	return nil
}

func (r *replies) expect(secret string) <-chan *nats.Msg {
	reply := make(chan *nats.Msg, 1)
	r.mu.Lock()
	r.waiting[secret] = reply
	r.mu.Unlock()
	return reply
}

func (r *replies) forget(secret string) {
	r.mu.Lock()
	delete(r.waiting, secret)
	r.mu.Unlock()
}

// receive passes a reply on. Only the first one to a request counts; one that nobody waits for any
// more is dropped.
func (r *replies) receive(msg *nats.Msg) {
	secret := strings.TrimPrefix(msg.Subject, r.inbox)
	r.mu.Lock()
	reply := r.waiting[secret]
	delete(r.waiting, secret)
	r.mu.Unlock()
	if reply != nil {
		reply <- msg
	}
}
