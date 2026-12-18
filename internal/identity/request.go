package identity

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/wire"
)

// Request sends a request over nc and waits for the reply, as nc.Request does. Every thrall may publish
// into every inbox, since anybody may have called it, so what keeps a thrall from answering a question
// put to another one is that it cannot know where the answer is expected. nc.Request does not give
// that: it uses one inbox for all requests of a connection and tells them apart by numbers that can be
// computed from any one of them. With an identity each request therefore gets an inbox of its own, with
// an unguessable name.
func Request(nc *nats.Conn, subject string, data []byte, timeout time.Duration) (*nats.Msg, error) {
	caller := Of(nc)
	if caller == "" {
		return nc.Request(subject, data, timeout)
	}
	var secret [16]byte
	if _, err := rand.Read(secret[:]); err != nil {
		return nil, fmt.Errorf("inbox: %w", err)
	}
	inbox := wire.IdentityInbox(caller) + "." + hex.EncodeToString(secret[:])
	sub, err := nc.SubscribeSync(inbox)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sub.Unsubscribe() }()
	if err := nc.PublishRequest(subject, inbox, data); err != nil {
		return nil, err
	}
	return sub.NextMsg(timeout)
}
