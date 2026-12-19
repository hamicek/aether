package identity

import (
	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/wire"
)

// StateJetStream is the JetStream of the runtime's state as nc reaches it. With an identity the state is
// in another account, which takes requests under a prefix.
func StateJetStream(nc *nats.Conn) (nats.JetStreamContext, error) {
	if Of(nc) == "" {
		return nc.JetStream()
	}
	return nc.JetStream(nats.APIPrefix(wire.StateAPI))
}
