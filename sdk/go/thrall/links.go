package thrall

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/identity"
)

// links are the connections of a thrall. Without identities all of them are one. With identities the
// calls, the streams of the runtime and the JetStream of the app are in accounts of their own, and a
// connection belongs to one account.
type links struct {
	bus     *nats.Conn // calls, casts, heartbeats
	storage *nats.Conn // the thrall's mailbox and event log, to read from; nil when it may read neither
	app     *nats.Conn // what Ctx.NATS is: the JetStream of the app with the kv grant, else the bus

	ending *atomic.Bool // set once the thrall itself closes them
}

// busOfConn finds the bus for the connection to the JetStream of the app, the one a thrall gets as Ctx.NATS
// and may hand to NewClient. An entry goes when the connection closes.
var busOfConn sync.Map // *nats.Conn -> *nats.Conn

func busOf(nc *nats.Conn) *nats.Conn {
	if bus, ok := busOfConn.Load(nc); ok {
		return bus.(*nats.Conn)
	}
	return nc
}

func oneLink(nc *nats.Conn) links {
	return links{bus: nc, storage: nc, app: nc, ending: new(atomic.Bool)}
}

// connect opens the connections of the thrall name: its name plus, when the lord injected them, the TLS
// CA and nkey seed for a secured bus or the keys of its identity. Absent env = no option, so a thrall on
// an unsecured bus connects exactly as before.
//
// The client library reports a subscription that fell behind its pending limit (and
// started dropping messages) once per episode; it is logged here. How many messages it
// dropped is in the heartbeat's nats_dropped_total. Other asynchronous errors are left
// unreported, as they always were.
func connect(url, name string, log *slog.Logger) (links, error) {
	opts := []nats.Option{nats.Name(name), nats.ErrorHandler(func(_ *nats.Conn, sub *nats.Subscription, err error) {
		if errors.Is(err, nats.ErrSlowConsumer) && sub != nil {
			log.Warn("nats client dropping messages: the subscription is past its pending limit", slog.String("subject", sub.Subject))
		}
	})}
	if ca := os.Getenv("AETHER_NATS_CA"); ca != "" {
		opts = append(opts, nats.RootCAs(ca))
	}
	own, err := identity.FromEnv()
	if err != nil {
		return links{}, err
	}
	if own != nil {
		if injected := os.Getenv("AETHER_NAME"); name != injected {
			return links{}, fmt.Errorf("the thrall calls itself %q but the lord gave it the identity of %q", name, injected)
		}
		return connectAs(url, own, opts, log)
	}
	if seed := os.Getenv("AETHER_NATS_NKEY_SEED"); seed != "" {
		opt, err := nats.NkeyOptionFromSeed(seed)
		if err != nil {
			return links{}, fmt.Errorf("nkey seed %q: %w", seed, err)
		}
		opts = append(opts, opt)
	}
	nc, err := nats.Connect(url, opts...)
	if err != nil {
		return links{}, err
	}
	return oneLink(nc), nil
}

// connectAs opens a connection for each key of the identity.
//
// The thrall ends when one of them other than the bus is closed for good. The bus says so by itself: the
// heartbeats stop and the lord restarts the thrall. Without its streams or the JetStream of the app the
// thrall would look healthy and do nothing.
func connectAs(url string, own *identity.Credentials, opts []nats.Option, log *slog.Logger) (l links, err error) {
	l.ending = new(atomic.Bool)
	defer func() {
		if err != nil {
			l.abandon()
		}
	}()
	open := func(credentials ...nats.Option) (*nats.Conn, error) {
		return nats.Connect(url, slices.Concat(opts, credentials)...)
	}
	ending := l.ending
	exitWhenLost := func(to string) nats.Option {
		return nats.ClosedHandler(func(nc *nats.Conn) {
			busOfConn.Delete(nc)
			if !ending.Load() {
				log.Error("connection closed for good - self-terminating for restart", slog.String("to", to), slog.Any("err", nc.LastError()))
				exitProcess(1)
			}
		})
	}
	if l.bus, err = open(own.Bus...); err != nil {
		return l, err
	}
	l.app = l.bus
	if own.Storage != nil {
		if l.storage, err = open(append(own.Storage, exitWhenLost("the thrall's streams"))...); err != nil {
			return l, fmt.Errorf("connection to the thrall's streams: %w", err)
		}
	}
	if own.KV != nil {
		if l.app, err = open(append(own.KV, exitWhenLost("the JetStream of the app"))...); err != nil {
			return l, fmt.Errorf("connection to the JetStream of the app: %w", err)
		}
		busOfConn.Store(l.app, l.bus)
	}
	return l, nil
}

func (l links) each(do func(*nats.Conn)) {
	if l.storage != nil && l.storage != l.bus {
		do(l.storage)
	}
	if l.app != nil && l.app != l.bus {
		do(l.app)
	}
	if l.bus != nil {
		do(l.bus)
	}
}

func (l links) abandon() {
	l.ending.Store(true)
	l.each((*nats.Conn).Close)
}

// close ends the thrall's connections after a drain. nats.Conn.Drain only starts the drain and
// returns, and the process exits right after Start does, so the replies of the handlers that were
// just waited for are flushed first: otherwise the last answer of a drained thrall can be lost
// with the process.
func (l links) close() error {
	l.ending.Store(true)
	var errs []error
	l.each(func(nc *nats.Conn) {
		_ = nc.FlushTimeout(drainFlushTimeout)
		errs = append(errs, nc.Drain())
	})
	return errors.Join(errs...)
}

// conns are the connections of the thrall c belongs to. A Ctx put together by hand has the one it was
// given.
func (c *Ctx) conns() links {
	if c.links.bus == nil {
		return oneLink(c.NATS)
	}
	return c.links
}
