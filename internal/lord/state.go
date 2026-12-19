package lord

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/hamicek/aether/internal/wire"
)

// With identities on the streams are out of the thralls' reach (see accounts in internal/ether), so the
// lord does for them what they otherwise do themselves.

// handOverMailbox lets the casts to a durable thrall through to its mailbox and creates the consumer the
// thrall reads it with. The thrall may not: a consumer can be told to deliver anywhere in the account of
// its stream, over the leases for instance.
func (l *Lord) handOverMailbox(ch *child) error {
	ids := l.ether.Identities()
	if ids == nil || !ch.spec.Durable {
		return nil
	}
	js, err := l.ether.State().JetStream()
	if err != nil {
		return err
	}
	stream := wire.Stream(l.manifest.App, ch.spec.Name)
	// One that is there keeps its settings, as it does when the SDK creates it.
	if _, err := js.ConsumerInfo(stream, ch.spec.Name); errors.Is(err, nats.ErrConsumerNotFound) {
		_, err = js.AddConsumer(stream, &nats.ConsumerConfig{
			Durable:       ch.spec.Name,
			FilterSubject: l.castSubject(ch.spec.Name),
			DeliverPolicy: nats.DeliverAllPolicy,
			AckPolicy:     nats.AckExplicitPolicy,
			AckWait:       wire.MailboxAckWait,
			MaxAckPending: wire.MailboxMaxAckPending,
		})
		if err != nil {
			return fmt.Errorf("consumer of the durable mailbox %q: %w", stream, err)
		}
	} else if err != nil {
		return fmt.Errorf("consumer of the durable mailbox %q: %w", stream, err)
	}
	return ids.OpenMailbox(ch.spec.Name)
}

// takeStock looks over the streams earlier runs have left in the state.
//
// It lets casts through to every durable mailbox among them. Its thrall may be one that another starts
// later on, and a cast that comes before it is stored, as it is without identities.
//
// What the app has stored there itself, in a run without identities, is out of its reach now: the kv grant
// leads to another account. The app would only find its buckets empty, so the lord says why.
func (l *Lord) takeStock() error {
	ids := l.ether.Identities()
	if ids == nil {
		return nil
	}
	js, err := jetstream.New(l.ether.State())
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), findStreamTimeout)
	defer cancel()
	streams := js.ListStreams(ctx)
	var ofTheApp []string
	for si := range streams.Info() {
		if !runtimeStream(si.Config.Name) {
			ofTheApp = append(ofTheApp, si.Config.Name)
			continue
		}
		if len(si.Config.Subjects) != 1 {
			continue
		}
		if name, ok := wire.MailboxOwner(l.manifest.App, si.Config.Subjects[0]); ok {
			if err := ids.OpenMailbox(name); err != nil {
				return err
			}
		}
	}
	if err := streams.Err(); err != nil {
		return fmt.Errorf("list the streams of earlier runs: %w", err)
	}
	if len(ofTheApp) > 0 {
		l.log.Warn("streams of the app from a run without identities are out of its reach: with identities on, the kv grant leads to a JetStream of its own. "+
			"Nothing is deleted, they are there again once identities are off", slog.Any("streams", ofTheApp))
	}
	return nil
}

// runtimeStream reports whether a stream of the state has a name the runtime gives to its own: mailboxes
// and event logs are aether_<app>_<thrall>, the buckets KV_aether_<what>.
func runtimeStream(name string) bool {
	return strings.HasPrefix(strings.TrimPrefix(name, "KV_"), "aether_")
}

// readsLogDirectly reports whether the thrall replays its event log by direct reads, which the stream has
// to allow. Otherwise it replays it through a consumer of its own.
func (l *Lord) readsLogDirectly(spec ThrallSpec) bool {
	return l.ether.Identities() != nil && spec.EventLogUse == "rebuild"
}

// allowDirectRead turns direct reads on for an event log that was created without them, in a run without
// identities or by an older aether. Nothing about the events changes.
func (l *Lord) allowDirectRead(desired *nats.StreamConfig, found *foundStream) error {
	if !desired.AllowDirect || found.AllowDirect {
		return nil
	}
	js, err := l.ether.State().JetStream()
	if err != nil {
		return err
	}
	changed := found.StreamConfig
	changed.AllowDirect = true
	if _, err := js.UpdateStream(&changed); err != nil {
		return fmt.Errorf("allow direct reads of event log %q: %w", desired.Name, err)
	}
	l.log.Info("event log opened to direct reads", slog.String("stream", desired.Name))
	return nil
}
