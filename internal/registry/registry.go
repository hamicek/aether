// Package registry holds a name -> state map in a NATS KV bucket ("aether_registry").
// Deliberately KV, not an in-memory map - it works the same in embedded and external
// mode and in a cluster it is visible across nodes (even for `aether ps` from another process).
package registry

import (
	"encoding/json"
	"errors"
	"sort"
	"strings"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/identity"
)

// Bucket is the name of the registry KV bucket.
const Bucket = "aether_registry"

// Entry = a record for a single thrall. Beyond liveness (pid/node/status), it carries the thrall's
// self-description: the operations it answers and its self-declared version (from the heartbeat),
// the reason of its most recent failure, and the deployment metadata the operator declared in the
// manifest. The descriptive fields are optional so a thrall that reports nothing keeps a minimal
// record and the KV JSON stays readable.
type Entry struct {
	PID       int    `json:"pid"`
	Node      string `json:"node"`
	Status    string `json:"status"` // starting | ready | down | stale
	UpdatedMs int64  `json:"updated_ms"`

	Version         string   `json:"version,omitempty"`
	ExpectedVersion string   `json:"expected_version,omitempty"`
	CallOps         []string `json:"call_ops,omitempty"`
	CastOps         []string `json:"cast_ops,omitempty"`
	LastError       string   `json:"last_error,omitempty"`
	LastErrorMs     int64    `json:"last_error_ms,omitempty"`
	// Concurrency is how many handlers the thrall runs at once, as it reports itself; absent for a
	// serialized thrall (see wire.ThrallDescribe).
	Concurrency int               `json:"concurrency,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`

	// The bounded mailbox as of the thrall's last heartbeat (see wire.HeartbeatMetrics): its depth
	// read against its message limit, and the cumulative counts of calls refused as overloaded,
	// casts dropped, messages the NATS library discarded and durable casts given up as poison.
	// MailboxMax is absent for a thrall whose SDK predates the bound, which a reader must tell apart
	// from a bound: such a thrall's depth has no limit to be read against.
	MailboxDepth     int    `json:"mailbox_depth,omitempty"`
	MailboxMax       int    `json:"mailbox_max,omitempty"`
	OverloadedTotal  uint64 `json:"overloaded_total,omitempty"`
	DroppedTotal     uint64 `json:"dropped_total,omitempty"`
	NatsDroppedTotal uint64 `json:"nats_dropped_total,omitempty"`
	PoisonTotal      uint64 `json:"poison_total,omitempty"`

	// Durable marks a thrall with a durable mailbox (durable = true in the manifest). The three counts
	// after it are its JetStream consumer as the lord last sampled it: the casts waiting in the
	// stream, the casts delivered and not yet acknowledged, and how many of those were delivered more
	// than once. They read zero until the lord's first sample after the thrall created its consumer.
	Durable            bool   `json:"durable,omitempty"`
	DurableBacklog     uint64 `json:"durable_backlog,omitempty"`
	DurableAckPending  int    `json:"durable_ack_pending,omitempty"`
	DurableRedelivered int    `json:"durable_redelivered,omitempty"`
}

// NamedEntry = an Entry together with its key (the thrall's name) - for listing.
type NamedEntry struct {
	Name string
	Entry
}

// Registry wraps the registry KV bucket.
type Registry struct {
	js nats.JetStreamContext
	kv nats.KeyValue
}

// Open creates/opens the registry KV bucket over the given NATS connection.
func Open(nc *nats.Conn) (*Registry, error) {
	js, err := identity.StateJetStream(nc)
	if err != nil {
		return nil, err
	}
	kv, err := js.KeyValue(Bucket)
	if err != nil {
		kv, err = js.CreateKeyValue(&nats.KeyValueConfig{Bucket: Bucket})
		if err != nil {
			return nil, err
		}
	}
	return &Registry{js: js, kv: kv}, nil
}

// Set writes/updates a thrall's state.
func (r *Registry) Set(name string, e Entry) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	_, err = r.kv.Put(name, data)
	return err
}

// Get reads a thrall's state; ok=false if the key does not exist.
func (r *Registry) Get(name string) (Entry, bool, error) {
	kve, err := r.kv.Get(name)
	if errors.Is(err, nats.ErrKeyNotFound) {
		return Entry{}, false, nil
	}
	if err != nil {
		return Entry{}, false, err
	}
	var e Entry
	if err := json.Unmarshal(kve.Value(), &e); err != nil {
		return Entry{}, false, err
	}
	return e, true, nil
}

// List returns all registry records.
//
// The keys come from the subjects the bucket's stream holds, not from KV Keys. Keys reads them
// through an ordered consumer, and the least-privilege operator role may not create a consumer (a
// push consumer would deliver around its publish permissions), so for `aether ps` Keys would be
// refused and wait out the JetStream timeout. A key whose last message is a delete or purge marker
// is still a subject of the stream; Get reports it missing and it is skipped below.
func (r *Registry) List() ([]NamedEntry, error) {
	keys, err := r.keys()
	if err != nil {
		return nil, err
	}
	out := make([]NamedEntry, 0, len(keys))
	for _, k := range keys {
		e, ok, err := r.Get(k)
		if err != nil || !ok {
			continue
		}
		out = append(out, NamedEntry{Name: k, Entry: e})
	}
	return out, nil
}

// keys returns, in sorted order, the key of every subject the bucket's stream holds a message on.
// StreamInfo pages through the subjects itself, so a large registry is listed whole.
func (r *Registry) keys() ([]string, error) {
	prefix := "$KV." + Bucket + "."
	info, err := r.js.StreamInfo("KV_"+Bucket, &nats.StreamInfoRequest{SubjectsFilter: prefix + ">"})
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(info.State.Subjects))
	for subject := range info.State.Subjects {
		keys = append(keys, strings.TrimPrefix(subject, prefix))
	}
	sort.Strings(keys)
	return keys, nil
}
