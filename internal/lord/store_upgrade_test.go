package lord

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/lordlease"
	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/internal/wire"
	"github.com/hamicek/aether/sdk/go/thrall"
)

// A store_dir outlives the aether that wrote it, so an embedded NATS of a new version has to carry on
// with what an older one left on disk. testdata/stores holds such directories, each written by
// TestWriteStore (see testdata/stores/README.md).

const (
	storeApp  = "stored"
	storeName = "keeper"
	// storeAckWait is how soon a cast that was fetched and never acknowledged comes back.
	storeAckWait = time.Second
)

// storeNode runs the keeper, a durable thrall with an event log, over the store in dir.
type storeNode struct {
	t    *testing.T
	eth  *ether.Ether
	lord *Lord
	js   nats.JetStreamContext
	cli  *thrall.Client
	// leases is the sequence the bucket of the lord's leases had reached before this lord took one.
	leases uint64
}

func startStoreNode(t *testing.T, dir string) *storeNode {
	t.Helper()
	eth, err := ether.Start(context.Background(), ether.Config{Mode: "embedded", StoreDir: dir})
	if err != nil {
		t.Fatalf("ether.Start: %v", err)
	}
	t.Cleanup(eth.Stop)
	js, err := eth.Conn().JetStream()
	if err != nil {
		t.Fatalf("JetStream: %v", err)
	}
	var leases uint64
	if si, err := js.StreamInfo("KV_" + lordlease.Bucket); err == nil {
		leases = si.State.LastSeq
	} else if !errors.Is(err, nats.ErrStreamNotFound) {
		t.Fatalf("the bucket of leases: %v", err)
	}
	m := &Manifest{App: storeApp, Strategy: "one_for_one", Thralls: []ThrallSpec{{
		Name: storeName, Cmd: goIdentityProbe(t), Restart: "permanent",
		Durable: true, EventLog: true, EventLogUse: "rebuild",
	}}}
	m.applyDefaults()
	if err := m.validate(); err != nil {
		t.Fatalf("manifest: %v", err)
	}
	l := startLord(t, eth, m)
	waitReady(t, eth, storeName)
	return &storeNode{t: t, eth: eth, lord: l, js: js, cli: thrall.NewClient(eth.Conn(), storeApp), leases: leases}
}

func (n *storeNode) call(op string, payload, into any) {
	n.t.Helper()
	raw, err := n.cli.Call(storeName, op, payload, 5*time.Second)
	if err != nil {
		n.t.Fatalf("%s: %v", op, err)
	}
	if into == nil {
		return
	}
	if err := json.Unmarshal(raw, into); err != nil {
		n.t.Fatalf("%s answered %s: %v", op, raw, err)
	}
}

// waitForNotes waits until the keeper has handled the reports in want, in any order, and none else.
func (n *storeNode) waitForNotes(want ...string) {
	n.t.Helper()
	var notes []string
	slices.Sort(want)
	waitFor(n.t, 10*time.Second, "the keeper to handle the casts waiting for it", func() bool {
		n.call("notes", nil, &notes)
		return len(notes) >= len(want)
	})
	time.Sleep(2 * storeAckWait) // a cast handled once too often would come back by now
	n.call("notes", nil, &notes)
	slices.Sort(notes)
	if !slices.Equal(notes, want) {
		n.t.Errorf("the keeper handled %q, want %q", notes, want)
	}
}

// TestWriteStore writes the store TestStoreOfAnOlderVersion reads, with the NATS version this module
// embeds. It runs only when told where to: AETHER_WRITE_STORE is the directory to create.
func TestWriteStore(t *testing.T) {
	dir := os.Getenv("AETHER_WRITE_STORE")
	if dir == "" {
		t.Skip("AETHER_WRITE_STORE is not set")
	}
	n := startStoreNode(t, dir)
	stream := wire.Stream(storeApp, storeName)
	for _, event := range []string{"e1", "e2", "e3"} {
		n.call("append", event, nil)
	}
	n.call("kvput", "kept", nil)
	for _, handled := range []string{"one", "two", "three"} {
		if err := n.cli.Cast(storeName, "report", handled); err != nil {
			t.Fatal(err)
		}
	}
	n.waitForNotes("one", "two", "three")
	ci, err := n.js.ConsumerInfo(stream, storeName)
	if err != nil {
		t.Fatal(err)
	}
	ci.Config.AckWait = storeAckWait
	if _, err := n.js.UpdateConsumer(stream, &ci.Config); err != nil {
		t.Fatal(err)
	}

	// With the keeper gone two more casts arrive. One of them is fetched and never acknowledged, as if
	// its thrall had died over it.
	n.lord.Stop()
	for _, waiting := range []string{"four", "five"} {
		if err := n.cli.Cast(storeName, "report", waiting); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 5*time.Second, "both casts in the mailbox", func() bool {
		si, err := n.js.StreamInfo(stream)
		return err == nil && si.State.Msgs == 2
	})
	sub, err := n.js.PullSubscribe(wire.Cast(storeApp, storeName), storeName, nats.Bind(stream, storeName))
	if err != nil {
		t.Fatal(err)
	}
	if msgs, err := sub.Fetch(1, nats.MaxWait(2*time.Second)); err != nil || len(msgs) != 1 {
		t.Fatalf("fetch: %d casts (%v)", len(msgs), err)
	}

	// What these buckets hold is of no use to the next lord, and it names the machine this ran on.
	for _, bucket := range []string{registry.Bucket, lordlease.Bucket} {
		if err := n.js.PurgeStream("KV_" + bucket); err != nil {
			t.Fatal(err)
		}
	}
}

// TestStoreOfAnOlderVersion starts an application over the store an older NATS left behind: the
// casts still waiting are handled, each once and no handled one again, and the event log and the
// KV bucket hold what was put there. The epoch of the new lord is above that of any before it, or an
// orphan of an older one could pass for its thrall. Then the application goes on writing to the store.
func TestStoreOfAnOlderVersion(t *testing.T) {
	stores, err := filepath.Glob("testdata/stores/nats-*")
	if err != nil || len(stores) == 0 {
		t.Fatalf("no stores to read: %v", err)
	}
	for _, store := range stores {
		t.Run(filepath.Base(store), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "store")
			if err := os.CopyFS(dir, os.DirFS(store)); err != nil {
				t.Fatal(err)
			}
			n := startStoreNode(t, dir)
			n.waitForNotes("four", "five")

			leases, err := n.js.KeyValue(lordlease.Bucket)
			if err != nil {
				t.Fatalf("the bucket of leases: %v", err)
			}
			var lease struct {
				Epoch uint64 `json:"epoch"`
			}
			if e, err := leases.Get(storeApp); err != nil {
				t.Errorf("the lease of the lord: %v", err)
			} else if err := json.Unmarshal(e.Value(), &lease); err != nil {
				t.Errorf("the lease of the lord %s: %v", e.Value(), err)
			}
			if n.leases == 0 || lease.Epoch <= n.leases {
				t.Errorf("the lord has epoch %d over a store whose leases reached %d, want a higher one", lease.Epoch, n.leases)
			}

			var events int
			if n.call("replay", nil, &events); events != 3 {
				t.Errorf("the event log holds %d events, want 3", events)
			}
			own, err := n.js.KeyValue("own")
			if err != nil {
				t.Fatalf("the KV bucket: %v", err)
			}
			if e, err := own.Get("k"); err != nil || string(e.Value()) != `"kept"` {
				t.Errorf("the KV bucket holds %v (%v), want the value put there", e, err)
			}

			n.call("append", "e4", nil)
			if n.call("replay", nil, &events); events != 4 {
				t.Errorf("the event log holds %d events after one more, want 4", events)
			}
			if err := n.cli.Cast(storeName, "report", "six"); err != nil {
				t.Fatal(err)
			}
			n.waitForNotes("four", "five", "six")
			si, err := n.js.StreamInfo(wire.Stream(storeApp, storeName))
			if err != nil || si.State.Msgs != 0 {
				t.Errorf("the mailbox after all casts: %+v (%v), want it empty", si, err)
			}
		})
	}
}
