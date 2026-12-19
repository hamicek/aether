package ether

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// TestBurstOfCastsIsStoredWhole sends casts much faster than a stream stores them. Nobody would tell
// the sender of a plain cast that the server had dropped it, so the server must drop none.
func TestBurstOfCastsIsStoredWhole(t *testing.T) {
	const senders, each = 4, 200_000
	eth, err := Start(context.Background(), Config{Mode: "embedded", StoreDir: t.TempDir()})
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	defer eth.Stop()
	js, err := eth.Conn().JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	addDurableStream(t, js)

	var sending sync.WaitGroup
	for range senders {
		sending.Add(1)
		go func() {
			defer sending.Done()
			nc, err := nats.Connect(eth.URL())
			if err != nil {
				t.Errorf("connect: %v", err)
				return
			}
			defer nc.Close()
			for range each {
				if err := nc.Publish(persistSubject, []byte("cast")); err != nil {
					t.Errorf("publish: %v", err)
					return
				}
			}
			if err := nc.FlushTimeout(30 * time.Second); err != nil {
				t.Errorf("flush: %v", err)
			}
		}()
	}
	sending.Wait()

	// The server has all of them, what is left to do is to store them.
	stored := streamMsgs(t, js)
	for deadline := time.Now().Add(30 * time.Second); stored < senders*each && time.Now().Before(deadline); {
		time.Sleep(100 * time.Millisecond)
		stored = streamMsgs(t, js)
	}
	if stored != senders*each {
		t.Errorf("the mailbox stored %d of %d casts", stored, senders*each)
	}
}
