package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/natstest"
	"github.com/hamicek/aether/internal/wire"
)

// TestCallWaitsForTheTarget: with --wait the CLI calls a thrall that comes up on the bus two seconds
// later, says once that it is waiting, and prints the reply; without it the same call fails at once
// with no responders, as it always did.
func TestCallWaitsForTheTarget(t *testing.T) {
	sec := natstest.SecuredServer(t)
	nc, err := dial(endpoint{URL: sec.URL, CA: sec.CAFile, NkeySeed: sec.SeedFile})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(nc.Close)
	args := []string{"call", "--url", sec.URL, "--ca", sec.CAFile, "--nkey", sec.SeedFile, "--app", "demo"}

	run := runCLI(t, append(args, "worker", "get")...)
	if run.code == 0 || !strings.Contains(run.stderr, nats.ErrNoResponders.Error()) {
		t.Fatalf("a call to a thrall that is not up: exit %d, stderr %q, want no responders", run.code, run.stderr)
	}
	if run.elapsed >= time.Second {
		t.Fatalf("a call without --wait took %v to fail", run.elapsed)
	}

	// Two seconds: the CLI process has to start and connect over TLS before it can find nobody
	// there and say it waits, also on a slow CI runner.
	comesUp := time.AfterFunc(2*time.Second, func() {
		_, err := nc.Subscribe(wire.Call("demo", "worker"), func(m *nats.Msg) {
			var req wire.Envelope
			if json.Unmarshal(m.Data, &req) != nil {
				return
			}
			reply, _ := json.Marshal(wire.Envelope{V: 1, ID: req.ID, Trace: req.Trace, Kind: wire.KindReply,
				Status: wire.StatusOK, Payload: json.RawMessage(`{"counter":3}`)})
			_ = m.Respond(reply)
		})
		if err != nil {
			t.Errorf("subscribe: %v", err)
		}
	})
	t.Cleanup(func() { comesUp.Stop() })

	run = runCLI(t, append(args, "--wait", "5s", "worker", "get")...)
	if run.code != 0 {
		t.Fatalf("exit status %d; stdout %q, stderr %q", run.code, run.stdout, run.stderr)
	}
	if run.stdout != "{\"counter\":3}\n" {
		t.Errorf("stdout %q, want the reply payload", run.stdout)
	}
	if run.stderr != "waiting for worker to come up...\n" {
		t.Errorf("stderr %q, want one line saying the call waits for worker", run.stderr)
	}
}
