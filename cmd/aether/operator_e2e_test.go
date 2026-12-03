package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/fleet"
	"github.com/hamicek/aether/internal/natstest"
	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/internal/wire"
)

// operatorLimit is how long a CLI command run as the operator may take. A JetStream request the
// permissions refuse gets no reply, so a command that made one would wait out the JetStream MaxWait
// (5s by default) before failing: a command that finishes well under it made none.
const operatorLimit = 2 * time.Second

// roleBus is an embedded bus secured with the three role identities, started the way `aether up`
// starts it for a [nats.security] manifest in the least-privilege tier.
type roleBus struct {
	lord        *nats.Conn // the lord's own connection, with full rights
	operatorCLI []string   // --url, --ca and --nkey of the operator identity, as .aether-endpoint carries it
}

func startRoleBus(t *testing.T) roleBus {
	t.Helper()
	certFile, keyFile, caFile, lordSeed, thrallSeed, operatorSeed := natstest.RoleFiles(t)
	cfg := ether.Config{
		Mode:     "embedded",
		StoreDir: t.TempDir(),
		Security: &ether.Security{
			Listen: fmt.Sprintf("127.0.0.1:%d", freePort(t)), TLSCert: certFile, TLSKey: keyFile, CA: caFile,
			LordNkey: lordSeed, ThrallNkey: thrallSeed, OperatorNkey: operatorSeed,
		},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("bus config: %v", err)
	}
	eth, err := ether.Start(context.Background(), cfg, ether.WithApp("demo"))
	if err != nil {
		t.Fatalf("start the secured bus: %v", err)
	}
	t.Cleanup(eth.Stop)
	ca, seed := cfg.ClientCredentials(ether.RoleOperator)
	return roleBus{lord: eth.Conn(), operatorCLI: []string{"--url", eth.URL(), "--ca", ca, "--nkey", seed}}
}

// freePort returns a loopback port nothing listens on, for the bus's listen address.
func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("free port: %v", err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

// TestCLIWorksAsOperator runs every operator command of the CLI with the operator identity against a
// bus with the three roles, as `aether up` hands it to the CLI through .aether-endpoint. The lord
// identity stands in for the runtime: it writes the registry, answers the call, receives the cast and
// publishes a lifecycle event and a fleet health summary. Each command must succeed with the right
// output, report no permission violation and finish within operatorLimit, which proves the
// permissions refused it no JetStream request on the way.
func TestCLIWorksAsOperator(t *testing.T) {
	bus := startRoleBus(t)
	const app, name = "demo", "worker"

	reg, err := registry.Open(bus.lord)
	if err != nil {
		t.Fatalf("lord registry: %v", err)
	}
	for thrall, entry := range map[string]registry.Entry{
		name: {PID: 4242, Node: "node-1", Status: "ready", Version: "1.4.0", CallOps: []string{"get"},
			CastOps: []string{"inc"}, UpdatedMs: time.Now().UnixMilli()},
		"other": {PID: 4343, Node: "node-1", Status: "starting", UpdatedMs: time.Now().UnixMilli()},
	} {
		if err := reg.Set(thrall, entry); err != nil {
			t.Fatalf("lord registry set %q: %v", thrall, err)
		}
	}
	reply, err := json.Marshal(wire.Envelope{V: 1, Kind: wire.KindReply, Status: wire.StatusOK, Payload: json.RawMessage(`{"n":3}`)})
	if err != nil {
		t.Fatalf("encode reply: %v", err)
	}
	if _, err := bus.lord.Subscribe(wire.Call(app, name), func(m *nats.Msg) { _ = m.Respond(reply) }); err != nil {
		t.Fatalf("lord subscribe call: %v", err)
	}
	casts, err := bus.lord.SubscribeSync(wire.Cast(app, name))
	if err != nil {
		t.Fatalf("lord subscribe cast: %v", err)
	}
	if err := bus.lord.Flush(); err != nil {
		t.Fatalf("lord flush: %v", err)
	}

	// run runs one CLI command with the operator identity and checks it succeeded in time.
	run := func(t *testing.T, args ...string) cliRun {
		t.Helper()
		command := append([]string{args[0]}, bus.operatorCLI...)
		r := runCLI(t, append(command, args[1:]...)...)
		if r.code != 0 {
			t.Fatalf("aether %v: exit status %d; stdout %q, stderr %q", args, r.code, r.stdout, r.stderr)
		}
		if r.elapsed >= operatorLimit {
			t.Errorf("aether %v took %v, want under %v", args, r.elapsed, operatorLimit)
		}
		// nats.go reports a refused publish on stderr when the client sets no error handler of
		// its own, as the CLI does not.
		if r.stderr != "" {
			t.Errorf("aether %v wrote to stderr: %q", args, r.stderr)
		}
		return r
	}

	t.Run("ps", func(t *testing.T) {
		r := run(t, "ps")
		for _, want := range []string{"worker         4242     ready", "other          4343     starting"} {
			if !strings.Contains(r.stdout, want) {
				t.Errorf("ps output lacks %q:\n%s", want, r.stdout)
			}
		}
	})

	t.Run("describe", func(t *testing.T) {
		r := run(t, "describe", name)
		for _, want := range []string{"pid          4242", "version      1.4.0", "call ops     get", "cast ops     inc"} {
			if !strings.Contains(r.stdout, want) {
				t.Errorf("describe output lacks %q:\n%s", want, r.stdout)
			}
		}
	})

	t.Run("fleet", func(t *testing.T) {
		// Fleet health is fire-and-forget, so the lord publishes its summary while the command
		// listens, as a lord does every interval.
		summary, err := json.Marshal(fleet.Health{App: app, LordID: "node-1-7", IntervalMs: 1000, TS: time.Now().UnixMilli(),
			Thralls: []fleet.ThrallHealth{{Name: name, Status: "ready", Version: "1.4.0"}}})
		if err != nil {
			t.Fatalf("encode fleet health: %v", err)
		}
		stop := make(chan struct{})
		published := make(chan struct{})
		go func() {
			defer close(published)
			tick := time.NewTicker(50 * time.Millisecond)
			defer tick.Stop()
			for {
				_ = bus.lord.Publish(wire.FleetHealth(app, "node-1-7"), summary)
				select {
				case <-stop:
					return
				case <-tick.C:
				}
			}
		}()
		r := run(t, "fleet", "--for", "500ms")
		close(stop)
		<-published
		for _, want := range []string{"demo             node-1-7                 live   1 (1 ready)", "    worker         ready      1.4.0"} {
			if !strings.Contains(r.stdout, want) {
				t.Errorf("fleet output lacks %q:\n%s", want, r.stdout)
			}
		}
	})

	t.Run("events", func(t *testing.T) {
		// events runs until it is interrupted, so it is started, shown an event and stopped.
		cmd := exec.Command(os.Args[0], append([]string{"events"}, bus.operatorCLI...)...)
		cmd.Dir = t.TempDir()
		cmd.Env = append(os.Environ(), runAsCLI+"=1")
		out := &output{}
		cmd.Stdout, cmd.Stderr = out, out
		started := time.Now()
		if err := cmd.Start(); err != nil {
			t.Fatalf("start aether events: %v", err)
		}
		// The process is waited on once, from here, so that the cleanup can reap one a failed run left
		// running without a second Wait racing this one: after Kill it waits for the exit, and with it
		// for the goroutine copying the output, so neither outlives the test.
		exited := make(chan struct{})
		var waitErr error
		go func() {
			waitErr = cmd.Wait()
			close(exited)
		}()
		t.Cleanup(func() {
			_ = cmd.Process.Kill() // refused harmlessly when the process has already exited
			<-exited
		})

		event, err := json.Marshal(map[string]any{"v": 1, "kind": "event", "event": "started", "name": name, "pid": 4242,
			"ts": time.Now().UnixMilli()})
		if err != nil {
			t.Fatalf("encode event: %v", err)
		}
		// The command announces itself before its subscription reaches the server, so the lord
		// publishes until the event shows up.
		const want = "started     worker       pid=4242"
		for !strings.Contains(out.String(), want) {
			if time.Since(started) >= operatorLimit {
				t.Fatalf("events printed no %q within %v:\n%s", want, operatorLimit, out)
			}
			if err := bus.lord.Publish(wire.Events, event); err != nil {
				t.Fatalf("lord publish event: %v", err)
			}
			time.Sleep(20 * time.Millisecond)
		}

		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatalf("SIGTERM: %v", err)
		}
		select {
		case <-exited:
		case <-time.After(30 * time.Second):
			t.Fatalf("events did not exit after SIGTERM:\n%s", out)
		}
		var exit *exec.ExitError
		if waitErr != nil && !errors.As(waitErr, &exit) {
			t.Fatalf("wait for events: %v", waitErr)
		}
		if code := cmd.ProcessState.ExitCode(); code != 0 {
			t.Errorf("events exit status after SIGTERM = %d, want 0:\n%s", code, out)
		}
		if strings.Contains(out.String(), "Permissions Violation") {
			t.Errorf("events was refused a publish:\n%s", out)
		}
	})

	t.Run("cast", func(t *testing.T) {
		r := run(t, "cast", "--app", app, name, "inc", `{"n":1}`)
		if !strings.Contains(r.stdout, "cast worker inc sent") {
			t.Errorf("cast output does not report the cast sent: %q", r.stdout)
		}
		msg, err := casts.NextMsg(operatorLimit)
		if err != nil {
			t.Fatalf("the cast did not arrive: %v", err)
		}
		var env wire.Envelope
		if err := json.Unmarshal(msg.Data, &env); err != nil || env.Op != "inc" || string(env.Payload) != `{"n":1}` {
			t.Errorf("cast envelope %q (err %v), want op inc with payload {\"n\":1}", msg.Data, err)
		}
	})

	t.Run("call", func(t *testing.T) {
		r := run(t, "call", "--app", app, name, "get")
		if got := strings.TrimSpace(r.stdout); got != `{"n":3}` {
			t.Errorf("call output = %q, want the reply payload {\"n\":3}", got)
		}
	})
}
