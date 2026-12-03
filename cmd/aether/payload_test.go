package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/natstest"
	"github.com/hamicek/aether/internal/wire"
)

// TestPayloadArg: a missing payload is an empty object, any valid JSON value passes through as it
// was given, and anything else is an error that says the payload is not valid JSON.
func TestPayloadArg(t *testing.T) {
	got, err := payloadArg([]string{"worker", "op"})
	if err != nil || string(got) != "{}" {
		t.Errorf("no payload: got %q, %v; want {}", got, err)
	}

	for _, valid := range []string{`{"n":1}`, `[1,2]`, `42`, `"text"`, `null`, ` {"a": [true]} `} {
		got, err := payloadArg([]string{"worker", "op", valid})
		if err != nil {
			t.Errorf("payload %q: unexpected error %v", valid, err)
			continue
		}
		if string(got) != valid {
			t.Errorf("payload %q came back as %q", valid, got)
		}
	}

	for _, invalid := range []string{`{bad`, ``, `{"a":}`, `{} {}`, `'single'`} {
		_, err := payloadArg([]string{"worker", "op", invalid})
		if err == nil {
			t.Errorf("payload %q: accepted, want an error", invalid)
			continue
		}
		if !strings.Contains(err.Error(), "payload is not valid JSON") {
			t.Errorf("payload %q: error %q does not say the payload is not valid JSON", invalid, err)
		}
	}

	// The error locates the fault: the offending byte, or the last one when the input ends early.
	for _, c := range []struct{ payload, where string }{
		{`{bad`, "(byte 2 of 4)"},
		{`{"n":1,"m":x}`, "(byte 12 of 13)"},
		{`{"a":`, "(byte 5 of 5)"},
	} {
		_, err := payloadArg([]string{"worker", "op", c.payload})
		if err == nil || !strings.HasSuffix(err.Error(), c.where) {
			t.Errorf("payload %q: error %v, want it to end with %q", c.payload, err, c.where)
		}
	}
}

// cliRun is the outcome of one CLI invocation run as a process.
type cliRun struct {
	code           int
	stdout, stderr string
	elapsed        time.Duration
}

// runCLI runs the CLI (this test binary, re-executed through TestMain) with the given arguments in
// an empty directory, so no stray .aether-endpoint decides where it connects.
func runCLI(t *testing.T, args ...string) cliRun {
	t.Helper()
	cmd := exec.Command(os.Args[0], args...)
	cmd.Dir = t.TempDir()
	cmd.Env = append(os.Environ(), runAsCLI+"=1")
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr

	start := time.Now()
	err := cmd.Run()
	run := cliRun{stdout: stdout.String(), stderr: stderr.String(), elapsed: time.Since(start)}
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatalf("run aether %v: %v", args, err)
	}
	run.code = cmd.ProcessState.ExitCode()
	return run
}

// thrallBus is a secured test bus with a subscriber standing in for the thrall "worker" of app
// "demo": it receives whatever reaches that thrall's call or cast subject.
type thrallBus struct {
	cliArgs []string // --url, --ca and --nkey for the CLI under test
	inbox   *nats.Subscription
}

func startThrallBus(t *testing.T) thrallBus {
	t.Helper()
	sec := natstest.SecuredServer(t)
	nc, err := dial(endpoint{URL: sec.URL, CA: sec.CAFile, NkeySeed: sec.SeedFile})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(nc.Close)
	sub, err := nc.SubscribeSync(wire.Data("demo", "worker"))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	return thrallBus{
		cliArgs: []string{"--url", sec.URL, "--ca", sec.CAFile, "--nkey", sec.SeedFile, "--app", "demo"},
		inbox:   sub,
	}
}

// TestCallAndCastRejectInvalidPayload: call and cast refuse a payload that is not valid JSON before
// they connect, so they fail at once (call does not sit out its timeout), say why, never claim a
// cast was sent, and nothing at all reaches the thrall.
func TestCallAndCastRejectInvalidPayload(t *testing.T) {
	bus := startThrallBus(t)

	for _, verb := range []string{"cast", "call"} {
		t.Run(verb, func(t *testing.T) {
			args := append([]string{verb}, bus.cliArgs...)
			if verb == "call" {
				args = append(args, "--timeout", "5s")
			}
			run := runCLI(t, append(args, "worker", "op", "{bad")...)

			if run.code == 0 {
				t.Errorf("exit status 0, want non-zero; stdout %q, stderr %q", run.stdout, run.stderr)
			}
			if run.elapsed >= time.Second {
				t.Errorf("took %v to fail, want under 1s", run.elapsed)
			}
			if !strings.Contains(run.stderr, "not valid JSON") {
				t.Errorf("stderr does not say the payload is not valid JSON: %q", run.stderr)
			}
			if strings.Contains(run.stdout, "sent") {
				t.Errorf("stdout claims the cast was sent: %q", run.stdout)
			}
			switch msg, err := bus.inbox.NextMsg(300 * time.Millisecond); {
			case err == nil:
				t.Errorf("the thrall received a message on %s: %q", msg.Subject, msg.Data)
			case !errors.Is(err, nats.ErrTimeout):
				t.Fatalf("waiting for a message to the thrall: %v", err)
			}
		})
	}
}

// TestInvalidPayloadFailsBeforeConnecting: with a bus address nothing listens on, call and cast
// still report the invalid payload, not a failed connection: the payload is checked before the
// command connects, so a bad payload never costs a dial, let alone a sent message.
func TestInvalidPayloadFailsBeforeConnecting(t *testing.T) {
	for _, verb := range []string{"cast", "call"} {
		t.Run(verb, func(t *testing.T) {
			run := runCLI(t, verb, "--url", "nats://127.0.0.1:1", "--app", "demo", "worker", "op", "{bad")
			if run.code == 0 {
				t.Errorf("exit status 0, want non-zero; stdout %q, stderr %q", run.stdout, run.stderr)
			}
			if !strings.Contains(run.stderr, "not valid JSON") {
				t.Errorf("stderr does not say the payload is not valid JSON: %q", run.stderr)
			}
			if strings.Contains(run.stderr, "connection to") {
				t.Errorf("stderr reports a connection attempt, so the payload was checked after connecting: %q", run.stderr)
			}
		})
	}
}

// TestCallErrorReplyStripsControlChars: an error reply whose code and message carry escapes
// (JSON-encoded on the wire, real control characters once decoded) reaches the operator's stderr as
// one line with no control character in it, and the call exits non-zero.
func TestCallErrorReplyStripsControlChars(t *testing.T) {
	sec := natstest.SecuredServer(t)
	nc, err := dial(endpoint{URL: sec.URL, CA: sec.CAFile, NkeySeed: sec.SeedFile})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(nc.Close)

	const escape = "\x1b[2J\x1b]0;owned\a\r\n"
	reply, err := json.Marshal(wire.Envelope{V: 1, Kind: wire.KindReply, Status: wire.StatusError, Error: &wire.WireError{
		Type: wire.ErrRefused, Code: "no" + escape + "pe", Message: "forged" + escape + "line",
	}})
	if err != nil {
		t.Fatalf("encode reply: %v", err)
	}
	if _, err := nc.Subscribe(wire.Call("demo", "worker"), func(m *nats.Msg) { _ = m.Respond(reply) }); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	run := runCLI(t, "call", "--url", sec.URL, "--ca", sec.CAFile, "--nkey", sec.SeedFile, "--app", "demo", "worker", "op")
	if run.code == 0 {
		t.Errorf("exit status 0, want non-zero; stdout %q, stderr %q", run.stdout, run.stderr)
	}
	line, ok := strings.CutSuffix(run.stderr, "\n")
	if !ok || !strings.HasPrefix(line, "error: refused (no") {
		t.Fatalf("stderr is not the one-line error reply: %q", run.stderr)
	}
	if i := strings.IndexFunc(line, unicode.IsControl); i >= 0 {
		t.Errorf("stderr carries control character %U: %q", []rune(line[i:])[0], run.stderr)
	}
}

// TestCastDeliversValidPayload: a valid payload, or none at all (an empty object), still reaches
// the thrall in a cast envelope and the CLI reports it sent.
func TestCastDeliversValidPayload(t *testing.T) {
	bus := startThrallBus(t)

	for _, c := range []struct {
		name, want string
		payload    []string
	}{
		{name: "valid payload", want: `{"n":1}`, payload: []string{`{"n":1}`}},
		{name: "no payload", want: `{}`},
	} {
		t.Run(c.name, func(t *testing.T) {
			args := append(append([]string{"cast"}, bus.cliArgs...), "worker", "inc")
			run := runCLI(t, append(args, c.payload...)...)
			if run.code != 0 {
				t.Fatalf("exit status %d; stdout %q, stderr %q", run.code, run.stdout, run.stderr)
			}
			if !strings.Contains(run.stdout, "cast worker inc sent") {
				t.Errorf("stdout does not report the cast sent: %q", run.stdout)
			}

			msg, err := bus.inbox.NextMsg(2 * time.Second)
			if err != nil {
				t.Fatalf("the thrall received nothing: %v", err)
			}
			if msg.Subject != wire.Cast("demo", "worker") {
				t.Errorf("subject %q, want %q", msg.Subject, wire.Cast("demo", "worker"))
			}
			var env wire.Envelope
			if err := json.Unmarshal(msg.Data, &env); err != nil {
				t.Fatalf("envelope %q: %v", msg.Data, err)
			}
			if env.Kind != wire.KindCast || env.To != "worker" || env.Op != "inc" || string(env.Payload) != c.want {
				t.Errorf("envelope kind %q to %q op %q payload %q, want cast to worker op inc payload %s",
					env.Kind, env.To, env.Op, env.Payload, c.want)
			}
		})
	}
}
