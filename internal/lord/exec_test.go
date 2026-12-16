package lord

import (
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/wire"
)

// awkwardArgs are arguments a shell would split, expand or unquote; started from exec they must
// reach the program exactly as written.
var awkwardArgs = []string{"two words", "$HOME", "'single'", `"double"`, "a;b", ""}

func TestProcessArgvRunsExecAsGiven(t *testing.T) {
	argv := append([]string{"/bin/thrall"}, awkwardArgs...)
	if got := processArgv(ThrallSpec{Exec: argv}); !slices.Equal(got, argv) {
		t.Fatalf("argv = %q, want %q", got, argv)
	}
}

func TestProcessArgvRunsCmdThroughTheShell(t *testing.T) {
	want := []string{"sh", "-c", "bun run ./counter.ts"}
	if got := processArgv(ThrallSpec{Cmd: "bun run ./counter.ts"}); !slices.Equal(got, want) {
		t.Fatalf("argv = %q, want %q", got, want)
	}
}

// TestManifestThrallStart covers how a manifest may say how a thrall starts: exactly one of cmd and
// exec, an exec that names a program, and a program that exists on this node.
func TestManifestThrallStart(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	cases := []struct {
		name    string
		thrall  string
		wantErr string // substring the error must contain (empty = expect success)
	}{
		{name: "cmd", thrall: `cmd = "run"`},
		{name: "exec", thrall: `exec = [` + quoteTOML(exe) + `, "--flag", "two words"]`},
		{name: "exec found on the PATH", thrall: `exec = ["sh", "-c", "true"]`},
		{name: "cmd and exec", thrall: `cmd = "run"` + "\n" + `exec = [` + quoteTOML(exe) + `]`, wantErr: `thrall "w": cmd and exec are mutually exclusive`},
		{name: "neither", thrall: ``, wantErr: `thrall "w": cmd or exec is required`},
		{name: "empty exec", thrall: `exec = []`, wantErr: `thrall "w": cmd or exec is required`},
		{name: "exec without a program", thrall: `exec = ["", "--flag"]`, wantErr: `thrall "w": exec must start with a program`},
		{name: "missing program", thrall: `exec = ["/no/such/thrall-program"]`, wantErr: `thrall "w": exec: `},
		{name: "missing program on the PATH", thrall: `exec = ["no-such-thrall-program"]`, wantErr: `thrall "w": exec: `},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := "[[thrall]]\nname = \"w\"\n" + tc.thrall + "\n"
			m, err := LoadManifest(writeManifest(t, body))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if len(m.Thralls) != 1 {
					t.Fatalf("thralls = %d, want 1", len(m.Thralls))
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestManifestExecKeepsItsArguments(t *testing.T) {
	m, err := LoadManifest(writeManifest(t, "[[thrall]]\nname = \"w\"\nexec = [\"sh\", \"two words\", \"$HOME\"]\n"))
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	if want := []string{"sh", "two words", "$HOME"}; !slices.Equal(m.Thralls[0].Exec, want) {
		t.Fatalf("exec = %q, want %q", m.Thralls[0].Exec, want)
	}
}

// quoteTOML quotes s as a TOML basic string.
func quoteTOML(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// TestThrallStartsFromExecWithoutAShell: a thrall given as exec starts with no shell anywhere the
// lord could find one, receives its arguments untouched, and leaves no process of its group behind
// once the lord stops.
func TestThrallStartsFromExecWithoutAShell(t *testing.T) {
	t.Setenv("PATH", t.TempDir()) // an empty directory: no sh to fall back on
	eth := startEmbedded(t)
	l := startLord(t, eth, &Manifest{App: "demo", Strategy: "one_for_one", Thralls: []ThrallSpec{
		{Name: "bare", Exec: probeExec(t, awkwardArgs...), Restart: "permanent", Scope: "local"},
	}})
	nc := eth.Conn()
	waitReady(t, eth, "bare")

	args := callStrings(t, nc, "demo", "bare", "args")
	if want := append([]string{probeArg}, awkwardArgs...); !slices.Equal(args, want) {
		t.Fatalf("the thrall got arguments %q, want %q", args, want)
	}

	pid := callInt(t, nc, "demo", "bare", "pid")
	l.Stop()
	waitGroupGone(t, pid)
}

// callStrings issues a call and decodes a list of strings from the reply.
func callStrings(t *testing.T, nc *nats.Conn, app, name, op string) []string {
	t.Helper()
	req := wire.Envelope{V: 1, ID: nats.NewInbox(), Kind: wire.KindCall, To: name, Op: op,
		Payload: json.RawMessage("{}"), TS: time.Now().UnixMilli()}
	data, _ := json.Marshal(req)
	msg, err := nc.Request(wire.Call(app, name), data, 2*time.Second)
	if err != nil {
		t.Fatalf("call %s.%s: %v", name, op, err)
	}
	var reply wire.Envelope
	if err := json.Unmarshal(msg.Data, &reply); err != nil || reply.Status != wire.StatusOK {
		t.Fatalf("call %s.%s: reply %s (%v)", name, op, msg.Data, err)
	}
	var out []string
	if err := json.Unmarshal(reply.Payload, &out); err != nil {
		t.Fatalf("call %s.%s: payload %s: %v", name, op, reply.Payload, err)
	}
	return out
}

// waitGroupGone waits until no process is left in the process group led by pid - the group the lord
// put the thrall in.
func waitGroupGone(t *testing.T, pid int) {
	t.Helper()
	waitFor(t, 10*time.Second, "the thrall's process group to be gone", func() bool {
		return errors.Is(syscall.Kill(-pid, 0), syscall.ESRCH)
	})
}

// TestDynamicChildStartsFromExec: a child started at runtime from an argv comes up and gets its
// arguments untouched, like a manifest thrall.
func TestDynamicChildStartsFromExec(t *testing.T) {
	eth := startEmbedded(t)
	startLord(t, eth, manifest(t, "demo", "one_for_one", spec("static", "permanent", "local")))
	nc := eth.Conn()
	waitReady(t, eth, "static")

	reply := spawnDynamic(t, nc, wire.SpawnSpec{Name: "dyn", Exec: probeExec(t, awkwardArgs...)})
	if reply.Status != wire.StatusOK {
		t.Fatalf("spawn reply status = %q, want ok (err=%+v)", reply.Status, reply.Error)
	}
	waitReady(t, eth, "dyn")
	if args, want := callStrings(t, nc, "demo", "dyn", "args"), append([]string{probeArg}, awkwardArgs...); !slices.Equal(args, want) {
		t.Fatalf("the child got arguments %q, want %q", args, want)
	}
}

// TestDynamicSpawnRefusesABadStart: a spawn request must say how the child starts in exactly one
// way, and one whose program is not there is refused rather than left to a restart loop.
func TestDynamicSpawnRefusesABadStart(t *testing.T) {
	eth := startEmbedded(t)
	l := startLord(t, eth, manifest(t, "demo", "one_for_one", spec("static", "permanent", "local")))
	nc := eth.Conn()
	waitReady(t, eth, "static")

	cases := []struct {
		name    string
		spec    wire.SpawnSpec
		wantErr string
	}{
		{"cmd and exec", wire.SpawnSpec{Name: "both", Cmd: probeCmd(t), Exec: probeExec(t)}, "cmd and exec are mutually exclusive"},
		{"neither", wire.SpawnSpec{Name: "neither"}, "cmd or exec is required"},
		{"exec without a program", wire.SpawnSpec{Name: "noprog", Exec: []string{"", "x"}}, "exec must start with a program"},
		{"missing program", wire.SpawnSpec{Name: "missing", Exec: []string{"/no/such/thrall-program"}}, "start: "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reply := spawnDynamic(t, nc, tc.spec)
			if reply.Status != wire.StatusError || reply.Error == nil || !strings.Contains(reply.Error.Message, tc.wantErr) {
				t.Fatalf("spawn reply = %q %+v, want an error containing %q", reply.Status, reply.Error, tc.wantErr)
			}
			if l.childByName(tc.spec.Name) != nil {
				t.Fatalf("refused child %q is still under supervision", tc.spec.Name)
			}
		})
	}
}
