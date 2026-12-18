package lord

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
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
	if got := processArgv(nil, ThrallSpec{Exec: argv}); !slices.Equal(got, argv) {
		t.Fatalf("argv = %q, want %q", got, argv)
	}
}

func TestProcessArgvRunsCmdThroughTheShell(t *testing.T) {
	want := []string{"sh", "-c", "bun run ./counter.ts"}
	if got := processArgv(nil, ThrallSpec{Cmd: "bun run ./counter.ts"}); !slices.Equal(got, want) {
		t.Fatalf("argv = %q, want %q", got, want)
	}
}

func TestProcessArgvPutsTheLauncherFirst(t *testing.T) {
	launcher := []string{"/bin/box", "--profile", "strict"}
	cases := []struct {
		name string
		spec ThrallSpec
		want []string
	}{
		{"exec", ThrallSpec{Exec: []string{"/bin/thrall", "two words"}}, []string{"/bin/box", "--profile", "strict", "/bin/thrall", "two words"}},
		{"cmd", ThrallSpec{Cmd: "bun run ./counter.ts"}, []string{"/bin/box", "--profile", "strict", "sh", "-c", "bun run ./counter.ts"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := processArgv(launcher, tc.spec); !slices.Equal(got, tc.want) {
				t.Fatalf("argv = %q, want %q", got, tc.want)
			}
		})
	}
	// Building one child's argv must not write into the launcher another child shares.
	first := processArgv(launcher[:1], ThrallSpec{Exec: []string{"/bin/a"}})
	_ = processArgv(launcher[:1], ThrallSpec{Exec: []string{"/bin/b"}})
	if !slices.Equal(first, []string{"/bin/box", "/bin/a"}) || launcher[1] != "--profile" {
		t.Fatalf("argv built on a shared launcher changed it: first = %q, launcher = %q", first, launcher)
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
		{name: "option for a program", thrall: `exec = ["--profiles", "/tmp/mine", "/bin/x"]`, wantErr: `thrall "w": exec must start with a program, not an option ("--profiles")`},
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

// TestManifestLeavesTheProgramToTheLauncher: behind a launcher the lord does not look the program of an
// exec up, because the launcher may resolve it where the lord cannot see (another root, another PATH).
// The shape of the argv is checked all the same.
func TestManifestLeavesTheProgramToTheLauncher(t *testing.T) {
	load := func(argv string) error {
		_, err := LoadManifest(writeManifest(t, "launcher = [\"sh\", \"--\"]\n\n[[thrall]]\nname = \"w\"\nexec = "+argv+"\n"))
		return err
	}
	if err := load(`["/inside/the/sandbox/worker"]`); err != nil {
		t.Errorf("a program only the launcher can find must pass the load: %v", err)
	}
	if err := load(`["--profiles", "/tmp/mine"]`); err == nil || !strings.Contains(err.Error(), "not an option") {
		t.Errorf("error = %v, want an option for a program refused behind a launcher too", err)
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
	requireGroupLeader(t, pid)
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

// requireGroupLeader checks that pid leads a process group of its own. Call it while the process runs,
// before waitGroupGone: a group that never existed would look the same as one that is gone.
func requireGroupLeader(t *testing.T, pid int) {
	t.Helper()
	if pgid, err := syscall.Getpgid(pid); err != nil || pgid != pid {
		t.Fatalf("process group of %d = %d (%v), want the process to lead its own", pid, pgid, err)
	}
}

// waitGroupGone waits until no process is left in the process group led by pid - the group the lord
// put the thrall in (see requireGroupLeader).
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
		{"option for a program", wire.SpawnSpec{Name: "option", Exec: []string{"--profiles", "/tmp/mine", "/bin/x"}}, `exec must start with a program, not an option ("--profiles")`},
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

// TestDynamicChildWithAMissingProgramBehindALauncher: behind a launcher the process that starts is the
// launcher, so a missing program does not refuse the spawn. The child fails as the launcher does and
// ends in a give-up.
func TestDynamicChildWithAMissingProgramBehindALauncher(t *testing.T) {
	t.Setenv(envLauncherLog, filepath.Join(t.TempDir(), "launches.jsonl"))
	eth := startEmbedded(t)
	saw := lifecycle(t, eth)
	m := manifest(t, "demo", "one_for_one", spec("static", "permanent", "local"))
	m.Launcher = launcherExec(t)
	m.RestartIntensity = Intensity{Max: 1, WithinMs: 60000}
	l := startLord(t, eth, m)
	waitReady(t, eth, "static")

	reply := spawnDynamic(t, eth.Conn(), wire.SpawnSpec{Name: "dyn", Exec: []string{"/no/such/thrall-program"}})
	if reply.Status != wire.StatusOK {
		t.Fatalf("spawn reply = %q %+v, want ok: only the launcher can tell the program is missing", reply.Status, reply.Error)
	}
	waitFor(t, 15*time.Second, "the child to be given up on", func() bool {
		return saw("gave_up", "dyn") && l.childByName("dyn") == nil
	})
}

// launcherArg as the first argument turns the test binary into a launcher: it records which thrall
// it was asked to start, and how, then execs the rest of its argv - the shape a real launcher has.
const launcherArg = "--aether-launcher"

// envLauncherLog names the file the test launcher appends its records to (one JSON line each).
const envLauncherLog = "AETHER_TEST_LAUNCHER_LOG"

// launch is what the test launcher saw when the lord started it.
type launch struct {
	Name    string   `json:"name"`
	App     string   `json:"app"`
	Dynamic string   `json:"dynamic"` // AETHER_DYNAMIC as the launcher found it
	Argv    []string `json:"argv"`    // the argv after the launcher's own, i.e. the thrall's
	PID     int      `json:"pid"`
}

// parentLauncherArg turns the test binary into the other kind of launcher, one that stays the thrall's
// parent: it starts the thrall as its child, in its own process group, waits and exits with its status.
const parentLauncherArg = "--aether-parent-launcher"

func runParentLauncher() {
	thrall := exec.Command(os.Args[2], os.Args[3:]...)
	thrall.Stdout, thrall.Stderr = os.Stdout, os.Stderr
	if err := thrall.Run(); err != nil {
		os.Exit(1)
	}
}

// runLauncher is the test launcher: record, then exec the thrall in place of itself.
func runLauncher() {
	argv := os.Args[2:]
	rec, _ := json.Marshal(launch{Name: os.Getenv("AETHER_NAME"), App: os.Getenv("AETHER_APP"),
		Dynamic: os.Getenv(wire.EnvDynamic), Argv: argv, PID: os.Getpid()})
	f, err := os.OpenFile(os.Getenv(envLauncherLog), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		os.Exit(3)
	}
	_, werr := f.Write(append(rec, '\n'))
	if cerr := f.Close(); werr != nil || cerr != nil || len(argv) == 0 {
		os.Exit(3)
	}
	prog, err := exec.LookPath(argv[0])
	if err != nil {
		os.Exit(3)
	}
	_ = syscall.Exec(prog, argv, os.Environ())
	os.Exit(3) // Exec returns only on failure
}

// launcherExec is the launcher argv of the test launcher.
func launcherExec(t *testing.T) []string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	return []string{exe, launcherArg}
}

// launchesOf reads the test launcher's records for the thrall named name.
func launchesOf(t *testing.T, path, name string) []launch {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("read launcher log: %v", err)
	}
	var out []launch
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line == "" {
			continue
		}
		var l launch
		if err := json.Unmarshal([]byte(line), &l); err != nil {
			t.Fatalf("launcher log line %q: %v", line, err)
		}
		if l.Name == name {
			out = append(out, l)
		}
	}
	return out
}

// TestManifestLauncher covers the launcher's load-time checks.
func TestManifestLauncher(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	cases := []struct {
		name     string
		launcher string
		wantErr  string
	}{
		{name: "launcher", launcher: `launcher = [` + quoteTOML(exe) + `, "--profile", "strict"]`},
		{name: "empty", launcher: `launcher = []`, wantErr: "launcher must start with a program"},
		{name: "without a program", launcher: `launcher = ["", "--profile"]`, wantErr: "launcher must start with a program"},
		{name: "missing program", launcher: `launcher = ["/no/such/launcher"]`, wantErr: "launcher: "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m, err := LoadManifest(writeManifest(t, tc.launcher+"\n\n[[thrall]]\nname = \"w\"\ncmd = \"run\"\n"))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if want := []string{exe, "--profile", "strict"}; !slices.Equal(m.Launcher, want) {
					t.Fatalf("launcher = %q, want %q", m.Launcher, want)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want one containing %q", err, tc.wantErr)
			}
		})
	}
}

// TestLauncherStartsEveryThrall: with a launcher, the lord starts each thrall through it - one
// given as exec and one given as cmd, and a child spawned at runtime too. The launcher learns the
// thrall's name and app and gets its argv; once it execs the thrall, the PID the lord supervises
// is the thrall's own, and stopping the lord leaves nothing of the group behind.
func TestLauncherStartsEveryThrall(t *testing.T) {
	log := filepath.Join(t.TempDir(), "launches.jsonl")
	t.Setenv(envLauncherLog, log)
	eth := startEmbedded(t)
	boxedArgv := probeExec(t, "two words")
	l := startLord(t, eth, &Manifest{App: "demo", Strategy: "one_for_one", Launcher: launcherExec(t), Thralls: []ThrallSpec{
		{Name: "boxed", Exec: boxedArgv, Restart: "permanent", Scope: "local"},
		{Name: "shelled", Cmd: probeCmd(t), Restart: "permanent", Scope: "local"},
	}})
	nc := eth.Conn()
	waitReady(t, eth, "boxed")
	waitReady(t, eth, "shelled")

	boxed := launchesOf(t, log, "boxed")
	if len(boxed) != 1 || boxed[0].App != "demo" || boxed[0].Dynamic != "" || !slices.Equal(boxed[0].Argv, boxedArgv) {
		t.Fatalf("launches of boxed = %+v, want one in app demo, not marked dynamic, with argv %q", boxed, boxedArgv)
	}
	if shelled := launchesOf(t, log, "shelled"); len(shelled) != 1 || !slices.Equal(shelled[0].Argv, []string{"sh", "-c", probeCmd(t)}) {
		t.Fatalf("launches of shelled = %+v, want one with argv sh -c <cmd>", shelled)
	}

	// The launcher exec'd the thrall: the process the lord started, the one the launcher ran as and
	// the thrall answering calls are one and the same.
	pid := callInt(t, nc, "demo", "boxed", "pid")
	if lordPID := l.childByName("boxed").pid(); pid != lordPID || pid != boxed[0].PID {
		t.Fatalf("thrall pid %d, lord's child pid %d, launcher pid %d - want one process", pid, lordPID, boxed[0].PID)
	}

	if reply := spawnDynamic(t, nc, wire.SpawnSpec{Name: "dyn", Exec: probeExec(t)}); reply.Status != wire.StatusOK {
		t.Fatalf("spawn reply status = %q, want ok (err=%+v)", reply.Status, reply.Error)
	}
	waitReady(t, eth, "dyn")
	if dyn := launchesOf(t, log, "dyn"); len(dyn) != 1 || dyn[0].Dynamic != "1" || !slices.Equal(dyn[0].Argv, probeExec(t)) {
		t.Fatalf("launches of dyn = %+v, want the runtime child to go through the launcher too, marked dynamic", dyn)
	}

	requireGroupLeader(t, pid)
	l.Stop()
	waitGroupGone(t, pid)
}

// TestLauncherMayStayTheParent: a launcher that does not exec the thrall but waits for it as its parent
// is supervised as a whole, because both are in the group the lord made. Stopping the lord leaves
// neither behind, whether the thrall answers the drain or has to be killed.
func TestLauncherMayStayTheParent(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	eth := startEmbedded(t)
	l := startLord(t, eth, &Manifest{App: "demo", Strategy: "one_for_one", Launcher: []string{exe, parentLauncherArg}, Thralls: []ThrallSpec{
		{Name: "polite", Exec: probeExec(t), Restart: "permanent", Scope: "local"},
		// Not a thrall at all: it never hears the drain, so the lord has to signal the group.
		{Name: "deaf", Exec: []string{"sleep", "60"}, Restart: "permanent", Scope: "local"},
	}})
	waitReady(t, eth, "polite")

	polite, deaf := l.childByName("polite").pid(), l.childByName("deaf").pid()
	requireGroupLeader(t, polite)
	requireGroupLeader(t, deaf)
	thrallPID := callInt(t, eth.Conn(), "demo", "polite", "pid")
	if thrallPID == polite {
		t.Fatal("the launcher exec'd the thrall, so the test proves nothing about one that stays its parent")
	}
	if pgid, err := syscall.Getpgid(thrallPID); err != nil || pgid != polite {
		t.Fatalf("process group of the thrall = %d (%v), want the launcher's %d", pgid, err, polite)
	}
	// The deaf one is only worth testing once its launcher has started it.
	waitFor(t, 5*time.Second, "the launcher to start the deaf program", func() bool {
		return exec.Command("pgrep", "-g", strconv.Itoa(deaf), "sleep").Run() == nil
	})

	l.Stop()
	waitGroupGone(t, polite)
	waitGroupGone(t, deaf)
}

// TestLauncherFrontsEveryManifestChild: the launcher is the deployment's, so every child the lord
// builds from the manifest carries it - each thrall and each built-in edge server.
func TestLauncherFrontsEveryManifestChild(t *testing.T) {
	eth := startEmbedded(t)
	launcher := []string{"/bin/box", "--strict"}
	m := &Manifest{
		App:      "demo",
		Launcher: launcher,
		Thralls:  []ThrallSpec{{Name: "counter", Cmd: "run"}, {Name: "worker", Exec: []string{"/bin/worker"}}},
		Edge: Edge{HTTP: []EdgeHTTPSpec{{Name: "api", Addr: ":18082", Routes: map[string]EdgeRoute{
			"GET /value": {Thrall: "counter", Op: "value", Kind: "call"},
		}}}},
	}
	m.applyDefaults()
	l, err := New(m, eth)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if len(l.children) != 3 {
		t.Fatalf("children = %d, want 2 thralls and 1 edge server", len(l.children))
	}
	for _, ch := range l.children {
		if !slices.Equal(ch.launcher, launcher) {
			t.Errorf("child %q launcher = %q, want %q", ch.spec.Name, ch.launcher, launcher)
		}
	}
}
