package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hamicek/aether/sdk/go/thrall"
)

const runAsWhoami = "AETHER_TEST_RUN_AS_WHOAMI"

// whoami is a thrall that answers who called it and who cast to it last.
func whoami() {
	err := thrall.Start(thrall.Def[string]{
		Init: func(*thrall.Ctx) (string, error) { return "nobody", nil },
		HandleCall: map[string]thrall.CallFn[string]{
			"whoami": func(_ json.RawMessage, last string, ctx *thrall.Ctx) (any, string, error) {
				return ctx.Caller().String(), last, nil
			},
			"last": func(_ json.RawMessage, last string, _ *thrall.Ctx) (any, string, error) { return last, last, nil },
		},
		HandleCast: map[string]thrall.CastFn[string]{
			"note":  func(_ json.RawMessage, _ string, ctx *thrall.Ctx) (string, error) { return ctx.Caller().String(), nil },
			"crash": func(json.RawMessage, string, *thrall.Ctx) (string, error) { os.Exit(1); return "", nil },
		},
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// identifiedNode is a real `aether up` with identities: a thrall "who" and an edge server "web".
type identifiedNode struct {
	t    *testing.T
	dir  string
	edge string // the edge's address
	proc *exec.Cmd
	log  *output
}

func startIdentifiedNode(t *testing.T) *identifiedNode {
	t.Helper()
	n := &identifiedNode{t: t, dir: t.TempDir(), edge: fmt.Sprintf("127.0.0.1:%d", freePort(t)), log: &output{}}
	body := fmt.Sprintf(`app = "ident"
[observability]
fleet_health = true
fleet_health_interval_ms = 200
[identity]
enabled = true
[[thrall]]
name = "who"
cmd = "env -u %s %s=1 %s"
[[edge.http]]
name = "web"
addr = %q
[edge.http.route]
"GET /who" = { thrall = "who", op = "whoami" }
"POST /note" = { thrall = "who", op = "note", kind = "cast" }
`, runAsCLI, runAsWhoami, os.Args[0], n.edge)
	if err := os.WriteFile(filepath.Join(n.dir, "aether.toml"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	n.proc = n.cli("up")
	n.proc.Stdout, n.proc.Stderr = n.log, n.log
	if err := n.proc.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.proc.Process.Kill() })
	awaitLog(t, n.log, "edge http listening")
	return n
}

// cli is the aether CLI run in the node's directory.
func (n *identifiedNode) cli(args ...string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], args...)
	cmd.Dir, cmd.Env = n.dir, append(os.Environ(), runAsCLI+"=1")
	return cmd
}

// says runs the CLI and checks that it succeeds and its output contains want.
func (n *identifiedNode) says(want string, args ...string) {
	n.t.Helper()
	if out, err := n.cli(args...).CombinedOutput(); err != nil || !strings.Contains(string(out), want) {
		n.t.Errorf("aether %s: %v, %s\nwant %q; log:\n%s", strings.Join(args, " "), err, out, want, n.log)
	}
}

// Every command of the CLI works on a node with identities, under the operator's own.
func TestOperatorOnANodeWithIdentities(t *testing.T) {
	n := startIdentifiedNode(t)
	n.says(`"_operator"`, "call", "--wait", "10s", "who", "whoami")
	n.says("", "cast", "who", "note")
	deadline := time.Now().Add(5 * time.Second)
	for {
		out, _ := n.cli("call", "who", "last").CombinedOutput()
		if strings.TrimSpace(string(out)) == `"_operator"` {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the cast left %s", out)
		}
	}
	n.says("who", "ps")
	n.says("whoami", "describe", "who")
	n.says("who", "fleet", "--for", "1500ms")

	events, seen := n.cli("events"), &output{}
	events.Stdout, events.Stderr = seen, seen
	if err := events.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = events.Process.Kill() })
	awaitLog(t, seen, "listening for lifecycle events")
	time.Sleep(200 * time.Millisecond) // the line comes before the subscription
	n.says("", "cast", "who", "crash")
	awaitLog(t, seen, "who")
}

// The operator's key is its owner's alone and goes with the node.
func TestOperatorKeyFile(t *testing.T) {
	n := startIdentifiedNode(t)
	key := filepath.Join(n.dir, operatorKeyFile)
	if info, err := os.Stat(key); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("the operator's key file: %v, %v", info, err)
	}
	if err := n.proc.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	waitExit(t, n.proc, n.log)
	if _, err := os.Stat(key); !os.IsNotExist(err) {
		t.Errorf("the operator's key outlived the node: %v", err)
	}
}

// A node that does not come up takes the key and the endpoint with it too.
func TestNothingIsLeftOfAFailedStart(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	n := &identifiedNode{t: t, dir: t.TempDir()}
	body := fmt.Sprintf("app = \"ident\"\n[observability]\nmetrics_addr = %q\n[identity]\nenabled = true\n[[thrall]]\nname = \"a\"\ncmd = \"sleep 60\"\n", busy.Addr())
	if err := os.WriteFile(filepath.Join(n.dir, "aether.toml"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := n.cli("up").CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(string(out), "start: ") {
		t.Fatalf("aether up: %v\n%s", err, out)
	}
	for _, file := range []string{operatorKeyFile, endpointFile} {
		if _, err := os.Stat(filepath.Join(n.dir, file)); !os.IsNotExist(err) {
			t.Errorf("%s is left behind: %v", file, err)
		}
	}
}

// An edge server is itself, not the operator, although the operator's key lies in its directory.
func TestEdgeHasAnIdentityOfItsOwn(t *testing.T) {
	n := startIdentifiedNode(t)
	n.says(`"_operator"`, "call", "--wait", "10s", "who", "whoami") // the thrall is up
	res, err := http.Get("http://" + n.edge + "/who")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if got, _ := io.ReadAll(res.Body); strings.TrimSpace(string(got)) != `"web"` {
		t.Errorf("a call over the edge: %d %s; log:\n%s", res.StatusCode, got, n.log)
	}
	posted, err := http.Post("http://"+n.edge+"/note", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	posted.Body.Close()
	if posted.StatusCode != http.StatusAccepted {
		t.Errorf("a cast over the edge: %d", posted.StatusCode)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		out, _ := n.cli("call", "who", "last").CombinedOutput()
		if strings.TrimSpace(string(out)) == `"web"` {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the cast over the edge left %s", out)
		}
	}
}

// The operator's identity belongs to one node. A --url that leads to another bus must not take it
// along: the CLI would address that bus as one with identities.
func TestOperatorIdentityStaysWithItsNode(t *testing.T) {
	orig, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(orig) })
	t.Setenv("AETHER_NATS_NKEY_SEED", "")
	writeEndpoint(endpoint{URL: "nats://here:4222", App: "a", NkeySeed: "key", Operator: true})
	for url, want := range map[string]bool{"": true, "nats://here:4222": true, "nats://elsewhere:4222": false} {
		if ep := resolveEndpoint(url, "", "", ""); ep.Operator != want || (ep.NkeySeed != "") != want {
			t.Errorf("--url %q: %+v", url, ep)
		}
	}
	if ep := resolveEndpoint("", "", "", "mine"); ep.Operator || ep.NkeySeed != "mine" {
		t.Errorf("--nkey: %+v", ep)
	}
}
