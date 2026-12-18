package lord

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

// uidLauncherArg as the first argument turns the test binary into a launcher that runs each thrall as
// an OS user of its own, which is what keeps thralls from reading each other's keys.
const uidLauncherArg = "--aether-uid-launcher"

var launcherUIDs = map[string]int{"memory": 2001, "registry": 2002, "runner": 2003, "orchestrator": 2004, "console": 2005}

func runUIDLauncher() {
	uid, ok := launcherUIDs[os.Getenv("AETHER_NAME")]
	if !ok {
		fmt.Fprintln(os.Stderr, "uid launcher: unknown thrall")
		os.Exit(1)
	}
	err := syscall.Setgroups(nil)
	if err == nil {
		err = syscall.Setgid(uid)
	}
	if err == nil {
		err = syscall.Setuid(uid)
	}
	if err == nil {
		argv := os.Args[2:]
		err = syscall.Exec("/bin/"+argv[0], argv, os.Environ()) // a cmd thrall: argv is sh -c ...
	}
	fmt.Fprintln(os.Stderr, "uid launcher:", err)
	os.Exit(1)
}

// launcherTestEnv set to "require" turns a skip of TestIdentityBehindALauncher into a failure, so that
// CI cannot lose the test without anybody noticing.
const launcherTestEnv = "AETHER_IDENTITY_LAUNCHER"

// The key reaches a thrall whose user the lord does not know, and no other thrall can read it. Starting
// thralls as other users takes root, which CI gives this test in a step of its own.
func TestIdentityBehindALauncher(t *testing.T) {
	if runtime.GOOS != "linux" || os.Getuid() != 0 {
		if os.Getenv(launcherTestEnv) == "require" {
			t.Fatal("needs Linux and root")
		}
		t.Skip("needs Linux and root")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	identityTestLauncher = []string{exe, uidLauncherArg}
	t.Cleanup(func() { identityTestLauncher = nil })
	n := startIdentified(t, "idlauncher", graph()...)
	for name, uid := range launcherUIDs {
		if got := n.must(name, "uid", nil); got != strconv.Itoa(uid) {
			t.Errorf("%s runs as %s, want %d", name, got, uid)
		}
	}
	if got := n.must("runner", "call", probeCall{Target: "memory", Op: "whoami"}); got != "runner" {
		t.Errorf("the memory saw %q", got)
	}
	pid, ok := registryPID(t, n.eth, "orchestrator")
	if !ok {
		t.Fatal("no pid of the orchestrator")
	}
	environ := fmt.Sprintf("/proc/%d/environ", pid)
	if got := n.must("runner", "read", environ); !strings.Contains(got, "permission denied") {
		t.Errorf("the runner read the orchestrator's environment: %.40q", got)
	}
	if got := n.must("orchestrator", "read", environ); !strings.Contains(got, "AETHER_NATS_NKEY=") {
		t.Errorf("the test proves nothing, the key is not where it looks: %.40q", got)
	}
}
