// Package crosslang finds what the tests against the TypeScript and Python SDKs need to run the peers
// in testdata/crosslang.
package crosslang

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// Tools returns the bun binary, the command of a python that can import modules ("nats", or
// "nats, nkeys") and the directory of the peers. Without one of them the test is skipped, unless
// AETHER_CROSSLANG=require - which the cross-language CI job sets, so a missing tool there is a failure
// rather than a silently skipped proof.
func Tools(t *testing.T, modules string) (bun string, python []string, peers string) {
	t.Helper()
	missing := func(what string) {
		t.Helper()
		if os.Getenv("AETHER_CROSSLANG") == "require" {
			t.Fatalf("cross-language test required but %s", what)
		}
		t.Skipf("cross-language test skipped: %s", what)
	}

	_, self, _, _ := runtime.Caller(0)
	repo := filepath.Join(filepath.Dir(self), "..", "..")
	peers = filepath.Join(repo, "testdata", "crosslang")

	bun, err := exec.LookPath("bun")
	if err != nil {
		missing("bun is not on PATH")
	}
	if _, err := os.Stat(filepath.Join(repo, "node_modules", "nats")); err != nil {
		if _, err := os.Stat(filepath.Join(repo, "sdk", "ts", "node_modules", "nats")); err != nil {
			missing("the TS workspace is not installed (run `bun install`)")
		}
	}

	python = pythonWith(modules)
	if python == nil {
		missing("no python that can import " + modules + " (pip install 'nats-py[nkeys]', or install uv)")
	}
	return bun, python, peers
}

// pythonWith returns the command that runs a python able to import modules: AETHER_TEST_PYTHON when
// set, a python on PATH that has them, or uv providing them on the fly.
func pythonWith(modules string) []string {
	if v := strings.Fields(os.Getenv("AETHER_TEST_PYTHON")); len(v) > 0 {
		return v
	}
	for _, bin := range []string{"python3", "python"} {
		if exec.Command(bin, "-c", "import "+modules).Run() == nil {
			return []string{bin}
		}
	}
	if _, err := exec.LookPath("uv"); err == nil {
		return []string{"uv", "run", "--quiet", "--with", "nats-py[nkeys]", "python"}
	}
	return nil
}
