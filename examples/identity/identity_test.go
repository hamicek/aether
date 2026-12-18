package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The scenario of README.md, run the way a reader would: the real manifest, the real CLI.
func TestScenario(t *testing.T) {
	root := t.TempDir() // the repository's layout, as the manifest refers to ../../bin
	dir := filepath.Join(root, "examples", "identity")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	manifest, err := os.ReadFile("aether.toml")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "aether.toml"), manifest, 0o644); err != nil {
		t.Fatal(err)
	}
	aether := filepath.Join(root, "bin", "aether")
	for bin, pkg := range map[string]string{aether: "../../cmd/aether", filepath.Join(root, "bin", "identity"): "."} {
		if out, err := exec.Command("go", "build", "-o", bin, pkg).CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", pkg, err, out)
		}
	}

	var log bytes.Buffer
	node := exec.Command(aether, "up", "-f", "aether.toml")
	node.Dir, node.Stdout, node.Stderr = dir, &log, &log
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			_ = node.Process.Signal(syscall.SIGTERM)
			_ = node.Wait() // the log is complete and safe to read after this
		}
	}
	defer stop()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, err := os.Stat(filepath.Join(dir, ".aether-endpoint")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			stop()
			t.Fatalf("the node did not come up:\n%s", &log)
		}
	}

	for _, step := range []struct {
		thrall, op, want string
		refused          bool
	}{
		{"clerk", "try", "opened for clerk", false},
		{"visitor", "try", "not allowed by the manifest", true},
		{"visitor", "force", "Permissions Violation", true},
		{"vault", "open", "opened for _operator", false},
		{"vault", "record", `["clerk","_operator"]`, false},
	} {
		cmd := exec.Command(aether, "call", "--wait", "10s", step.thrall, step.op)
		cmd.Dir = dir
		out, err := cmd.CombinedOutput()
		if (err != nil) != step.refused || !strings.Contains(strings.ToLower(string(out)), strings.ToLower(step.want)) {
			t.Errorf("call %s %s: %v, %s, want %q", step.thrall, step.op, err, out, step.want)
		}
	}
}
