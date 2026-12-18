package lord

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
)

// undecoded parses a manifest body and returns the keys the lord would warn about.
func undecoded(t *testing.T, body string) []string {
	t.Helper()
	var m Manifest
	md, err := toml.Decode(body, &m)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	return unknownKeys(md)
}

func TestUnknownManifestKeys(t *testing.T) {
	got := undecoded(t, `
app = "demo"
lancher = ["/bin/box"]

[nats]
mode = "embedded"
stor_dir = "./data"

[future]
a = 1
[future.nested]
b = 2

[[thrall]]
name = "a"
cmd  = "run"
exce = ["run"]

[[thrall]]
name = "b"
cmd  = "run"
exce = ["run"]

[[edge.http]]
name = "api"
addr = ":8080"
tls  = true
route."GET /value" = { thrall = "a", op = "get", timeout = 5 }
`)
	want := []string{"lancher", "nats.stor_dir", "future", "thrall.exce", "edge.http.tls", `edge.http.route."GET /value".timeout`}
	if !slices.Equal(got, want) {
		t.Fatalf("unknown keys = %q, want %q", got, want)
	}
}

// TestLoadManifestWarnsAboutUnknownKeys: the load names the unknown keys in the log and goes on.
func TestLoadManifestWarnsAboutUnknownKeys(t *testing.T) {
	path := writeManifest(t, "app = \"demo\"\nlancher = [\"/bin/box\"]\n\n[[thrall]]\nname = \"w\"\ncmd = \"run\"\n")

	// The logger writes to os.Stderr as it is at the call, so a file in its place captures the line.
	log, err := os.Create(filepath.Join(t.TempDir(), "stderr"))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	defer func() { _ = log.Close() }()
	stderr := os.Stderr
	os.Stderr = log
	_, err = LoadManifest(path)
	os.Stderr = stderr
	if err != nil {
		t.Fatalf("an unknown key must not fail the load: %v", err)
	}

	out, err := os.ReadFile(log.Name())
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !strings.Contains(string(out), "level=WARN") || !strings.Contains(string(out), "lancher") {
		t.Fatalf("log = %q, want a warning naming the key", out)
	}
}

// TestFreeFormManifestKeysAreKnown: metadata keys and route keys are the operator's to choose.
func TestFreeFormManifestKeysAreKnown(t *testing.T) {
	if got := undecoded(t, `
[[thrall]]
name = "a"
cmd  = "run"
metadata = { site = "demo", anything = "goes" }

[[thrall]]
name = "b"
cmd  = "run"
[thrall.metadata]
"plc.address" = "10.0.0.1"

[[edge.http]]
name = "api"
addr = ":8080"
route."GET /value" = { thrall = "a", op = "get" }
[edge.http.route."POST /value"]
thrall = "a"
op     = "set"
`); len(got) > 0 {
		t.Fatalf("unknown keys = %q, want none", got)
	}
}

// TestRepositoryManifestsHaveNoUnknownKeys: every example manifest must load without a warning, or the
// warning would teach its readers to ignore it.
func TestRepositoryManifestsHaveNoUnknownKeys(t *testing.T) {
	checked := 0
	root := filepath.Join("..", "..")
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			// Not the repository's own files; resources is a local link some checkouts have.
			if slices.Contains([]string{"node_modules", ".git", ".venv", "resources"}, d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasPrefix(d.Name(), "aether") || filepath.Ext(path) != ".toml" {
			return nil
		}
		var m Manifest
		md, err := toml.DecodeFile(path, &m)
		if err != nil {
			return err
		}
		if got := unknownKeys(md); len(got) > 0 {
			t.Errorf("%s: unknown keys %q", path, got)
		}
		checked++
		return nil
	})
	if err != nil {
		t.Fatalf("walk the repository: %v", err)
	}
	if checked == 0 {
		t.Fatal("no manifest found, so the test checked nothing")
	}
	t.Logf("%d manifests checked", checked)
}
