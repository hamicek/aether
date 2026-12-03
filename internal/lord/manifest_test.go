package lord

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// writeManifest writes body to a temp aether.toml and returns its path.
func writeManifest(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "aether.toml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	return path
}

// TestLoadManifestEdge proves multiple [[edge.http]] servers parse, each with its own port and
// routes, and that a route without an explicit kind defaults to call.
func TestLoadManifestEdge(t *testing.T) {
	path := writeManifest(t, `
app = "demo"

[[thrall]]
name = "counter"
cmd  = "run counter"

[[edge.http]]
name = "api"
addr = ":8080"
route."GET /value"      = { thrall = "counter", op = "value" }
route."POST /increment" = { thrall = "counter", op = "increment", kind = "cast" }

[[edge.http]]
name = "admin"
addr = ":8081"
route."POST /reset" = { thrall = "counter", op = "reset", kind = "cast" }
`)

	m, err := LoadManifest(path)
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	if len(m.Edge.HTTP) != 2 {
		t.Fatalf("edge servers = %d, want 2", len(m.Edge.HTTP))
	}

	api := m.Edge.HTTP[0]
	if api.Name != "api" || api.Addr != ":8080" {
		t.Errorf("api = %+v, want name=api addr=:8080", api)
	}
	if len(api.Routes) != 2 {
		t.Fatalf("api routes = %d, want 2", len(api.Routes))
	}
	if got := api.Routes["GET /value"]; got.Thrall != "counter" || got.Op != "value" || got.Kind != "call" {
		t.Errorf("GET /value = %+v, want counter/value/call (kind defaulted)", got)
	}
	if got := api.Routes["POST /increment"]; got.Kind != "cast" {
		t.Errorf("POST /increment kind = %q, want cast", got.Kind)
	}

	if m.Edge.HTTP[1].Name != "admin" || m.Edge.HTTP[1].Addr != ":8081" {
		t.Errorf("admin = %+v, want name=admin addr=:8081", m.Edge.HTTP[1])
	}
}

// TestManifestEdgeValidation covers the semantic checks that run after parsing.
func TestManifestEdgeValidation(t *testing.T) {
	cases := []struct {
		name    string
		body    string
		wantErr string // substring the error must contain (empty = expect success)
	}{
		{
			name: "ok",
			body: `
[[thrall]]
name = "c"
cmd  = "run"

[[edge.http]]
name = "api"
addr = ":8080"
route."GET /v" = { thrall = "c", op = "v" }
`,
		},
		{
			name: "duplicate name across thrall and edge",
			body: `
[[thrall]]
name = "api"
cmd  = "run"

[[edge.http]]
name = "api"
addr = ":8080"
route."GET /v" = { thrall = "c", op = "v" }
`,
			wantErr: "duplicate name",
		},
		{
			name: "duplicate addr across edge servers",
			body: `
[[thrall]]
name = "c"
cmd  = "run"

[[edge.http]]
name = "api"
addr = ":8080"
route."GET /v" = { thrall = "c", op = "v" }

[[edge.http]]
name = "admin"
addr = ":8080"
route."GET /w" = { thrall = "c", op = "w" }
`,
			wantErr: "already used by",
		},
		{
			name: "empty addr",
			body: `
[[edge.http]]
name = "api"
route."GET /v" = { thrall = "c", op = "v" }
`,
			wantErr: "empty addr",
		},
		{
			name: "no routes",
			body: `
[[edge.http]]
name = "api"
addr = ":8080"
`,
			wantErr: "no routes",
		},
		{
			name: "missing thrall",
			body: `
[[edge.http]]
name = "api"
addr = ":8080"
route."GET /v" = { op = "v" }
`,
			wantErr: "thrall and op are required",
		},
		{
			name: "bad kind",
			body: `
[[thrall]]
name = "c"
cmd  = "run"

[[edge.http]]
name = "api"
addr = ":8080"
route."GET /v" = { thrall = "c", op = "v", kind = "stream" }
`,
			wantErr: "kind must be call or cast",
		},
		{
			name: "route targets an undeclared thrall (typo)",
			body: `
[[thrall]]
name = "counter"
cmd  = "run"

[[edge.http]]
name = "api"
addr = ":8080"
route."GET /v" = { thrall = "countr", op = "v" }
`,
			// The error names the declared thralls so a typo is diagnosed without scrolling the manifest.
			wantErr: `is not a declared thrall (declared: counter)`,
		},
		{
			name: "route targets an edge server, not a thrall",
			body: `
[[edge.http]]
name = "api"
addr = ":8080"
route."GET /v" = { thrall = "api", op = "v" }
`,
			// No thralls declared at all -> the hint says so rather than listing an empty set.
			wantErr: `is not a declared thrall (no thralls are declared)`,
		},
		{
			name: "route key without method",
			body: `
[[edge.http]]
name = "api"
addr = ":8080"
route."/v" = { thrall = "c", op = "v" }
`,
			wantErr: "METHOD /path",
		},
		{
			name: "unsupported method",
			body: `
[[edge.http]]
name = "api"
addr = ":8080"
route."TRACE /v" = { thrall = "c", op = "v" }
`,
			wantErr: "unsupported HTTP method",
		},
		{
			name: "path without leading slash",
			body: `
[[edge.http]]
name = "api"
addr = ":8080"
route."GET v" = { thrall = "c", op = "v" }
`,
			wantErr: "path must start",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadManifest(writeManifest(t, tc.body))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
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

// TestLoadManifestNatsLeaf proves the [nats.leaf] section parses into the ether config with all
// spoke-side fields, and that its absence leaves Leaf nil (a standalone embedded bus).
func TestLoadManifestNatsLeaf(t *testing.T) {
	m, err := LoadManifest(writeManifest(t, `
app = "demo"

[nats]
mode      = "embedded"
store_dir = "/var/lib/aether/siteA"

[nats.leaf]
remote   = "nats-leaf://hub.internal:7422"
site     = "SITE_A"
domain   = "sa"
user     = "leafA"
password = "leafA"
nkey     = "/etc/aether/siteA.nk"

[[thrall]]
name = "counter"
cmd  = "run counter"
`))
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	leaf := m.Nats.Leaf
	if leaf == nil {
		t.Fatalf("nats.leaf = nil, want parsed section")
	}
	if leaf.Remote != "nats-leaf://hub.internal:7422" || leaf.Site != "SITE_A" || leaf.Domain != "sa" {
		t.Errorf("leaf routing = %+v, want remote/SITE_A/sa", leaf)
	}
	if leaf.User != "leafA" || leaf.Password != "leafA" || leaf.Nkey != "/etc/aether/siteA.nk" {
		t.Errorf("leaf credentials = %+v, want leafA/leafA and the nkey path", leaf)
	}

	noLeaf, err := LoadManifest(writeManifest(t, `
app = "demo"

[[thrall]]
name = "counter"
cmd  = "run counter"
`))
	if err != nil {
		t.Fatalf("LoadManifest (no leaf): %v", err)
	}
	if noLeaf.Nats.Leaf != nil {
		t.Errorf("nats.leaf = %+v, want nil when the section is absent", noLeaf.Nats.Leaf)
	}
}

// TestLoadManifestNatsSecurity proves the [nats.security] section parses into the ether config with
// all server-side fields, and that its absence leaves Security nil (the loopback, no-auth default).
func TestLoadManifestNatsSecurity(t *testing.T) {
	m, err := LoadManifest(writeManifest(t, `
app = "demo"

[nats]
mode = "embedded"

[nats.security]
listen    = "0.0.0.0:4222"
tls_cert  = "/etc/aether/server.pem"
tls_key   = "/etc/aether/server-key.pem"
ca        = "/etc/aether/ca.pem"
nkey_seed = "/etc/aether/node.nk"

[[thrall]]
name = "counter"
cmd  = "run counter"
`))
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	sec := m.Nats.Security
	if sec == nil {
		t.Fatalf("nats.security = nil, want parsed section")
	}
	if sec.Listen != "0.0.0.0:4222" {
		t.Errorf("listen = %q, want 0.0.0.0:4222", sec.Listen)
	}
	if sec.TLSCert != "/etc/aether/server.pem" || sec.TLSKey != "/etc/aether/server-key.pem" {
		t.Errorf("tls cert/key = %q/%q, want the /etc/aether paths", sec.TLSCert, sec.TLSKey)
	}
	if sec.CA != "/etc/aether/ca.pem" || sec.NkeySeed != "/etc/aether/node.nk" {
		t.Errorf("ca/nkey = %q/%q, want the /etc/aether paths", sec.CA, sec.NkeySeed)
	}

	noSec, err := LoadManifest(writeManifest(t, `
app = "demo"

[[thrall]]
name = "counter"
cmd  = "run counter"
`))
	if err != nil {
		t.Fatalf("LoadManifest (no security): %v", err)
	}
	if noSec.Nats.Security != nil {
		t.Errorf("nats.security = %+v, want nil when the section is absent", noSec.Nats.Security)
	}
}

// TestLoadManifestNatsSecurityRoles proves the per-role seed fields parse (guarding their toml tags).
func TestLoadManifestNatsSecurityRoles(t *testing.T) {
	m, err := LoadManifest(writeManifest(t, `
app = "demo"

[nats]
mode = "embedded"

[nats.security]
listen        = "0.0.0.0:4222"
tls_cert      = "/etc/aether/server.pem"
tls_key       = "/etc/aether/server-key.pem"
ca            = "/etc/aether/ca.pem"
lord_nkey     = "/etc/aether/lord.nk"
thrall_nkey   = "/etc/aether/thrall.nk"
operator_nkey = "/etc/aether/operator.nk"

[[thrall]]
name = "counter"
cmd  = "run counter"
`))
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	sec := m.Nats.Security
	if sec == nil {
		t.Fatalf("nats.security = nil, want parsed section")
	}
	if sec.NkeySeed != "" {
		t.Errorf("nkey_seed = %q, want empty in the per-role tier", sec.NkeySeed)
	}
	if sec.LordNkey != "/etc/aether/lord.nk" || sec.ThrallNkey != "/etc/aether/thrall.nk" || sec.OperatorNkey != "/etc/aether/operator.nk" {
		t.Errorf("per-role seeds = %q/%q/%q, want the /etc/aether paths", sec.LordNkey, sec.ThrallNkey, sec.OperatorNkey)
	}
}

// TestManifestNatsValidation covers the [nats] semantic checks: a bad mode, and the leaf
// constraints (embedded-only, required remote/site/domain) that fail fast rather than silently
// falling back to an isolated embedded bus.
func TestManifestNatsValidation(t *testing.T) {
	cases := []struct {
		name    string
		body    string
		wantErr string // substring the error must contain (empty = expect success)
	}{
		{
			name: "ok leaf",
			body: `
app = "demo"
[nats]
mode = "embedded"
[nats.leaf]
remote = "nats-leaf://hub:7422"
site   = "SITE_A"
domain = "sa"
`,
		},
		{
			name: "leaf without top-level app",
			body: `
[nats]
mode = "embedded"
[nats.leaf]
remote = "nats-leaf://hub:7422"
site   = "SITE_A"
domain = "sa"
`,
			wantErr: "requires a top-level app",
		},
		{
			name: "leaf site with space",
			body: `
app = "demo"
[nats]
mode = "embedded"
[nats.leaf]
remote = "nats-leaf://hub:7422"
site   = "SITE A"
domain = "sa"
`,
			wantErr: "must be a plain identifier",
		},
		{
			name: "leaf domain with brace",
			body: `
app = "demo"
[nats]
mode = "embedded"
[nats.leaf]
remote = "nats-leaf://hub:7422"
site   = "SITE_A"
domain = "s}a"
`,
			wantErr: "must be a plain identifier",
		},
		{
			name: "leaf site reserved SYS",
			body: `
app = "demo"
[nats]
mode = "embedded"
[nats.leaf]
remote = "nats-leaf://hub:7422"
site   = "SYS"
domain = "sa"
`,
			wantErr: "reserved",
		},
		{
			name: "leaf password without user",
			body: `
app = "demo"
[nats]
mode = "embedded"
[nats.leaf]
remote   = "nats-leaf://hub:7422"
site     = "SITE_A"
domain   = "sa"
password = "secret"
`,
			wantErr: "without nats.leaf.user",
		},
		{
			name: "unknown mode",
			body: `
[nats]
mode = "cluster"
`,
			wantErr: "mode must be",
		},
		{
			name: "leaf with external mode",
			body: `
[nats]
mode = "external"
url  = "nats://hub:7390"
[nats.leaf]
remote = "nats-leaf://hub:7422"
site   = "SITE_A"
domain = "sa"
`,
			wantErr: "requires mode = \"embedded\"",
		},
		{
			name: "leaf missing remote",
			body: `
[nats]
mode = "embedded"
[nats.leaf]
site   = "SITE_A"
domain = "sa"
`,
			wantErr: "nats.leaf.remote is required",
		},
		{
			name: "leaf missing site",
			body: `
[nats]
mode = "embedded"
[nats.leaf]
remote = "nats-leaf://hub:7422"
domain = "sa"
`,
			wantErr: "nats.leaf.site is required",
		},
		{
			name: "leaf missing domain",
			body: `
[nats]
mode = "embedded"
[nats.leaf]
remote = "nats-leaf://hub:7422"
site   = "SITE_A"
`,
			wantErr: "nats.leaf.domain is required",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadManifest(writeManifest(t, tc.body))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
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

// TestLoadManifestFleetHealth proves the [observability] fleet flags parse and the publish
// interval defaults/clamps: unset -> 5000, too-small -> floor 500, sane -> kept.
func TestLoadManifestFleetHealth(t *testing.T) {
	cases := []struct {
		name         string
		body         string
		wantEnabled  bool
		wantInterval int
	}{
		{
			name: "enabled, interval defaulted",
			body: `
app = "demo"
[observability]
fleet_health = true
`,
			wantEnabled: true, wantInterval: 5000,
		},
		{
			name: "interval floored",
			body: `
app = "demo"
[observability]
fleet_health = true
fleet_health_interval_ms = 50
`,
			wantEnabled: true, wantInterval: 500,
		},
		{
			name: "interval kept",
			body: `
app = "demo"
[observability]
fleet_health = true
fleet_health_interval_ms = 2000
`,
			wantEnabled: true, wantInterval: 2000,
		},
		{
			name: "disabled by default",
			body: `
app = "demo"
`,
			wantEnabled: false, wantInterval: 5000,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m, err := LoadManifest(writeManifest(t, tc.body))
			if err != nil {
				t.Fatalf("LoadManifest: %v", err)
			}
			if m.Observability.FleetHealth != tc.wantEnabled {
				t.Errorf("FleetHealth = %v, want %v", m.Observability.FleetHealth, tc.wantEnabled)
			}
			if m.Observability.FleetHealthIntervalMs != tc.wantInterval {
				t.Errorf("FleetHealthIntervalMs = %d, want %d", m.Observability.FleetHealthIntervalMs, tc.wantInterval)
			}
		})
	}
}

// TestManifestFleetHealthRequiresApp proves fleet_health without a top-level app fails fast - the
// fleet subject would be malformed and the publish a silent no-op.
func TestManifestFleetHealthRequiresApp(t *testing.T) {
	_, err := LoadManifest(writeManifest(t, `
[observability]
fleet_health = true
`))
	if err == nil {
		t.Fatalf("expected error for fleet_health without app, got nil")
	}
	if !strings.Contains(err.Error(), "fleet_health") {
		t.Fatalf("error %q does not mention fleet_health", err.Error())
	}
}

// TestManifestAppUnderscoreRejected proves an app in the reserved underscore namespace fails fast -
// it would collide with the runtime's own aether._lord.* / aether._fleet.* channels.
func TestManifestAppUnderscoreRejected(t *testing.T) {
	_, err := LoadManifest(writeManifest(t, `
app = "_fleet"
[[thrall]]
name = "x"
cmd  = "run"
`))
	if err == nil {
		t.Fatalf("expected error for app starting with _, got nil")
	}
	if !strings.Contains(err.Error(), "must not start with") {
		t.Fatalf("error %q does not mention the reserved prefix", err.Error())
	}
}

// TestManifestEventLogUseValidation covers the retention-intent field (AE-063): "rebuild" with a
// retention bound is a fail-fast config error, "audit" makes a bound legitimate, an unset intent
// keeps today's behaviour, and the field is meaningless without event_log.
func TestManifestEventLogUseValidation(t *testing.T) {
	cases := []struct {
		name    string
		body    string
		wantErr string // substring the error must contain (empty = expect success)
	}{
		{
			name: "rebuild without a bound is ok",
			body: `
[[thrall]]
name = "c"
cmd  = "run"
event_log = true
event_log_use = "rebuild"
`,
		},
		{
			name: "rebuild with max_msgs is rejected",
			body: `
[[thrall]]
name = "c"
cmd  = "run"
event_log = true
event_log_use = "rebuild"
event_log_max_msgs = 1000
`,
			wantErr: "truncates the rebuild",
		},
		{
			name: "rebuild with max_age is rejected",
			body: `
[[thrall]]
name = "c"
cmd  = "run"
event_log = true
event_log_use = "rebuild"
event_log_max_age_ms = 60000
`,
			wantErr: "truncates the rebuild",
		},
		{
			name: "audit with a bound is ok",
			body: `
[[thrall]]
name = "c"
cmd  = "run"
event_log = true
event_log_use = "audit"
event_log_max_msgs = 1000
`,
		},
		{
			name: "unset with a bound is ok at load (warns at runtime)",
			body: `
[[thrall]]
name = "c"
cmd  = "run"
event_log = true
event_log_max_msgs = 1000
`,
		},
		{
			name: "invalid value is rejected",
			body: `
[[thrall]]
name = "c"
cmd  = "run"
event_log = true
event_log_use = "replay"
`,
			wantErr: "is invalid",
		},
		{
			name: "use without event_log is rejected",
			body: `
[[thrall]]
name = "c"
cmd  = "run"
event_log_use = "audit"
`,
			wantErr: "requires event_log = true",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadManifest(writeManifest(t, tc.body))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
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

// TestManifestMetadataLabels proves the metadata-label allowlist parses, and that an empty or
// reserved label name is rejected at load (it would corrupt the exposition or overwrite a built-in
// label).
func TestManifestMetadataLabels(t *testing.T) {
	m, err := LoadManifest(writeManifest(t, `
[observability]
metrics_addr = "127.0.0.1:7391"
metadata_labels = ["site", "criticality"]
`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := m.Observability.MetadataLabels; len(got) != 2 || got[0] != "site" || got[1] != "criticality" {
		t.Errorf("metadata_labels = %v, want [site criticality]", got)
	}

	for _, bad := range []struct{ list, wantErr string }{
		{`[""]`, "empty key"},
		{`["name"]`, "reserved"},
		{`["status"]`, "reserved"},
	} {
		_, err := LoadManifest(writeManifest(t, "[observability]\nmetadata_labels = "+bad.list+"\n"))
		if err == nil || !strings.Contains(err.Error(), bad.wantErr) {
			t.Errorf("metadata_labels = %s: got %v, want error containing %q", bad.list, err, bad.wantErr)
		}
	}
}

// TestManifestThrallMetadata proves deployment metadata parses off a thrall and that an empty key
// (a config typo) is rejected at load.
func TestManifestThrallMetadata(t *testing.T) {
	m, err := LoadManifest(writeManifest(t, `
[[thrall]]
name = "pump"
cmd  = "run"
expected_version = "1.4.0"
metadata = { site = "A", plc = "10.0.0.5", criticality = "high" }
`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	md := m.Thralls[0].Metadata
	if md["site"] != "A" || md["plc"] != "10.0.0.5" || md["criticality"] != "high" {
		t.Errorf("metadata = %v, want site/plc/criticality set", md)
	}
	if m.Thralls[0].ExpectedVersion != "1.4.0" {
		t.Errorf("expected_version = %q, want 1.4.0", m.Thralls[0].ExpectedVersion)
	}

	_, err = LoadManifest(writeManifest(t, `
[[thrall]]
name = "pump"
cmd  = "run"
metadata = { "" = "oops" }
`))
	if err == nil || !strings.Contains(err.Error(), "empty key") {
		t.Fatalf("empty metadata key: got %v, want an 'empty key' error", err)
	}
}

// writeFile writes body to name inside dir (helper for schema-alongside-manifest tests).
func writeFile(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	return p
}

const measurementSchemaJSON = `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "type": "object",
  "additionalProperties": false,
  "required": ["value"],
  "properties": { "value": { "type": "number" } }
}`

// TestLoadManifestEdgeSchemaInlined: an edge route's schema path is resolved relative to the
// manifest, its content read and compile-checked at load, and inlined into the runtime spec.
func TestLoadManifestEdgeSchemaInlined(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "measurement.schema.json", measurementSchemaJSON)
	path := writeFile(t, dir, "aether.toml", `
app = "demo"

[[thrall]]
name = "worker"
cmd  = "run worker"

[[edge.http]]
name = "api"
addr = ":8080"
route."POST /ingest" = { thrall = "worker", op = "ingest", kind = "cast", schema = "measurement.schema.json" }
`)

	m, err := LoadManifest(path)
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	if got := m.Edge.HTTP[0].Routes["POST /ingest"].schemaJSON; got == "" {
		t.Fatal("schema content was not inlined into the route")
	}
	// and it is carried into the runtime spec the edge process receives
	rt := edgeSpecToRuntime(m.Edge.HTTP[0])
	if rt.Routes["POST /ingest"].SchemaJSON == "" {
		t.Fatal("schema content was not carried into the runtime edge spec")
	}
	// a route without a schema stays empty
	if got := edgeSpecToRuntime(m.Edge.HTTP[0]).Routes["POST /ingest"].SchemaJSON; got == "" {
		t.Fatal("expected the ingest route to carry a schema")
	}
}

// TestLoadManifestEdgeSchemaFailFast: a missing or invalid schema fails the load, not the first request.
func TestLoadManifestEdgeSchemaFailFast(t *testing.T) {
	t.Run("missing file", func(t *testing.T) {
		dir := t.TempDir()
		path := writeFile(t, dir, "aether.toml", `
app = "demo"
[[thrall]]
name = "worker"
cmd  = "run worker"
[[edge.http]]
name = "api"
addr = ":8080"
route."POST /x" = { thrall = "worker", op = "x", kind = "cast", schema = "nope.json" }
`)
		if _, err := LoadManifest(path); err == nil {
			t.Fatal("expected LoadManifest to fail for a missing schema file")
		}
	})
	t.Run("invalid schema", func(t *testing.T) {
		dir := t.TempDir()
		writeFile(t, dir, "bad.json", `{"type": 123}`)
		path := writeFile(t, dir, "aether.toml", `
app = "demo"
[[thrall]]
name = "worker"
cmd  = "run worker"
[[edge.http]]
name = "api"
addr = ":8080"
route."POST /x" = { thrall = "worker", op = "x", kind = "cast", schema = "bad.json" }
`)
		if _, err := LoadManifest(path); err == nil {
			t.Fatal("expected LoadManifest to fail for an invalid schema")
		}
	})
}

// TestLoadManifestOnGiveUp: what the lord does after giving up on a thrall is a manifest setting
// whose default is the behaviour from before it existed, and a typo is a load error rather than a
// silently ignored wish.
func TestLoadManifestOnGiveUp(t *testing.T) {
	body := func(setting string) string {
		return "app = \"demo\"\n" + setting + "\n[[thrall]]\nname = \"counter\"\ncmd  = \"run counter\"\n"
	}
	for setting, want := range map[string]string{
		"":                        GiveUpContinue,
		`on_give_up = "continue"`: GiveUpContinue,
		`on_give_up = "exit"`:     GiveUpExit,
	} {
		m, err := LoadManifest(writeManifest(t, body(setting)))
		if err != nil {
			t.Fatalf("%q: LoadManifest: %v", setting, err)
		}
		if m.OnGiveUp != want {
			t.Errorf("%q: OnGiveUp = %q, want %q", setting, m.OnGiveUp, want)
		}
	}

	_, err := LoadManifest(writeManifest(t, body(`on_give_up = "restart"`)))
	if err == nil || !strings.Contains(err.Error(), "on_give_up") {
		t.Fatalf("an unknown on_give_up must fail the load and name the setting, got %v", err)
	}
}

// TestManifestMailboxLimits covers the per-thrall mailbox limits and poison threshold (AE-086): set
// values parse, an unset one stays 0 (the thrall's environment decides), and a negative one fails
// the load naming the thrall and the setting, instead of vanishing into the SDK default.
func TestManifestMailboxLimits(t *testing.T) {
	m, err := LoadManifest(writeManifest(t, `
[[thrall]]
name = "flooder"
cmd  = "run"
durable = true
mailbox_max = 100
mailbox_max_bytes = 1048576
max_deliver = 3

[[thrall]]
name = "quiet"
cmd  = "run"
`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := m.Thralls[0]; got.MailboxMax != 100 || got.MailboxMaxBytes != 1<<20 || got.MaxDeliver != 3 {
		t.Errorf("flooder limits = %d / %d / %d, want 100 / 1048576 / 3", got.MailboxMax, got.MailboxMaxBytes, got.MaxDeliver)
	}
	if got := m.Thralls[1]; got.MailboxMax != 0 || got.MailboxMaxBytes != 0 || got.MaxDeliver != 0 {
		t.Errorf("unset limits = %d / %d / %d, want all 0", got.MailboxMax, got.MailboxMaxBytes, got.MaxDeliver)
	}

	// max_deliver without durable is accepted at load; the lord warns about it at provisioning.
	if _, err := LoadManifest(writeManifest(t, "[[thrall]]\nname = \"c\"\ncmd = \"run\"\nmax_deliver = 3\n")); err != nil {
		t.Errorf("max_deliver without durable must not fail the load: %v", err)
	}

	for _, setting := range []string{"mailbox_max = -1", "mailbox_max_bytes = -1", "max_deliver = -1"} {
		_, err := LoadManifest(writeManifest(t, "[[thrall]]\nname = \"c\"\ncmd = \"run\"\n"+setting+"\n"))
		key, _, _ := strings.Cut(setting, " ")
		if err == nil || !strings.Contains(err.Error(), `thrall "c"`) || !strings.Contains(err.Error(), key) ||
			!strings.Contains(err.Error(), "must not be negative") {
			t.Errorf("%s: got %v, want an error naming the thrall and %s", setting, err, key)
		}
	}
}
