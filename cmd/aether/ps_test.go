package main

import (
	"bytes"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/hamicek/aether/internal/registry"
)

// psNow is the fixed clock the ps fixtures are rendered against, so the AGE column is stable.
var psNow = time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

// psFixture covers each mailbox state a row can show: a healthy bounded mailbox, one that refused
// calls and dropped casts with the NATS library dropping more, a durable thrall that only dropped
// casts and gave a durable cast up as poison, an idle durable thrall, a thrall on an SDK that reports
// no limit, and a dead thrall with a rollout mismatch and a last error. Out of order on purpose: ps
// sorts by name.
func psFixture() []registry.NamedEntry {
	ago := func(d time.Duration) int64 { return psNow.Add(-d).UnixMilli() }
	return []registry.NamedEntry{
		{Name: "worker", Entry: registry.Entry{Node: "n1", Status: "down", UpdatedMs: ago(30 * time.Second),
			Version: "1.0.0", ExpectedVersion: "1.1.0", LastError: "boom", LastErrorMs: ago(31 * time.Second),
			MailboxMax: 10000}},
		{Name: "legacy", Entry: registry.Entry{PID: 4600, Node: "n1", Status: "ready", UpdatedMs: ago(time.Second),
			MailboxDepth: 2}},
		{Name: "counter", Entry: registry.Entry{PID: 4321, Node: "n1", Status: "ready", UpdatedMs: ago(2 * time.Second),
			Version: "1.2.0", MailboxDepth: 3, MailboxMax: 10000}},
		{Name: "flooder", Entry: registry.Entry{PID: 4400, Node: "n1", Status: "ready", UpdatedMs: ago(time.Second),
			Version: "1.2.0", MailboxDepth: 100, MailboxMax: 100, OverloadedTotal: 7, DroppedTotal: 12, NatsDroppedTotal: 3}},
		{Name: "ledger", Entry: registry.Entry{PID: 4500, Node: "n1", Status: "ready", UpdatedMs: ago(time.Second),
			Version: "2.0.0", MailboxMax: 10000, DroppedTotal: 5, PoisonTotal: 1,
			Durable: true, DurableBacklog: 120, DurableAckPending: 128, DurableRedelivered: 3}},
		{Name: "jobs", Entry: registry.Entry{PID: 4700, Node: "n1", Status: "ready", UpdatedMs: ago(time.Second),
			Version: "2.0.0", MailboxMax: 10000, Durable: true}},
	}
}

// TestPrintPSGolden pins the ps table: the DEPTH column as depth/limit (a dash for an SDK that
// reports no limit), the overloaded marker only for a thrall that turned something away, with the
// NATS library's count only when it is non-zero, and the poison marker before the last error.
func TestPrintPSGolden(t *testing.T) {
	const want = `NAME           PID      STATUS     DEPTH        VERSION    AGE
counter        4321     ready      3/10000      1.2.0      2s
flooder        4400     ready      100/100      1.2.0      1s  ! overloaded (refused 7, dropped 12, nats 3)
jobs           4700     ready      0/10000      2.0.0      1s
ledger         4500     ready      0/10000      2.0.0      1s  ! overloaded (refused 0, dropped 5)  ! poison 1
legacy         4600     ready      -            -          1s
worker         -        down       0/10000      1.0.0      30s  ! version mismatch (want 1.1.0)  ! boom
`
	var buf bytes.Buffer
	printPS(&buf, psFixture(), psNow)
	if got := buf.String(); got != want {
		t.Errorf("ps output:\n%s\nwant:\n%s", got, want)
	}
}

// TestPrintPSEmpty: with nothing in the registry ps says so instead of printing a bare header.
func TestPrintPSEmpty(t *testing.T) {
	var buf bytes.Buffer
	printPS(&buf, nil, psNow)
	if got, want := buf.String(), "(registry empty - is `aether up` running?)\n"; got != want {
		t.Errorf("empty ps output = %q, want %q", got, want)
	}
}

// TestPrintDescribeGolden pins the mailbox and overload lines of describe for each mailbox state:
// a quiet bounded mailbox ("none"), an overloaded one with the NATS library's count, one with a
// poison cast (its own line, singular), and an SDK that reports no limit (a dash instead of a
// depth, as in ps, and no overload line, since such a thrall cannot report one). The durable line shows only for a durable
// thrall, zeros included: an idle durable consumer is a fact worth stating, not an absent one.
func TestPrintDescribeGolden(t *testing.T) {
	// describe prints the last error's time in local time; pin the zone so the output is stable.
	local := time.Local
	time.Local = time.UTC
	t.Cleanup(func() { time.Local = local })

	want := map[string]string{
		"counter": `name         counter
status       ready
pid          4321
node         n1
version      1.2.0
call ops     -
cast ops     -
mailbox      3/10000 messages
overload     none
`,
		"flooder": `name         flooder
status       ready
pid          4400
node         n1
version      1.2.0
call ops     -
cast ops     -
mailbox      100/100 messages
overload     7 calls refused, 12 casts dropped, 3 messages dropped by the NATS library
`,
		"ledger": `name         ledger
status       ready
pid          4500
node         n1
version      2.0.0
call ops     -
cast ops     -
mailbox      0/10000 messages
overload     0 calls refused, 5 casts dropped
durable      backlog 120, unacked 128, redelivered 3
poison       1 durable cast terminated after max_deliver handler starts
`,
		"jobs": `name         jobs
status       ready
pid          4700
node         n1
version      2.0.0
call ops     -
cast ops     -
mailbox      0/10000 messages
overload     none
durable      backlog 0, unacked 0, redelivered 0
`,
		"legacy": `name         legacy
status       ready
pid          4600
node         n1
version      -
call ops     -
cast ops     -
mailbox      - (no limit reported)
`,
		"worker": `name         worker
status       down
node         n1
version      1.0.0
expected     1.1.0
!            rollout mismatch: running 1.0.0, expected 1.1.0
call ops     -
cast ops     -
mailbox      0/10000 messages
overload     none
last error   boom (2026-12-03 11:59:29)
`,
	}
	for _, e := range psFixture() {
		var buf bytes.Buffer
		printDescribe(&buf, e.Name, e.Entry)
		if got := buf.String(); got != want[e.Name] {
			t.Errorf("describe %s:\n%s\nwant:\n%s", e.Name, got, want[e.Name])
		}
	}
}

// controlNoise is what a registry entry could carry to attack the operator's terminal: an ANSI
// colour escape, a carriage return, a newline, a bell and a C1 CSI (U+009B, "ESC [" to some terminals).
const controlNoise = "\x1b[31m\r\n\a\u009b"

// cleanNoise is controlNoise with each control rune swapped for '#': the same number of runes, all
// printable, and a rune ps and describe print nowhere else.
const cleanNoise = "#[31m####"

// noisyEntry is a thrall with noise in the middle of every string ps or describe prints: name,
// status, node, both versions (they differ, so the rollout markers show), op names, a metadata key
// and value, and the last error.
func noisyEntry(noise string) registry.NamedEntry {
	return registry.NamedEntry{Name: "ev" + noise + "il", Entry: registry.Entry{
		PID: 4800, Node: "n" + noise + "1", Status: "re" + noise + "ady", UpdatedMs: psNow.Add(-time.Second).UnixMilli(),
		Version: "1.0" + noise + ".0", ExpectedVersion: "1.1" + noise + ".0",
		CallOps: []string{"g" + noise + "et"}, CastOps: []string{"i" + noise + "nc"},
		Metadata:  map[string]string{"com" + noise + "mit": "ab" + noise + "c"},
		LastError: "boom" + noise + "forged row", LastErrorMs: psNow.Add(-2 * time.Second).UnixMilli(),
		MailboxMax: 10000,
	}}
}

// TestPrintPSAndDescribeStripControlChars: a control character a thrall reported never reaches the
// operator's terminal from ps or describe. Each one becomes a single '?' in place, so a newline in a
// value cannot forge a line and the columns start where they would for the same value without it.
func TestPrintPSAndDescribeStripControlChars(t *testing.T) {
	local := time.Local
	time.Local = time.UTC
	t.Cleanup(func() { time.Local = local })

	views := map[string]func(registry.NamedEntry) string{
		"ps": func(e registry.NamedEntry) string {
			var buf bytes.Buffer
			printPS(&buf, []registry.NamedEntry{e}, psNow)
			return buf.String()
		},
		"describe": func(e registry.NamedEntry) string {
			var buf bytes.Buffer
			printDescribe(&buf, e.Name, e.Entry)
			return buf.String()
		},
	}
	for view, render := range views {
		t.Run(view, func(t *testing.T) {
			noisy, clean := render(noisyEntry(controlNoise)), render(noisyEntry(cleanNoise))

			noisyLines, cleanLines := outputLines(t, noisy), outputLines(t, clean)
			for i, line := range noisyLines {
				if j := strings.IndexFunc(line, unicode.IsControl); j >= 0 {
					t.Errorf("line %d carries control character %U: %q", i+1, []rune(line[j:])[0], line)
				}
			}
			if len(noisyLines) != len(cleanLines) {
				t.Fatalf("control characters changed the line count: %d, clean twin %d\n---\n%s---\n%s",
					len(noisyLines), len(cleanLines), noisy, clean)
			}
			for i := range noisyLines {
				if got, want := columnStarts(noisyLines[i]), columnStarts(cleanLines[i]); !slices.Equal(got, want) {
					t.Errorf("line %d: columns start at %v, clean twin at %v\n%q\n%q", i+1, got, want, noisyLines[i], cleanLines[i])
				}
			}
			if want := strings.ReplaceAll(clean, "#", "?"); noisy != want {
				t.Errorf("output:\n%s\nwant each control character as one '?':\n%s", noisy, want)
			}
		})
	}
}

// outputLines splits rendered output into its lines, failing unless the output ends in a newline.
func outputLines(t *testing.T, out string) []string {
	t.Helper()
	if !strings.HasSuffix(out, "\n") {
		t.Fatalf("output does not end in a newline: %q", out)
	}
	return strings.Split(strings.TrimSuffix(out, "\n"), "\n")
}

// columnStarts returns the rune offsets at which a space-separated column of a line starts.
func columnStarts(line string) []int {
	var starts []int
	prev := ' '
	for i, r := range []rune(line) {
		if r != ' ' && prev == ' ' {
			starts = append(starts, i)
		}
		prev = r
	}
	return starts
}

// TestPlural: a count of one reads in the singular, any other count (zero included) in the plural.
func TestPlural(t *testing.T) {
	for _, c := range []struct {
		n    uint64
		want string
	}{{0, "0 casts"}, {1, "1 cast"}, {2, "2 casts"}} {
		if got := plural(c.n, "cast"); got != c.want {
			t.Errorf("plural(%d) = %q, want %q", c.n, got, c.want)
		}
	}
}
