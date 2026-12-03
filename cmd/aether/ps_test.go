package main

import (
	"bytes"
	"testing"
	"time"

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
