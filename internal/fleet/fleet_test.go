package fleet

import (
	"encoding/json"
	"reflect"
	"testing"
)

// mailboxKeys are the JSON keys of a thrall's mailbox and durable consumer state in the summary.
var mailboxKeys = []string{
	"mailbox_max", "overloaded", "dropped", "nats_dropped", "poison",
	"durable_backlog", "durable_ack_pending", "durable_redelivered",
}

// thrallJSON marshals one thrall line and decodes it back into a generic map, so a test sees the
// keys exactly as a consumer in another language would.
func thrallJSON(t *testing.T, th ThrallHealth) map[string]any {
	t.Helper()
	data, err := json.Marshal(th)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return out
}

// TestThrallHealthMailboxJSON pins the wire names of the mailbox and durable fields and their
// values, so an aggregator in any language reads the same keys the lord writes.
func TestThrallHealthMailboxJSON(t *testing.T) {
	got := thrallJSON(t, ThrallHealth{
		Name: "flooder", MailboxDepth: 100,
		MailboxMax: 100, Overloaded: 7, Dropped: 12, NatsDropped: 3, Poison: 1,
		DurableBacklog: 120, DurableAckPending: 128, DurableRedelivered: 2,
	})
	want := map[string]float64{
		"mailbox_max": 100, "overloaded": 7, "dropped": 12, "nats_dropped": 3, "poison": 1,
		"durable_backlog": 120, "durable_ack_pending": 128, "durable_redelivered": 2,
	}
	for _, key := range mailboxKeys {
		if got[key] != want[key] {
			t.Errorf("%s = %v, want %v", key, got[key], want[key])
		}
	}
}

// TestThrallHealthMailboxOmittedWhenZero proves a quiet thrall (or one on an SDK that reports no
// mailbox limit) adds none of the new keys, so the summary an older aggregator reads is unchanged.
// The depth is the exception: it predates the bound and stays on the wire even at zero.
func TestThrallHealthMailboxOmittedWhenZero(t *testing.T) {
	got := thrallJSON(t, ThrallHealth{Name: "calm", Status: "ready"})
	for _, key := range mailboxKeys {
		if v, ok := got[key]; ok {
			t.Errorf("zero %s is on the wire as %v, want it omitted", key, v)
		}
	}
	if _, ok := got["mailbox_depth"]; !ok {
		t.Error("mailbox_depth missing at zero, want it kept as before")
	}
}

// TestThrallHealthReadsOlderSummary proves a summary from a lord that predates the mailbox fields
// decodes cleanly, with every new field at zero (no limit reported, nothing turned away).
func TestThrallHealthReadsOlderSummary(t *testing.T) {
	const older = `{"name":"counter","status":"ready","mailbox_depth":3,"processed":10}`
	var th ThrallHealth
	if err := json.Unmarshal([]byte(older), &th); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	want := ThrallHealth{Name: "counter", Status: "ready", MailboxDepth: 3, Processed: 10}
	if !reflect.DeepEqual(th, want) {
		t.Errorf("decoded %+v, want %+v", th, want)
	}
}
