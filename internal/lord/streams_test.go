package lord

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/wire"
)

// ownStream is the server's answer about a stream such as the lord creates, with the given options added or
// changed. The rest of it is what a nats-server 2.15 sends.
func ownStream(t *testing.T, options string) *foundStream {
	t.Helper()
	config := map[string]any{}
	for _, part := range []string{`{"name":"S","subjects":["s"],"retention":"workqueue","max_consumers":-1,"max_msgs":-1,
		"max_bytes":-1,"max_age":0,"max_msgs_per_subject":-1,"max_msg_size":-1,"discard":"old","storage":"file",
		"num_replicas":1,"duplicate_window":120000000000,"compression":"none","allow_direct":false,"mirror_direct":false,
		"sealed":false,"deny_delete":false,"deny_purge":false,"allow_rollup_hdrs":false,"consumer_limits":{},
		"allow_msg_ttl":false,"metadata":{"_nats.level":"4","_nats.req.level":"0","_nats.ver":"2.15.4"}}`, options} {
		if err := json.Unmarshal([]byte(part), &config); err != nil {
			t.Fatal(err)
		}
	}
	found, err := parseStreamInfo(mustJSON(map[string]any{"type": "io.nats.jetstream.api.v1.stream_info_response",
		"config": config, "created": "2026-12-19T00:00:00Z", "state": map[string]any{"messages": 7, "bytes": 100}}))
	if err != nil || found == nil {
		t.Fatalf("parse: %v, %v", found, err)
	}
	return found
}

func TestForeignTraits(t *testing.T) {
	for options, want := range map[string]string{
		`{}`:                                 "",
		`{"subjects":["x"]}`:                 `it receives on ["x"], not on "s"`,
		`{"subjects":["s","x"]}`:             `it receives on ["s" "x"], not on "s"`,
		`{"retention":"limits"}`:             "its retention is Limits, not WorkQueue",
		`{"retention":"interest"}`:           "its retention is Interest, not WorkQueue",
		`{"republish":{"dest":"x"}}`:         "republishes",
		`{"mirror":{"name":"x"}}`:            "mirrors",
		`{"sources":[{"name":"x"}]}`:         "from other streams",
		`{"subject_transform":{"dest":"x"}}`: "changes the subjects",
		`{"no_ack":true}`:                    "no_ack",
		`{"sealed":true}`:                    "sealed",
		`{"allow_rollup_hdrs":true}`:         "allow_rollup_hdrs",
		`{"allow_msg_ttl":true}`:             "allow_msg_ttl",
		`{"allow_msg_counter":true}`:         "allow_msg_counter",
		`{"allow_msg_schedules":true}`:       "allow_msg_schedules",
		`{"persist_mode":"async"}`:           "persist_mode",
		// What an operator may set, and what a server adds by itself.
		`{"max_msgs":5,"max_bytes":5,"max_age":5,"max_msgs_per_subject":5,"max_msg_size":5,"discard":"new","max_consumers":5}`:            "",
		`{"num_replicas":3,"placement":{"cluster":"c","tags":["ssd"]},"compression":"s2","storage":"memory"}`:                             "",
		`{"description":"ours","metadata":{"owner":"ops"},"duplicate_window":5,"allow_direct":true,"deny_delete":true,"deny_purge":true}`: "",
		`{"allow_atomic":true,"allow_batched":true,"persist_mode":"default","some_future_option":true}`:                                   "",
	} {
		got := ownStream(t, options).foreignTraits("s", nats.WorkQueuePolicy)
		if (want == "") != (got == "") || !strings.Contains(got, want) || strings.Contains(got, ";") {
			t.Errorf("%s: %q, want %q and nothing else", options, got, want)
		}
	}
	got := ownStream(t, `{"subjects":["x"],"retention":"limits","no_ack":true}`).foreignTraits("s", nats.WorkQueuePolicy)
	if strings.Count(got, ";") != 2 {
		t.Errorf("three differences: %q", got)
	}
}

func TestPurgingLimits(t *testing.T) {
	for options, want := range map[string]string{
		`{}`:                         "",
		`{"max_bytes":100}`:          "max_bytes=100",
		`{"max_msgs_per_subject":3}`: "max_msgs_per_subject=3",
		`{"max_bytes":1,"max_msgs_per_subject":2}`: "max_bytes=1, max_msgs_per_subject=2",
		`{"max_bytes":100,"discard":"new"}`:        "",
		// Discarding new messages for the whole stream still deletes the oldest of a subject.
		`{"max_msgs_per_subject":3,"discard":"new"}`:                                "max_msgs_per_subject=3",
		`{"max_msgs_per_subject":3,"discard":"new","discard_new_per_subject":true}`: "",
	} {
		if got := ownStream(t, options).purgingLimits(); got != want {
			t.Errorf("%s: %q, want %q", options, got, want)
		}
	}
}

func TestFindStream(t *testing.T) {
	nc := startEmbedded(t).Conn()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	if found, err := findStream(nc, "S"); found != nil || err != nil {
		t.Errorf("a stream that does not exist: %v, %v", found, err)
	}
	si, err := js.AddStream(&nats.StreamConfig{Name: "S", Subjects: []string{"s"}, Retention: nats.WorkQueuePolicy,
		RePublish: &nats.RePublish{Source: "s", Destination: "copy"}, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.Publish("s", []byte("x")); err != nil {
		t.Fatal(err)
	}
	found, err := findStream(nc, "S")
	if err != nil || found.messages != 1 || !reflect.DeepEqual(found.StreamConfig, si.Config) {
		t.Errorf("found %+v (%v), want one message and %+v", found, err, si.Config)
	}
}

// An unclear answer must not pass for "there is none".
func TestFindStreamFails(t *testing.T) {
	for _, answer := range []string{``, `{}`, `{"error":{"code":503,"err_code":10008,"description":"not available"}}`} {
		if found, err := parseStreamInfo([]byte(answer)); found != nil || err == nil {
			t.Errorf("%s: %v, %v", answer, found, err)
		}
	}
	var refusal *nats.APIError
	if _, err := parseStreamInfo([]byte(`{"error":{"code":503,"err_code":10008,"description":"not available"}}`)); !errors.As(err, &refusal) {
		t.Errorf("the server's refusal is lost: %v", err)
	}

	nc := startEmbedded(t).Conn()
	nc.Close()
	start := time.Now()
	if found, err := findStream(nc, "S"); found != nil || err == nil || !strings.Contains(err.Error(), `"S"`) {
		t.Errorf("over a closed connection: %v, %v", found, err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("over a closed connection after %s", took)
	}
}

// The lord takes over a stream under the name of its mailbox or event log only when the stream treats
// messages as its own would. A stream it refuses, it does not touch.
func TestTakeOverStream(t *testing.T) {
	const app, name = "take", "jobs"
	log := ThrallSpec{Name: name, EventLog: true}
	mailbox := ThrallSpec{Name: name, Durable: true}
	audit := ThrallSpec{Name: name, EventLog: true, EventLogUse: "audit"}
	rebuilt := ThrallSpec{Name: name, EventLog: true, EventLogUse: "rebuild"}
	for what, c := range map[string]struct {
		spec    ThrallSpec
		change  func(*nats.StreamConfig)
		refused string // what the error says besides the stream, "" = taken over
		warned  string
	}{
		"mailbox of its own":          {spec: mailbox},
		"mailbox on another subject":  {spec: mailbox, change: func(c *nats.StreamConfig) { c.Subjects = []string{"elsewhere"} }, refused: "it receives on"},
		"mailbox that keeps casts":    {spec: mailbox, change: func(c *nats.StreamConfig) { c.Retention = nats.LimitsPolicy }, refused: "its retention is"},
		"mailbox that republishes":    {spec: mailbox, change: func(c *nats.StreamConfig) { c.RePublish = &nats.RePublish{Destination: "copy.>"} }, refused: "it republishes"},
		"mailbox without acks":        {spec: mailbox, change: func(c *nats.StreamConfig) { c.NoAck = true }, refused: "no_ack"},
		"mailbox with limits":         {spec: mailbox, change: func(c *nats.StreamConfig) { c.MaxBytes, c.MaxMsgs, c.Description = 1<<20, 100, "ours" }},
		"event log of its own":        {spec: rebuilt},
		"event log on two subjects":   {spec: log, change: func(c *nats.StreamConfig) { c.Subjects = append(c.Subjects, "elsewhere") }, refused: "it receives on"},
		"event log without consumers": {spec: log, change: func(c *nats.StreamConfig) { c.Retention = nats.InterestPolicy }, refused: "its retention is"},
		"event log that republishes":  {spec: log, change: func(c *nats.StreamConfig) { c.RePublish = &nats.RePublish{Destination: "copy.>"} }, refused: "it republishes"},
		"event log with a size limit": {spec: log, change: func(c *nats.StreamConfig) { c.MaxBytes = 1 << 20 }, warned: "max_bytes=1048576"},
		"audit log with a size limit": {spec: audit, change: func(c *nats.StreamConfig) { c.MaxBytes = 1 << 20 }},
		"rebuilt from with a limit":   {spec: rebuilt, change: func(c *nats.StreamConfig) { c.MaxBytes = 1 << 20 }, refused: "deletes old events (max_bytes=1048576)"},
		"rebuilt from, refuses new":   {spec: rebuilt, change: func(c *nats.StreamConfig) { c.MaxBytes, c.Discard = 1<<20, nats.DiscardNew }},
		"event log in memory":         {spec: rebuilt, change: func(c *nats.StreamConfig) { c.Storage = nats.MemoryStorage }},
	} {
		for _, identities := range []bool{false, true} {
			t.Run(what+map[bool]string{true: ", identities"}[identities], func(t *testing.T) {
				opts := []ether.StartOption{ether.WithApp(app)}
				if identities {
					opts = append(opts, ether.WithIdentities())
				}
				eth, err := ether.Start(context.Background(), ether.Config{Mode: "embedded"}, opts...)
				if err != nil {
					t.Fatal(err)
				}
				defer eth.Stop()
				js, err := eth.State().JetStream()
				if err != nil {
					t.Fatal(err)
				}
				l, err := New(&Manifest{App: app, Strategy: "one_for_one", Identity: Identity{Enabled: identities}, Thralls: []ThrallSpec{c.spec}}, eth)
				if err != nil {
					t.Fatal(err)
				}
				var logged bytes.Buffer
				l.log = slog.New(slog.NewTextHandler(&logged, nil))

				cfg := nats.StreamConfig{Name: wire.EventLogStream(app, name), Subjects: []string{wire.EventLog(app, name)}, Retention: nats.LimitsPolicy}
				if c.spec.Durable {
					cfg = nats.StreamConfig{Name: wire.Stream(app, name), Subjects: []string{l.castSubject(name)}, Retention: nats.WorkQueuePolicy}
				}
				if c.change != nil {
					c.change(&cfg)
				}
				before, err := js.AddStream(&cfg)
				if err != nil {
					t.Fatal(err)
				}
				if err := eth.State().Publish(strings.Replace(cfg.Subjects[0], "*", "x", 1), []byte("{}")); err != nil {
					t.Fatal(err)
				}

				err = l.provisionStreams()
				if c.refused == "" && err != nil {
					t.Errorf("not taken over: %v", err)
				}
				if c.refused != "" && (err == nil || !strings.Contains(err.Error(), c.refused) ||
					!strings.Contains(err.Error(), cfg.Name) || !strings.Contains(err.Error(), howToReconcile)) {
					t.Errorf("error %v, want one about %q of %s", err, c.refused, cfg.Name)
				}
				if got := logged.String(); strings.Contains(got, "not in the manifest") != (c.warned != "") || !strings.Contains(got, c.warned) {
					t.Errorf("want a warning about %q, logged:\n%s", c.warned, got)
				}
				if identities && c.refused == "" && l.readsLogDirectly(c.spec) {
					before.Config.AllowDirect = true // the only way the thrall can read it
				}
				after, err := js.StreamInfo(cfg.Name)
				if err != nil || !after.Created.Equal(before.Created) || !reflect.DeepEqual(after.Config, before.Config) {
					t.Errorf("the stream was %+v, now is %+v (%v)", before, after, err)
				}
				if want := uint64(1); cfg.Retention != nats.InterestPolicy && after.State.Msgs != want {
					t.Errorf("%d messages, want %d", after.State.Msgs, want)
				}
			})
		}
	}
}

// Only a stream that is the lord's own mailbox in all but the subject is replaced after [identity] was
// switched, and the new one keeps what the operator has set on the old one.
func TestReplaceMailboxOfTheOtherSetting(t *testing.T) {
	const app, name = "take", "jobs"
	for _, identities := range []bool{false, true} {
		opts := []ether.StartOption{ether.WithApp(app)}
		if identities {
			opts = append(opts, ether.WithIdentities())
		}
		eth, err := ether.Start(context.Background(), ether.Config{Mode: "embedded"}, opts...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(eth.Stop)
		js, err := eth.State().JetStream()
		if err != nil {
			t.Fatal(err)
		}
		l, err := New(&Manifest{App: app, Strategy: "one_for_one", Identity: Identity{Enabled: identities},
			Thralls: []ThrallSpec{{Name: name, Durable: true}}}, eth)
		if err != nil {
			t.Fatal(err)
		}
		old := nats.StreamConfig{Name: wire.Stream(app, name), Subjects: []string{l.castSubjectOfOtherSetting(name)},
			Retention: nats.WorkQueuePolicy, MaxMsgs: 500, Description: "ours"}

		foreign := old
		foreign.RePublish = &nats.RePublish{Destination: "copy.>"}
		before, err := js.AddStream(&foreign)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.provisionStreams(); err == nil || !strings.Contains(err.Error(), "it republishes") {
			t.Errorf("identities %v, over an empty foreign stream: %v", identities, err)
		}
		if after, err := js.StreamInfo(old.Name); err != nil || !after.Created.Equal(before.Created) {
			t.Errorf("identities %v: the foreign stream was touched: %+v, %v", identities, after, err)
		}

		want, err := js.UpdateStream(&old)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.provisionStreams(); err != nil {
			t.Errorf("identities %v, over an empty mailbox of the other setting: %v", identities, err)
		}
		want.Config.Subjects = []string{l.castSubject(name)}
		if got, err := js.StreamInfo(old.Name); err != nil || !reflect.DeepEqual(got.Config, want.Config) {
			t.Errorf("identities %v: the new mailbox is %+v, want %+v (%v)", identities, got, want, err)
		}
	}
}
