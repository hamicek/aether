package wire

// Runtime supervision ops carried in a ctl envelope's Op field on the LordCtl channel
// (thrall -> lord). SpawnSpec is the payload for OpSpawn; StopSpec for OpStop.
const (
	OpSpawn = "spawn"
	OpStop  = "stop"
)

// EnvDynamic is set to "1" in the environment of a child started at runtime (OpSpawn), and absent
// from every process the lord starts from its manifest. A launcher needs it: a runtime child's
// AETHER_NAME is chosen by whoever asked for the child, so it is no proof of which thrall this is.
const EnvDynamic = "AETHER_DYNAMIC"

// SpawnSpec is the request payload to start a child at runtime - the subset of a
// manifest thrall relevant to a dynamic child. A dynamic child is always local scope
// and single instance; Replicas and Scope are not part of the runtime API.
type SpawnSpec struct {
	Name string `json:"name"`
	// Cmd is a shell command line (run as `sh -c '<cmd>'`); Exec is an argv run directly, without a
	// shell. Exactly one of them is set.
	Cmd      string   `json:"cmd,omitempty"`
	Exec     []string `json:"exec,omitempty"`
	Restart  string   `json:"restart,omitempty"`   // permanent | transient | temporary (default permanent)
	Durable  bool     `json:"durable,omitempty"`   // true -> casts go through JetStream
	EventLog bool     `json:"event_log,omitempty"` // true -> provision an event-sourcing log for Append/Rebuild
	// EventLogUse is what the log is for, "rebuild" or "audit" (event_log_use in the manifest). On a bus
	// with identities it is required with EventLog: only "rebuild" lets the child read the log back.
	EventLogUse string `json:"event_log_use,omitempty"`
	// EventLogDedupWindowMs sets the event-log stream's duplicate window (0 = default). Within it,
	// two Appends carrying the same Nats-Msg-Id land as one message.
	EventLogDedupWindowMs int64 `json:"event_log_dedup_window_ms,omitempty"`
	// MailboxMax and MailboxMaxBytes bound the child's mailbox (0 = DefaultMailboxMax and
	// DefaultMailboxMaxBytes); MaxDeliver is how many handler starts a durable cast gets before it
	// is given up as poison (0 = DefaultMaxDeliver).
	MailboxMax      int   `json:"mailbox_max,omitempty"`
	MailboxMaxBytes int64 `json:"mailbox_max_bytes,omitempty"`
	MaxDeliver      int   `json:"max_deliver,omitempty"`
	// Calls and Grants are the child's rights on a bus with identities, as in the manifest. They
	// cannot exceed those of the thrall that starts it, except that the child may call it.
	Calls  []string `json:"calls,omitempty"`
	Grants []string `json:"grants,omitempty"`
}

// StopSpec is the request payload to stop a child at runtime.
type StopSpec struct {
	Name string `json:"name"`
}

// SpawnReply is the reply payload for a successful spawn.
type SpawnReply struct {
	Name string `json:"name"`
}
