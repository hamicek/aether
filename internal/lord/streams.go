package lord

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
)

// What the lord does with a stream it finds under the name of a durable mailbox or an event log. Somebody
// else may have made or changed it, by mistake or not, and messages then get lost or go elsewhere with
// nobody knowing. So the lord takes over only a stream that treats messages as one of its own would.

// foundStream is the configuration of a stream that was there before the lord wanted to create it.
type foundStream struct {
	nats.StreamConfig

	// Options of newer servers that nats.go drops without a word, so the lord reads the server's answer
	// by itself. The embedded server has none of them.
	AllowMsgTTL       bool   `json:"allow_msg_ttl"`
	AllowMsgCounter   bool   `json:"allow_msg_counter"`
	AllowMsgSchedules bool   `json:"allow_msg_schedules"`
	PersistMode       string `json:"persist_mode"`

	// messages is how many messages the stream holds.
	messages uint64
}

// findStreamTimeout bounds the question whether a stream exists.
const findStreamTimeout = 5 * time.Second

// findStream returns the stream of the given name, or nil when there is none. Any other answer than one of
// the two, and none at all, is an error: a lord that does not know must not go on as if there were none.
func findStream(nc *nats.Conn, name string) (*foundStream, error) {
	reply, err := nc.Request("$JS.API.STREAM.INFO."+name, nil, findStreamTimeout)
	if err != nil {
		return nil, fmt.Errorf("look up stream %q: %w", name, err)
	}
	found, err := parseStreamInfo(reply.Data)
	if err != nil {
		return nil, fmt.Errorf("look up stream %q: %w", name, err)
	}
	return found, nil
}

// parseStreamInfo reads the server's answer to a request for a stream, nil when the stream does not exist.
func parseStreamInfo(answer []byte) (*foundStream, error) {
	var info struct {
		Error  *nats.APIError `json:"error"`
		Config *foundStream   `json:"config"`
		State  struct {
			Messages uint64 `json:"messages"`
		} `json:"state"`
	}
	if err := json.Unmarshal(answer, &info); err != nil {
		return nil, err
	}
	if info.Error != nil {
		if errors.Is(info.Error, nats.ErrStreamNotFound) {
			return nil, nil
		}
		return nil, info.Error
	}
	if info.Config == nil {
		return nil, errors.New("the answer has no configuration")
	}
	info.Config.messages = info.State.Messages
	return info.Config, nil
}

// foreignTraits says in what the stream treats messages otherwise than one the lord creates with the given
// subject and retention, "" when in nothing. What only bounds or places the storage is the operator's to
// set (DESIGN §13d), so it is not among them.
func (s *foundStream) foreignTraits(subject string, retention nats.RetentionPolicy) string {
	var traits []string
	trait := func(present bool, format string, args ...any) {
		if present {
			traits = append(traits, fmt.Sprintf(format, args...))
		}
	}
	trait(!slices.Equal(s.Subjects, []string{subject}), "it receives on %q, not on %q", s.Subjects, subject)
	trait(s.Retention != retention, "its retention is %s, not %s", s.Retention, retention)
	trait(s.RePublish != nil, "it republishes messages")
	trait(s.Mirror != nil, "it mirrors another stream")
	trait(len(s.Sources) > 0, "it takes messages from other streams")
	trait(s.SubjectTransform != nil, "it changes the subjects of messages")
	trait(s.NoAck, "it does not acknowledge messages (no_ack)")
	trait(s.Sealed, "it is sealed")
	trait(s.AllowRollup, "a message may delete those before it (allow_rollup_hdrs)")
	trait(s.AllowMsgTTL, "a message may expire before it is handled (allow_msg_ttl)")
	trait(s.AllowMsgCounter, "it keeps a counter instead of messages (allow_msg_counter)")
	trait(s.AllowMsgSchedules, "a message may be sent on elsewhere (allow_msg_schedules)")
	trait(s.PersistMode == "async", "it may acknowledge a message before it is on disk (persist_mode)")
	return strings.Join(traits, "; ")
}

// purgingLimits names the limits by which the stream deletes old messages and which the manifest has no key
// for, "" when it has none. A limit that makes the stream refuse new messages instead is not among them: the
// sender learns of it.
func (s *foundStream) purgingLimits() string {
	var limits []string
	if s.MaxBytes > 0 && s.Discard == nats.DiscardOld {
		limits = append(limits, fmt.Sprintf("max_bytes=%d", s.MaxBytes))
	}
	if s.MaxMsgsPerSubject > 0 && !s.DiscardNewPerSubject {
		limits = append(limits, fmt.Sprintf("max_msgs_per_subject=%d", s.MaxMsgsPerSubject))
	}
	return strings.Join(limits, ", ")
}

// howToReconcile ends an error about a stream the lord does not take over. The lord itself never changes or
// deletes it: there may be casts or a history in it. How to put it right depends on the option and on where
// the server runs, which is more than an error can say.
const howToReconcile = "the lord leaves it as it is - see \"A stream the lord refuses\" in the README for how to correct it without losing its messages"
