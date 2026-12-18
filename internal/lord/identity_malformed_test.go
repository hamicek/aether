package lord

import (
	"bufio"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nkeys"

	"github.com/hamicek/aether/internal/wire"
	"github.com/hamicek/aether/sdk/go/thrall"
)

// wireConn speaks the protocol of the bus directly, for the messages no client library would send.
type wireConn struct {
	t *testing.T
	net.Conn
	r *bufio.Reader
}

// dialAs signs in with the key a thrall left in keyFile.
func dialAs(t *testing.T, url, keyFile string) *wireConn {
	t.Helper()
	seed, err := os.ReadFile(keyFile)
	if err != nil {
		t.Fatal(err)
	}
	key, err := nkeys.FromSeed(seed)
	if err != nil {
		t.Fatal("the stashed key is not one")
	}
	conn, err := net.Dial("tcp", strings.TrimPrefix(url, "nats://"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	c := &wireConn{t: t, Conn: conn, r: bufio.NewReader(conn)}
	var info struct{ Nonce string }
	if err := json.Unmarshal([]byte(strings.TrimPrefix(c.line(), "INFO ")), &info); err != nil {
		t.Fatal(err)
	}
	sig, err := key.Sign([]byte(info.Nonce))
	if err != nil {
		t.Fatal(err)
	}
	pub, err := key.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(c, "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":1,\"nkey\":%q,\"sig\":%q}\r\n",
		pub, base64.RawURLEncoding.EncodeToString(sig))
	c.flush()
	return c
}

func (c *wireConn) line() string {
	c.t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	s, err := c.r.ReadString('\n')
	if err != nil {
		c.t.Fatal(err)
	}
	return strings.TrimSpace(s)
}

// flush waits until the server has dealt with everything sent, which it must not have refused.
func (c *wireConn) flush() {
	c.t.Helper()
	fmt.Fprint(c, "PING\r\n")
	for {
		switch line := c.line(); {
		case line == "PONG":
			return
		case line == "PING":
			fmt.Fprint(c, "PONG\r\n")
		default:
			c.t.Fatalf("the server says %s", line)
		}
	}
}

func (c *wireConn) send(subject, reply, headers, data string) {
	if reply != "" {
		reply += " "
	}
	fmt.Fprintf(c, "HPUB %s %s%d %d\r\n%s%s\r\n", subject, reply, len(headers), len(headers)+len(data), headers, data)
}

// A thrall with the right to one operation must not be able to silence or stop the thrall it may call,
// whatever it puts in a message. A durable thrall must also get rid of such a message: one that is never
// acknowledged comes back forever, and enough of them keep every other cast out.
func TestIdentityMalformedMessages(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "key")
	stash := fmt.Sprintf(`printf %%s "$%s" > '%s'; `, wire.EnvNkey, keyFile)
	n := startIdentified(t, "idmalformed", ThrallSpec{Name: "plain"}, ThrallSpec{Name: "store", Durable: true},
		ThrallSpec{Name: "rogue", Cmd: stash + identityProbe(t), Calls: []string{"plain:note", "store:note"}})
	rogue := dialAs(t, n.eth.URL(), keyFile)

	// nats.go takes a stored message with a status and no data for a word of the server's, and the Go SDK
	// never gets to acknowledge it.
	inGo := identityProbe(t) == goIdentityProbe(t)

	const crlf = "\r\n"
	const note = `{"v":1,"kind":"cast","op":"note"}`
	// The headers are no part of the envelope, so a cast is handled whatever they say.
	headers := []string{
		"NATS/1.0", "N", crlf, "\x00\xff\xfe", "NATS/1.0 \xff\xff\xff" + crlf + crlf, "NATS/1.0" + crlf + "a", "NATS/1.0" + crlf + "\xff: \xff" + crlf + crlf,
		"NATS/1.0 100 Idle Heartbeat" + crlf + crlf, "NATS/1.0 404 No Messages" + crlf + crlf, "NATS/1.0 408 Request Timeout" + crlf + crlf,
		"NATS/1.0 409 Consumer Deleted" + crlf + crlf, "NATS/1.0 423 Nats-Wrong-Pin-Id" + crlf + crlf, "NATS/1.0 503" + crlf + crlf,
		"NATS/1.0" + crlf + "Status: 404" + crlf + crlf, "NATS/1.0" + crlf + "Status: 100" + crlf + "Nats-Consumer-Stalled: x" + crlf + crlf,
	}
	// These no handler may see.
	envelopes := []string{
		"", "null", "[]", "5", "{", "\xef\xbb\xbf" + note,
		`{"v":1,"kind":"cast","op":"note","deadline":{"toString":1}}`, `{"v":1,"kind":"cast","op":"note","trace":["a"]}`,
		`{"v":1,"kind":"cast","op":"note","id":{"a":1}}`, `{"v":1,"kind":"cast","op":"note","idem":7}`, `{"v":"1","kind":"cast","op":"note"}`,
	}
	for _, target := range []string{"plain", "store"} {
		subject := wire.CastFrom(n.app, target, "rogue", "note")
		before, _ := registryPID(t, n.eth, target)
		for _, h := range headers {
			rogue.send(subject, "", h, note)
			if !inGo || target != "store" {
				rogue.send(subject, "", h, "")
			}
		}
		for _, e := range envelopes {
			rogue.send(subject, "", "NATS/1.0"+crlf+crlf, e)
		}
		rogue.send(subject, "\xff\xfe", "NATS/1.0"+crlf+crlf, note)
		rogue.flush()
		// A cast is stored wherever it wants its reply; a plain one that wants it elsewhere is dropped.
		want := len(headers)
		if target == "store" {
			want++
		}
		waitFor(t, 10*time.Second, target+": the notes", func() bool { return len(n.notes(target)) >= want })
		if got := len(n.notes(target)); got != want {
			t.Errorf("%s took %d notes, want %d", target, got, want)
		}
		if after, ok := registryPID(t, n.eth, target); !ok || after != before {
			t.Errorf("%s was restarted (pid %d, then %d)", target, before, after)
		}
	}
	js, err := n.eth.Conn().JetStream()
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, "every stored cast to be acknowledged", func() bool {
		ci, err := js.ConsumerInfo(wire.Stream(n.app, "store"), "store")
		return err == nil && ci.NumPending == 0 && ci.NumAckPending == 0
	})
}

// Every operation a thrall does not have is unknown to it, also one whose name means something to the
// language it is written in.
func TestIdentityUnknownOperation(t *testing.T) {
	n := startIdentified(t, "idunknown", ThrallSpec{Name: "memory"})
	n.must("memory", "order", nil)
	for _, op := range []string{"constructor", "toString", "valueOf", "hasOwnProperty", "__proto__", "__class__", "nope"} {
		var failed *thrall.CallError
		if out, err := n.ask("memory", op, []any{"reply", []string{"state"}}); !errors.As(err, &failed) || failed.Type != wire.ErrUnknownOp {
			t.Errorf("call of %s: %s, %v", op, out, err)
		}
		if err := n.cli.Cast("memory", op, []string{"state"}); err != nil {
			t.Fatal(err)
		}
	}
	if got := n.notes("memory"); len(got) != 1 || got[0] != "order from _operator" {
		t.Errorf("the state is %v", got)
	}
}
