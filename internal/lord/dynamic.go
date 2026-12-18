package lord

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/wire"
)

// handleControl serves the lord's inbound control channel (wire.LordCtl). It runs in a
// NATS callback goroutine; callbacks on a single subject are serialized, so spawn/stop
// requests are handled one at a time. Every reply is a wire reply envelope.
func (l *Lord) handleControl(m *nats.Msg) {
	// The lord may publish anywhere, so it must not let a thrall choose where its answer goes.
	if caller := controlCaller(m.Subject); caller != "" && m.Reply != "" && !wire.IsInboxOf(caller, m.Reply) {
		l.log.Warn("control request dropped: it wants its reply elsewhere than in an inbox of its sender",
			slog.String("name", caller), slog.String("reply", m.Reply))
		return
	}
	var e wire.Envelope
	if json.Unmarshal(m.Data, &e) != nil {
		l.respondErr(m, e, "bad_envelope", "control message is not a valid envelope")
		return
	}
	switch e.Op {
	case wire.OpSpawn:
		var spec wire.SpawnSpec
		if json.Unmarshal(e.Payload, &spec) != nil {
			l.respondErr(m, e, "bad_payload", "spawn payload is not a valid SpawnSpec")
			return
		}
		name, err := l.spawnChild(controlCaller(m.Subject), spec)
		if err != nil {
			l.respondErr(m, e, "spawn_failed", err.Error())
			return
		}
		l.respondOK(m, e, wire.SpawnReply{Name: name})
	case wire.OpStop:
		var s wire.StopSpec
		if json.Unmarshal(e.Payload, &s) != nil {
			l.respondErr(m, e, "bad_payload", "stop payload is not a valid StopSpec")
			return
		}
		if err := l.stopChild(s.Name); err != nil {
			l.respondErr(m, e, "stop_failed", err.Error())
			return
		}
		l.respondOK(m, e, wire.SpawnReply{Name: s.Name})
	default:
		l.respondErr(m, e, "unknown_op", "unknown control op: "+e.Op)
	}
}

// spawnChild starts a thrall at runtime (not from the manifest) and puts it under full
// supervision. It is a local, one_for_one supervised child; it never joins a manifest
// group strategy. Returns the child's name once the process is started. parent is the thrall that
// asked for it, known only with identities on.
func (l *Lord) spawnChild(parent string, spec wire.SpawnSpec) (string, error) {
	if l.stopping() {
		return "", fmt.Errorf("lord is draining")
	}
	if spec.Name == "" {
		return "", errors.New("name is required")
	}
	// The program of an exec argv is not looked up here. Without a launcher a missing one fails the
	// process start below, which refuses the spawn. Behind a launcher it is the launcher that starts,
	// and only it can tell that the program is missing: the spawn succeeds, the launcher exits, and
	// the child goes through its restart policy to a give-up like any child that keeps crashing.
	if err := validateStart(spec.Cmd, spec.Exec); err != nil {
		return "", err
	}
	if err := validateMailboxLimits(spec.MailboxMax, spec.MailboxMaxBytes, spec.MaxDeliver); err != nil {
		return "", err
	}
	if err := validateEventLogUse(spec.EventLog, spec.EventLogUse); err != nil {
		return "", err
	}
	restart := spec.Restart
	if restart == "" {
		restart = "permanent"
	}
	ch := &child{
		spec: ThrallSpec{
			Name:     spec.Name,
			Cmd:      spec.Cmd,
			Exec:     spec.Exec,
			Restart:  restart,
			Scope:    "local",
			Durable:  spec.Durable,
			EventLog: spec.EventLog,

			EventLogUse:           spec.EventLogUse,
			EventLogDedupWindowMs: spec.EventLogDedupWindowMs,

			MailboxMax:      spec.MailboxMax,
			MailboxMaxBytes: spec.MailboxMaxBytes,
			MaxDeliver:      spec.MaxDeliver,

			Calls:  spec.Calls,
			Grants: spec.Grants,
		},
		launcher:     l.manifest.Launcher, // the deployment's, never the request's: no way around it
		natsURL:      l.ether.URL(),
		app:          l.manifest.App,
		caPath:       l.thrallCA,
		nkeySeed:     l.thrallNkeySeed,
		hbIntervalMs: int(l.hbCheckEvery.Milliseconds()), // clamped interval the reaper uses
		lordKey:      l.manifest.App,
		lordEpoch:    l.lordEpoch, // same lord-liveness fencing as static children
		dynamic:      true,
	}

	if err := l.checkChildRights(parent, ch.spec); err != nil {
		return "", err
	}

	// Reserve the name and append atomically. A repeat spawn of a name already under
	// supervision is idempotent: an existing *running* dynamic child of that name makes the
	// spawn a no-op, so an owner may call StartChild blindly from its init to re-establish
	// its topology after a lord restart without risking a duplicate. A name that belongs to
	// a manifest (static) child is a genuine conflict the author must see, not a no-op.
	//
	// A dead dynamic child of that name may still linger in the slice (it gave up on restart
	// intensity, or a temporary/transient child exited without being restarted). That must
	// NOT no-op: the owner is asking to re-establish it, so replace the dead entry with a
	// fresh child below rather than silently doing nothing.
	l.childrenMu.Lock()
	for i, c := range l.children {
		if c.spec.Name != spec.Name {
			continue
		}
		if !c.dynamic {
			l.childrenMu.Unlock()
			return "", fmt.Errorf("a child named %q is defined in the manifest", spec.Name)
		}
		if c.running() {
			l.childrenMu.Unlock()
			l.log.Info("dynamic spawn is a no-op, child already running", slog.String("name", spec.Name))
			return spec.Name, nil
		}
		// Drop the dead entry and fall through to spawn a fresh child in its place. A restart of the
		// dead one may still be pending (its backoff), so retire it or both would run.
		c.retired.Store(true)
		l.withdrawIdentity(c)
		l.children = append(l.children[:i], l.children[i+1:]...)
		l.log.Info("re-spawning a dead dynamic child", slog.String("name", spec.Name))
		break
	}
	if err := l.issueIdentity(ch); err != nil {
		l.childrenMu.Unlock()
		return "", err
	}
	l.children = append(l.children, ch)
	l.childrenMu.Unlock()

	if err := l.provisionChildStreams(ch); err != nil {
		l.removeChild(ch)
		return "", fmt.Errorf("provision streams: %w", err)
	}
	if err := l.startChild(ch); err != nil {
		l.removeChild(ch)
		return "", fmt.Errorf("start: %w", err)
	}
	l.log.Info("dynamically spawned thrall", slog.String("name", spec.Name))
	return spec.Name, nil
}

// stopChild drains and removes a dynamic child at runtime. It refuses static (manifest)
// children - those are owned by the manifest and drained on Stop. Marking retired first
// makes the supervisor loop treat the coming exit as expected, not a crash.
func (l *Lord) stopChild(name string) error {
	l.childrenMu.Lock()
	var target *child
	idx := -1
	for i, c := range l.children {
		if c.spec.Name == name {
			target, idx = c, i
			break
		}
	}
	if target == nil {
		l.childrenMu.Unlock()
		return fmt.Errorf("no child named %q", name)
	}
	if !target.dynamic {
		l.childrenMu.Unlock()
		return fmt.Errorf("%q is a static child (managed by the manifest)", name)
	}
	target.retired.Store(true)
	l.children = append(l.children[:idx], l.children[idx+1:]...)
	l.childrenMu.Unlock()

	target.requestDrain(l.ether.Conn(), defaultGrace)
	l.withdrawIdentity(target)
	l.setStatus(name, 0, "down")
	l.emit("stopped", name, 0)
	l.forgetThrall(name)
	l.log.Info("dynamically stopped thrall", slog.String("name", name))
	return nil
}

// retireDynamic drops a dead dynamic child - one the lord will not restart (it gave up on
// restart-intensity, or a temporary/transient child exited without a restart) - from the
// supervision slice and clears its observability state, the way a controlled stop does. A
// static (manifest) child is left in place: it is owned by the manifest and drained on Stop,
// so this is a no-op for it. removeChild matches by pointer identity, so if a concurrent
// re-spawn already replaced the dead entry with a fresh child of the same name, removeChild
// finds nothing and we must NOT touch the name's observability state - it now belongs to the
// live child. Only clear it when we actually removed our own dead entry.
func (l *Lord) retireDynamic(ch *child) {
	if !ch.dynamic {
		return
	}
	if !l.removeChild(ch) {
		return
	}
	l.setStatus(ch.spec.Name, 0, "down")
	l.forgetThrall(ch.spec.Name)
}

// removeChild drops a child from the slice by pointer identity, reporting whether it was
// found (rollback path when a spawn fails after the name was reserved; retirement of a dead
// child). A miss means the entry was already replaced or removed by a concurrent op.
func (l *Lord) removeChild(ch *child) bool {
	l.childrenMu.Lock()
	defer l.childrenMu.Unlock()
	for i, c := range l.children {
		if c == ch {
			l.children = append(l.children[:i], l.children[i+1:]...)
			l.withdrawIdentity(ch)
			return true
		}
	}
	return false
}

func (l *Lord) respondOK(m *nats.Msg, req wire.Envelope, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		l.respondErr(m, req, "marshal_failed", err.Error())
		return
	}
	_ = m.Respond(mustJSON(wire.Envelope{V: 1, ID: req.ID, Kind: wire.KindReply, Status: "ok", Payload: data}))
}

func (l *Lord) respondErr(m *nats.Msg, req wire.Envelope, typ, message string) {
	_ = m.Respond(mustJSON(wire.Envelope{
		V: 1, ID: req.ID, Kind: wire.KindReply, Status: "error",
		Error: &wire.WireError{Type: typ, Message: message},
	}))
}

// mustJSON marshals a reply envelope; a reply envelope is always valid JSON.
func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}
