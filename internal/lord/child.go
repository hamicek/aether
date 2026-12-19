package lord

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/edge"
	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/lordlease"
	"github.com/hamicek/aether/internal/obs"
	"github.com/hamicek/aether/internal/singleton"
	"github.com/hamicek/aether/internal/wire"
)

const (
	defaultGrace   = 5 * time.Second        // how long to wait for a controlled shutdown after ctl:drain
	sigtermGrace   = 2 * time.Second        // how long to wait after SIGTERM before sending SIGKILL
	restartBackoff = 300 * time.Millisecond // pause before restart (a crash-loop does not burn CPU)
)

// child = a single running thrall process supervised by the lord.
type child struct {
	spec         ThrallSpec
	natsURL      string
	app          string
	caPath       string // TLS CA path injected to the thrall (empty = none)
	nkeySeed     string // nkey seed path injected to the thrall (empty = none)
	hbIntervalMs int    // heartbeat interval (ms) injected so the thrall beats at the configured rate

	// Singleton fencing: set per acquisition before spawn (0 epoch = not a singleton).
	// The thrall verifies this epoch against the KV lock and self-terminates if it loses it.
	singletonKey   string
	singletonEpoch uint64

	// Lord-liveness fencing: set before spawn for EVERY thrall (0 epoch = no lord, e.g. a
	// unit test without a lord). The thrall verifies this epoch against the lord's KV lease
	// and self-terminates if its lord is gone or was replaced.
	lordKey   string
	lordEpoch uint64

	// launcher is the deployment's launcher argv put in front of the process (empty = none). The
	// lord sets it for every child from the manifest; a spawn request cannot touch it.
	launcher []string

	// edgeSpecJSON is the JSON edge.Spec for a built-in edge server (exec = [aether, "_edge"]),
	// injected as AETHER_EDGE_SPEC. Empty for an ordinary thrall.
	edgeSpecJSON string

	// identityKeys and identityRights are the child's own identity on a bus with identities: its nkey
	// seeds and its wire.Rights as JSON (both empty = identities are off).
	identityKeys   ether.Keys
	identityRights string

	dynamic bool        // started at runtime (ctx.StartChild), not from the manifest
	live    atomic.Bool // the process is currently running
	retired atomic.Bool // stopped on purpose (StopChild) or replaced by a re-spawn -> must not be restarted

	mu     sync.Mutex
	cmd    *exec.Cmd
	done   chan struct{} // closed as soon as the current process generation ends
	gen    uint64        // process generation; grows with each spawn (resolves restart races)
	starts []time.Time   // start times used to evaluate the restart-intensity window
	failed []time.Time   // the subset of starts whose process did not come up
}

// env builds the environment injected into a thrall process: the bus address and identity,
// the runtime-child mark, the durable flag, the (paths to) TLS/nkey material for a secured bus, the lord's logging
// configuration so the thrall logs in the same format and level, and the mailbox limits the
// manifest sets. Secrets stay in files - only their paths are passed, never the key material
// itself.
func (c *child) env() []string {
	// The mark of a runtime child and the identity are the lord's word about this process, so one the
	// lord itself inherited (it may run under another lord) is dropped rather than passed on.
	inherited := slices.DeleteFunc(os.Environ(), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return slices.Contains([]string{wire.EnvDynamic, wire.EnvNkey, wire.EnvNkeyStorage, wire.EnvNkeyKV, wire.EnvRights}, name)
	})
	env := append(inherited,
		"AETHER_NATS_URL="+c.natsURL,
		"AETHER_APP="+c.app,
		"AETHER_NAME="+c.spec.Name,
	)
	if c.dynamic {
		env = append(env, wire.EnvDynamic+"=1")
	}
	if c.spec.Durable {
		env = append(env, "AETHER_DURABLE=1")
	}
	if c.caPath != "" {
		env = append(env, "AETHER_NATS_CA="+c.caPath)
	}
	if c.nkeySeed != "" {
		env = append(env, "AETHER_NATS_NKEY_SEED="+c.nkeySeed)
	}
	if c.identityKeys.Bus != "" {
		env = append(env, wire.EnvNkey+"="+c.identityKeys.Bus, wire.EnvRights+"="+c.identityRights)
	}
	if c.identityKeys.Storage != "" {
		env = append(env, wire.EnvNkeyStorage+"="+c.identityKeys.Storage)
	}
	if c.identityKeys.KV != "" {
		env = append(env, wire.EnvNkeyKV+"="+c.identityKeys.KV)
	}
	// Built-in edge server: its route table travels as JSON so the spawned `aether _edge` process
	// configures itself from the same manifest, without re-reading the file.
	if c.edgeSpecJSON != "" {
		env = append(env, edge.EnvSpec+"="+c.edgeSpecJSON)
	}
	// Singleton fencing token: only present for a scope="singleton" thrall holding a lock,
	// so the thrall can verify ownership against the KV bucket independently of the lord.
	if c.singletonEpoch > 0 {
		env = append(env,
			"AETHER_SINGLETON_BUCKET="+singleton.Bucket,
			"AETHER_SINGLETON_KEY="+c.singletonKey,
			"AETHER_SINGLETON_EPOCH="+strconv.FormatUint(c.singletonEpoch, 10),
		)
	}
	// Lord-liveness fencing token: present for every thrall the lord spawns UNLESS it opts out
	// (fencing = false), so the thrall verifies its lord is still alive against the KV lease and
	// self-terminates if it is gone. Opting out (for a harmless orphan on a shared bus) simply
	// withholds the token - the SDK's fencing loop is a no-op without it. Singleton fencing is
	// separate (above) and unaffected.
	if c.lordEpoch > 0 && fencingEnabled(c.spec) {
		env = append(env,
			"AETHER_LORD_BUCKET="+lordlease.Bucket,
			"AETHER_LORD_KEY="+c.lordKey,
			"AETHER_LORD_EPOCH="+strconv.FormatUint(c.lordEpoch, 10),
		)
	}
	for _, key := range []string{obs.EnvLogLevel, obs.EnvLogFormat} {
		if v := os.Getenv(key); v != "" {
			env = append(env, key+"="+v)
		}
	}
	env = append(env, c.mailboxEnv()...)
	// Appended last, so the manifest-configured interval is authoritative: it overrides any
	// AETHER_HEARTBEAT_INTERVAL_MS inherited from the lord's own environment (last value wins),
	// keeping the thrall's beat and the lord's reaper threshold derived from the same source.
	if c.hbIntervalMs > 0 {
		env = append(env, obs.EnvHeartbeatIntervalMs+"="+strconv.Itoa(c.hbIntervalMs))
	}
	return env
}

// mailboxEnv carries the mailbox limits and the poison threshold the manifest (or a spawn request)
// sets for this thrall. Only a set value is injected: an unset one leaves whatever the thrall
// inherits from the lord's own environment in place, so AETHER_MAILBOX_MAX on the lord acts as the
// node's default and the SDK default applies below that. A set value is appended after the
// inherited environment, and the last value of a key wins, so the manifest overrides the node.
func (c *child) mailboxEnv() []string {
	var env []string
	if c.spec.MailboxMax > 0 {
		env = append(env, wire.EnvMailboxMax+"="+strconv.Itoa(c.spec.MailboxMax))
	}
	if c.spec.MailboxMaxBytes > 0 {
		env = append(env, wire.EnvMailboxMaxBytes+"="+strconv.FormatInt(c.spec.MailboxMaxBytes, 10))
	}
	if c.spec.MaxDeliver > 0 {
		env = append(env, wire.EnvMaxDeliver+"="+strconv.Itoa(c.spec.MaxDeliver))
	}
	return env
}

// processArgv is the argv of a thrall's process: the launcher, if any, followed by the thrall's
// exec argv as given (no shell) or its shell command run by `sh -c`. The manifest and the spawn
// request guarantee exactly one of exec and cmd is set.
func processArgv(launcher []string, spec ThrallSpec) []string {
	thrall := spec.Exec
	if len(thrall) == 0 {
		thrall = []string{"sh", "-c", spec.Cmd}
	}
	return append(slices.Clone(launcher), thrall...)
}

// spawn starts a thrall as an OS process with an injected environment. `ctx` is
// the process context (NOT the signal one) - children must not die on SIGINT before
// the graceful drain completes; the final SIGKILL is driven by the lord via cancelling this ctx.
func (c *child) spawn(ctx context.Context) (gen uint64, err error) {
	argv := processArgv(c.launcher, c.spec)
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Env = c.env()
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	// Run the thrall in its own process group. The process the lord starts may not be the thrall
	// itself: with a shell command it is `sh`, with a launcher that does not exec it the launcher,
	// and the real thrall is their child. Killing only the direct child would orphan the thrall (and
	// leave it holding the inherited stdout/stderr). We put the whole tree in one group and signal the
	// group (negative pid) on cancel/drain, so no thrall survives its lord.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// Context cancel (procCancel = hard shutdown) kills the group, not just the direct child;
	// WaitDelay bounds how long Wait blocks on inherited pipes if a process ignores the signal.
	cmd.Cancel = func() error { killGroup(cmd.Process, syscall.SIGKILL); return nil }
	cmd.WaitDelay = sigtermGrace

	done := make(chan struct{})
	c.mu.Lock()
	c.cmd = cmd
	c.done = done
	c.gen++
	gen = c.gen
	c.starts = append(c.starts, time.Now())
	c.mu.Unlock()

	c.live.Store(true)
	if err := cmd.Start(); err != nil {
		c.live.Store(false)
		c.mu.Lock()
		c.failed = append(c.failed, time.Now())
		c.mu.Unlock()
		return gen, err
	}
	return gen, nil
}

// wait blocks until the process ends, closes `done` and returns whether it was an abnormal exit.
func (c *child) wait() (abnormal bool) {
	c.mu.Lock()
	cmd := c.cmd
	done := c.done
	c.mu.Unlock()

	err := cmd.Wait()
	c.live.Store(false)
	close(done)
	return err != nil
}

// currentGen returns the current process generation (to recognize stale exit events).
func (c *child) currentGen() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gen
}

// running reports whether the process is currently running.
func (c *child) running() bool { return c.live.Load() }

// kill hard-terminates the process group (SIGKILL) - used when the lord loses the singleton lock.
func (c *child) kill() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cmd != nil && c.cmd.Process != nil {
		killGroup(c.cmd.Process, syscall.SIGKILL)
	}
}

// killGroup signals the whole process group of a spawned thrall (negative pid). Thralls
// are spawned with Setpgid, so the group holds the direct child (`sh` for a shell command) and
// everything it started; a plain Process.Kill would hit only the direct child and orphan the rest.
func killGroup(proc *os.Process, sig syscall.Signal) {
	if proc == nil {
		return
	}
	_ = syscall.Kill(-proc.Pid, sig)
}

// pid returns the PID of the current process generation (0 if not running).
func (c *child) pid() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cmd != nil && c.cmd.Process != nil {
		return c.cmd.Process.Pid
	}
	return 0
}

// restartsWithin returns the number of starts within the last window (for restart-intensity).
func (c *child) restartsWithin(window time.Duration) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return countWithin(c.starts, window)
}

// failedStartsWithin returns the number of starts within the last window whose process did not come up.
func (c *child) failedStartsWithin(window time.Duration) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return countWithin(c.failed, window)
}

// countWithin returns how many of the times fall within the last window.
func countWithin(times []time.Time, window time.Duration) int {
	cutoff := time.Now().Add(-window)
	n := 0
	for _, t := range times {
		if t.After(cutoff) {
			n++
		}
	}
	return n
}

// requestDrain performs a controlled shutdown: it sends ctl:drain over the ether and waits
// for the thrall to exit on its own (drains the mailbox, calls terminate, disconnects). If it
// does not fit within grace, it escalates to SIGTERM and finally to SIGKILL.
func (c *child) requestDrain(nc *nats.Conn, grace time.Duration) {
	c.mu.Lock()
	done := c.done
	var proc *os.Process
	if c.cmd != nil {
		proc = c.cmd.Process
	}
	name := c.spec.Name
	c.mu.Unlock()
	if done == nil || proc == nil {
		return // the child is not running (e.g. a singleton waiter) - nothing to drain
	}

	msg, _ := json.Marshal(wire.Envelope{V: 1, Kind: wire.KindCtl, Op: "drain"})
	_ = nc.Publish(wire.Ctl(name), msg)
	_ = nc.Flush()

	// 1) wait for a controlled shutdown
	select {
	case <-done:
		return
	case <-time.After(grace):
	}

	// 2) escalation: SIGTERM to the whole group (the process the lord started and all it started)
	killGroup(proc, syscall.SIGTERM)
	select {
	case <-done:
		return
	case <-time.After(sigtermGrace):
	}

	// 3) last resort: SIGKILL to the whole group
	killGroup(proc, syscall.SIGKILL)
	<-done
}
