package lord

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/internal/wire"
)

// What the lord does when a process cannot be started. With `sh -c` that practically never happened
// (the shell starts and reports a missing program as its exit status); with an exec argv or a launcher
// the program itself is what the lord starts, and it may be gone or unrunnable.

// removableProgram is the probe under a path of its own, so a test can take the program away from
// under a running lord and put it back.
type removableProgram struct {
	path string
	exe  string
}

func newRemovableProgram(t *testing.T) *removableProgram {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	p := &removableProgram{path: filepath.Join(t.TempDir(), "probe"), exe: exe}
	p.restore(t)
	return p
}

func (p *removableProgram) restore(t *testing.T) {
	t.Helper()
	if err := os.Symlink(p.exe, p.path); err != nil {
		t.Fatalf("link the program: %v", err)
	}
}

func (p *removableProgram) remove(t *testing.T) {
	t.Helper()
	if err := os.Remove(p.path); err != nil {
		t.Fatalf("remove the program: %v", err)
	}
}

func (p *removableProgram) exec() []string { return []string{p.path, probeArg} }

// registryEntry reads the thrall's current registry entry.
func registryEntry(t *testing.T, nc *nats.Conn, name string) registry.Entry {
	t.Helper()
	reg, err := registry.Open(nc)
	if err != nil {
		t.Fatalf("registry.Open: %v", err)
	}
	e, ok, err := reg.Get(name)
	if err != nil || !ok {
		t.Fatalf("registry entry of %q: present=%v err=%v", name, ok, err)
	}
	return e
}

// totalRestarts sums the restarts the lord counted, whichever thrall they were charged to.
func totalRestarts(l *Lord) uint64 {
	var n uint64
	for _, m := range l.metrics.snapshot() {
		n += m.Restarts
	}
	return n
}

// TestMissingProgramIsGivenUpOn: a thrall whose program disappears while it runs cannot be started
// again after its next crash. The lord treats each failed start as a crash and gives up within the
// restart intensity, for a local thrall and a singleton alike, instead of leaving the thrall down
// unseen; with on_give_up = "exit" the node ends.
func TestMissingProgramIsGivenUpOn(t *testing.T) {
	for _, scope := range []string{"local", "singleton"} {
		for _, onGiveUp := range []string{GiveUpContinue, GiveUpExit} {
			t.Run(scope+"/"+onGiveUp, func(t *testing.T) {
				prog := newRemovableProgram(t)
				eth := startEmbedded(t)
				saw := lifecycle(t, eth)
				l := startLord(t, eth, &Manifest{
					App: "startfail", Strategy: "one_for_one", OnGiveUp: onGiveUp,
					RestartIntensity: Intensity{Max: 2, WithinMs: 60000},
					Thralls:          []ThrallSpec{{Name: "w", Exec: prog.exec(), Restart: "permanent", Scope: scope}},
				})
				waitReady(t, eth, "w")

				prog.remove(t)
				cast(t, eth.Conn(), "startfail", "w", "crash")

				waitFor(t, 15*time.Second, "the lord gives up on the thrall", func() bool { return saw("gave_up", "w") })
				if !saw("down", "w") {
					t.Error("a failed start must be reported as a down event")
				}
				if got := l.metrics.snapshot()["w"].GaveUp; got != 1 {
					t.Errorf("aether_gave_up_total = %d, want 1", got)
				}
				if e := registryEntry(t, eth.Conn(), "w"); e.Status != "down" || e.PID != 0 {
					t.Errorf("registry entry = %q pid %d, want the thrall down", e.Status, e.PID)
				}

				if onGiveUp == GiveUpContinue {
					select {
					case err := <-l.Failed():
						t.Fatalf("the lord failed with on_give_up = continue: %v", err)
					case <-time.After(500 * time.Millisecond):
					}
					return
				}
				select {
				case err := <-l.Failed():
					var gaveUp *GaveUpError
					if !errors.As(err, &gaveUp) || gaveUp.Thrall != "w" {
						t.Fatalf("failure = %v, want a GaveUpError naming w", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("the lord did not fail after giving up on the thrall")
				}
			})
		}
	}
}

// TestMissingProgramComesBack: a program that returns before the restart intensity runs out (a deploy
// replacing it, say) is started by the next attempt and the thrall is back.
func TestMissingProgramComesBack(t *testing.T) {
	for _, scope := range []string{"local", "singleton"} {
		t.Run(scope, func(t *testing.T) {
			prog := newRemovableProgram(t)
			eth := startEmbedded(t)
			saw := lifecycle(t, eth)
			l := startLord(t, eth, &Manifest{
				App: "startfail", Strategy: "one_for_one",
				RestartIntensity: Intensity{Max: 100, WithinMs: 60000},
				Thralls:          []ThrallSpec{{Name: "w", Exec: prog.exec(), Restart: "permanent", Scope: scope}},
			})
			nc := eth.Conn()
			waitReady(t, eth, "w")
			pid := callInt(t, nc, "startfail", "w", "pid")

			prog.remove(t)
			cast(t, nc, "startfail", "w", "crash")
			ch := l.childByName("w")
			waitFor(t, 10*time.Second, "several failed starts", func() bool { return ch.failedStartsWithin(time.Minute) >= 2 })
			prog.restore(t)

			waitFor(t, 10*time.Second, "the thrall is back under a new pid", func() bool {
				v, ok := tryCallInt(nc, "startfail", "w", "pid")
				return ok && v != pid
			})
			if saw("gave_up", "w") {
				t.Error("the lord gave up although the program came back in time")
			}
		})
	}
}

// TestCrashingSingletonIsNotGivenUpOn: only failed starts count against a singleton. One that starts
// and crashes is retried for as long as the lord runs, as it always was.
func TestCrashingSingletonIsNotGivenUpOn(t *testing.T) {
	eth := startEmbedded(t)
	saw := lifecycle(t, eth)
	crashing := crashLoop("w")
	crashing.Scope = "singleton"
	l := startLord(t, eth, &Manifest{
		App: "startfail", Strategy: "one_for_one",
		RestartIntensity: Intensity{Max: 1, WithinMs: 60000},
		Thralls:          []ThrallSpec{crashing},
	})
	ch := l.childByName("w")
	waitFor(t, 15*time.Second, "more restarts than the intensity allows", func() bool { return ch.restartsWithin(time.Minute) >= 4 })
	if saw("gave_up", "w") {
		t.Error("the lord gave up on a singleton that starts and crashes")
	}
}

// TestFailedGroupMembersDoNotHoldTheGroup: when members of a one_for_all group cannot be started, the
// rest of the group still is, and the failures add one group restart per round, not one per member.
func TestFailedGroupMembersDoNotHoldTheGroup(t *testing.T) {
	prog := newRemovableProgram(t)
	eth := startEmbedded(t)
	saw := lifecycle(t, eth)
	l := startLord(t, eth, &Manifest{
		App: "startfail", Strategy: "one_for_all",
		RestartIntensity: Intensity{Max: 2, WithinMs: 60000},
		Thralls: []ThrallSpec{
			{Name: "first", Exec: probeExec(t), Restart: "permanent", Scope: "local"},
			{Name: "gone-1", Exec: prog.exec(), Restart: "permanent", Scope: "local"},
			{Name: "gone-2", Exec: prog.exec(), Restart: "permanent", Scope: "local"},
			{Name: "last", Exec: probeExec(t), Restart: "permanent", Scope: "local"},
		},
	})
	nc := eth.Conn()
	for _, name := range []string{"first", "gone-1", "gone-2", "last"} {
		waitReady(t, eth, name)
	}

	prog.remove(t)
	cast(t, nc, "startfail", "first", "crash")
	waitFor(t, 30*time.Second, "the lord gives up on both members", func() bool {
		return saw("gave_up", "gone-1") && saw("gave_up", "gone-2")
	})

	for _, name := range []string{"first", "last"} {
		waitFor(t, 10*time.Second, name+" answers after the group restarts", func() bool {
			_, ok := tryCallInt(nc, "startfail", name, "pid")
			return ok
		})
	}
	// The crash of first restarts the group once, the round of failures after it once more; the next
	// round is over the intensity (start, two failed restarts > max 2).
	if got := totalRestarts(l); got != 2 {
		t.Errorf("group restarts = %d, want 2: one for the crash and one for the first round of failed starts", got)
	}
}

// TestFailedStartOfATemporaryThrallIsNotRetried: a failed start obeys the restart policy like an exit
// does. A temporary thrall restarted along with its group gets that one attempt.
func TestFailedStartOfATemporaryThrallIsNotRetried(t *testing.T) {
	prog := newRemovableProgram(t)
	eth := startEmbedded(t)
	saw := lifecycle(t, eth)
	l := startLord(t, eth, &Manifest{
		App: "startfail", Strategy: "one_for_all",
		RestartIntensity: Intensity{Max: 5, WithinMs: 60000},
		Thralls: []ThrallSpec{
			{Name: "keep", Exec: probeExec(t), Restart: "permanent", Scope: "local"},
			{Name: "once", Exec: prog.exec(), Restart: "temporary", Scope: "local"},
		},
	})
	nc := eth.Conn()
	waitReady(t, eth, "keep")
	waitReady(t, eth, "once")
	pid := callInt(t, nc, "startfail", "keep", "pid")

	prog.remove(t)
	cast(t, nc, "startfail", "keep", "crash")
	waitFor(t, 15*time.Second, "the failed start is reported", func() bool { return saw("down", "once") })
	waitFor(t, 10*time.Second, "the group is back", func() bool {
		v, ok := tryCallInt(nc, "startfail", "keep", "pid")
		return ok && v != pid
	})
	time.Sleep(3 * restartBackoff) // longer than a retry would take to show
	if got := totalRestarts(l); got != 1 {
		t.Errorf("group restarts = %d, want 1: a temporary thrall is not restarted for its failed start", got)
	}
	if n := l.childByName("once").failedStartsWithin(time.Minute); n != 1 {
		t.Errorf("failed starts of the temporary thrall = %d, want 1", n)
	}
}

// TestMissingProgramOfADynamicChild: a runtime child whose program disappears is given up on and
// retired like one that crash-loops, and the node carries on even with on_give_up = "exit".
func TestMissingProgramOfADynamicChild(t *testing.T) {
	prog := newRemovableProgram(t)
	eth := startEmbedded(t)
	m := manifest(t, "startfail", "one_for_one", spec("static", "permanent", "local"))
	m.RestartIntensity = Intensity{Max: 2, WithinMs: 60000}
	m.OnGiveUp = GiveUpExit
	l := startLord(t, eth, m)
	nc := eth.Conn()
	waitReady(t, eth, "static")
	if r := spawnDynamic(t, nc, wire.SpawnSpec{Name: "dyn", Exec: prog.exec()}); r.Status != wire.StatusOK {
		t.Fatalf("spawn: %+v", r.Error)
	}
	waitReady(t, eth, "dyn")

	prog.remove(t)
	cast(t, nc, "startfail", "dyn", "crash")
	waitFor(t, 15*time.Second, "the dynamic child is given up on and retired", func() bool { return !childInSlice(l, "dyn") })
	select {
	case err := <-l.Failed():
		t.Fatalf("giving up on a dynamic child ended the node: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
}

// TestRespawnReplacesAChildThatCannotStart: an owner that re-spawns a child whose program is gone gets
// one child, the new one. The replaced child is between two attempts at that moment; it must not come
// up next to its successor when its program returns.
func TestRespawnReplacesAChildThatCannotStart(t *testing.T) {
	prog := newRemovableProgram(t)
	eth := startEmbedded(t)
	m := manifest(t, "startfail", "one_for_one", spec("static", "permanent", "local"))
	m.RestartIntensity = Intensity{Max: 100, WithinMs: 60000}
	l := startLord(t, eth, m)
	nc := eth.Conn()
	waitReady(t, eth, "static")
	if r := spawnDynamic(t, nc, wire.SpawnSpec{Name: "dyn", Exec: prog.exec()}); r.Status != wire.StatusOK {
		t.Fatalf("spawn: %+v", r.Error)
	}
	waitReady(t, eth, "dyn")
	old := l.childByName("dyn")

	prog.remove(t)
	cast(t, nc, "startfail", "dyn", "crash")
	waitFor(t, 10*time.Second, "a failed start", func() bool { return old.failedStartsWithin(time.Minute) >= 1 })

	var started atomic.Int32
	sub, err := nc.Subscribe("test.probe.started", func(m *nats.Msg) {
		if string(m.Data) == "dyn" {
			started.Add(1)
		}
	})
	if err != nil {
		t.Fatalf("subscribe started: %v", err)
	}
	defer func() { _ = sub.Unsubscribe() }()
	_ = nc.Flush()

	if r := spawnDynamic(t, nc, wire.SpawnSpec{Name: "dyn", Exec: probeExec(t)}); r.Status != wire.StatusOK {
		t.Fatalf("re-spawn: %+v", r.Error)
	}
	prog.restore(t)
	waitFor(t, 10*time.Second, "the new child to start", func() bool { return started.Load() >= 1 })
	time.Sleep(4 * restartBackoff) // longer than the replaced child's next attempt would take to show
	if n := started.Load(); n != 1 {
		t.Errorf("%d processes started as dyn, want only the new child", n)
	}
	if old.running() {
		t.Error("the replaced child is running again")
	}
}

// TestFailedStartUpStopsWhatItStarted: when a thrall cannot be started at lord start, Start fails and
// the ones it had started before are stopped by the time it returns - a local thrall, a singleton with
// its own loop, and one waiting out its restart backoff.
func TestFailedStartUpStopsWhatItStarted(t *testing.T) {
	// An executable file the manifest load accepts and the operating system will not run: a script
	// without a #! line, which `cmd` would have handed to a shell.
	script := filepath.Join(t.TempDir(), "run.sh")
	if err := os.WriteFile(script, []byte("echo hi\n"), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}
	eth := startEmbedded(t)
	l, err := New(&Manifest{App: "startfail", Strategy: "one_for_one", Thralls: []ThrallSpec{
		crashLoop("crashing"),
		{Name: "healthy", Exec: probeExec(t), Restart: "permanent", Scope: "local"},
		{Name: "single", Exec: probeExec(t), Restart: "permanent", Scope: "singleton"},
		{Name: "broken", Exec: []string{script}, Restart: "permanent", Scope: "local"},
	}}, eth)
	if err != nil {
		t.Fatalf("lord.New: %v", err)
	}

	err = l.Start(context.Background())
	if err == nil {
		l.Stop()
		t.Fatal("Start succeeded although a thrall cannot be started")
	}
	healthy := l.childByName("healthy").pid()
	if healthy == 0 {
		t.Fatal("the healthy thrall was not started before the broken one, so the test proves nothing")
	}
	if !errors.Is(syscall.Kill(-healthy, 0), syscall.ESRCH) {
		_ = syscall.Kill(-healthy, syscall.SIGKILL)
		t.Error("the healthy thrall outlived the failed start")
	}

	// Nothing may come up afterwards either: not the crashed thrall after its backoff, not the
	// singleton once it gets its lock.
	time.Sleep(3 * restartBackoff)
	if n := l.childByName("crashing").restartsWithin(time.Minute); n != 1 {
		t.Errorf("the crashing thrall was started %d times, want once", n)
	}
	for _, name := range []string{"crashing", "healthy", "single"} {
		if ch := l.childByName(name); ch.running() {
			ch.kill()
			t.Errorf("%s is running after the failed start", name)
		}
	}
}

// TestStopEndsAPendingRestart: a thrall waiting out its backoff when the lord stops is not started
// any more. Its process would come up after the drain had passed it by.
func TestStopEndsAPendingRestart(t *testing.T) {
	for _, scope := range []string{"local", "singleton"} {
		t.Run(scope, func(t *testing.T) {
			eth := startEmbedded(t)
			crashing := crashLoop("w")
			crashing.Scope = scope
			l := startLord(t, eth, &Manifest{App: "startfail", Strategy: "one_for_one", Thralls: []ThrallSpec{crashing}})
			ch := l.childByName("w")
			waitFor(t, 10*time.Second, "the thrall to crash", func() bool {
				return ch.restartsWithin(time.Minute) >= 1 && !ch.running()
			})

			l.Stop()
			starts := ch.restartsWithin(time.Minute)
			time.Sleep(3 * restartBackoff)
			if n := ch.restartsWithin(time.Minute); n != starts {
				t.Errorf("the thrall was started %d more times after Stop", n-starts)
			}
		})
	}
}
