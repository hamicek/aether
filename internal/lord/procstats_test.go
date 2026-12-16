package lord

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestSamplePSHonorsCanceledContext proves the ps invocation is bound to its context: an
// already-canceled context returns an error without waiting, so a wedged ps cannot outlive a lord
// shutdown or the per-call timeout.
func TestSamplePSHonorsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := samplePS(ctx); err == nil {
		t.Fatal("want an error for an already-canceled context, got nil")
	}
}

func TestParseCPUTime(t *testing.T) {
	cases := map[string]float64{
		"0:00.50":    0.50,
		"117:08.37":  117*60 + 8.37,                 // macOS: MMM:SS.ss (minutes unbounded)
		"01:02:03":   1*3600 + 2*60 + 3,             // Linux: HH:MM:SS
		"2-03:04:05": 2*86400 + 3*3600 + 4*60 + 5,   // Linux: DD-HH:MM:SS
		"":           0,
	}
	for in, want := range cases {
		if got := parseCPUTime(in); math.Abs(got-want) > 0.01 {
			t.Errorf("parseCPUTime(%q) = %v, want %v", in, got, want)
		}
	}
}

// TestParseProcStatsSumsByPgid covers the core reason for aggregating by pgid: a thrall's real
// resource use is the SUM over its process group (sh leader + interpreter grandchild), not a
// single PID.
func TestParseProcStatsSumsByPgid(t *testing.T) {
	// pgid 100 has two processes (sh + interpreter); pgid 200 is alone. Leading spaces mimic ps.
	out := "  100   1024 0:01.00\n" +
		"  100  51200 0:10.00\n" +
		"  200   8192 0:02.00\n"

	agg := parseProcStats(out)
	if len(agg) != 2 {
		t.Fatalf("groups = %d, want 2", len(agg))
	}
	if got, want := agg[100].RSSBytes, int64((1024+51200)*1024); got != want {
		t.Errorf("pgid 100 RSS = %d bytes, want %d (summed over the group)", got, want)
	}
	if got := agg[100].CPUSeconds; math.Abs(got-11.0) > 0.01 {
		t.Errorf("pgid 100 CPU = %v s, want 11.0 (summed)", got)
	}
	if got, want := agg[200].RSSBytes, int64(8192*1024); got != want {
		t.Errorf("pgid 200 RSS = %d bytes, want %d", got, want)
	}
}

// TestParseProcStatsSkipsGarbage: malformed lines (a header, short lines) are skipped, not fatal.
func TestParseProcStatsSkipsGarbage(t *testing.T) {
	out := "PGID  RSS TIME\n" + // a header row (non-numeric) must be ignored
		"  50  2048 0:03.00\n" +
		"garbage\n"
	agg := parseProcStats(out)
	if len(agg) != 1 {
		t.Fatalf("groups = %d, want 1 (garbage skipped)", len(agg))
	}
	if agg[50].RSSBytes != 2048*1024 {
		t.Errorf("pgid 50 RSS = %d", agg[50].RSSBytes)
	}
}

func TestCPUPercent(t *testing.T) {
	// 1 CPU-second over a 2s interval = 50%.
	if got := cpuPercent(10.0, 11.0, 2*time.Second); math.Abs(got-50.0) > 0.01 {
		t.Errorf("cpuPercent(10,11,2s) = %v, want 50", got)
	}
	// 2 CPU-seconds over 2s = 100% (one fully-busy core).
	if got := cpuPercent(0, 2, 2*time.Second); math.Abs(got-100.0) > 0.01 {
		t.Errorf("cpuPercent(0,2,2s) = %v, want 100", got)
	}
	// Zero interval (no previous sample) -> 0, not a divide-by-zero.
	if got := cpuPercent(5, 6, 0); got != 0 {
		t.Errorf("cpuPercent with zero elapsed = %v, want 0", got)
	}
	// CPU-time decrease (a restarted process whose counter reset) -> 0, not negative.
	if got := cpuPercent(100, 1, 2*time.Second); got != 0 {
		t.Errorf("cpuPercent on a counter reset = %v, want 0", got)
	}
}

// fakeProcStatSource is a scripted sampling source that counts its calls; err decides whether the
// next call fails.
type fakeProcStatSource struct {
	name  string
	agg   map[int]procAgg
	err   error
	calls int
}

func (f *fakeProcStatSource) source() procStatSource {
	return procStatSource{name: f.name, sample: func(context.Context) (map[int]procAgg, error) {
		f.calls++
		if f.err != nil {
			return nil, f.err
		}
		return f.agg, nil
	}}
}

// newTestSampler builds a sampler over the given fake sources whose log lands in the returned
// buffer, so a test can count warnings and infos.
func newTestSampler(srcs ...*fakeProcStatSource) (*procStatSampler, *bytes.Buffer) {
	var buf bytes.Buffer
	s := &procStatSampler{log: slog.New(slog.NewTextHandler(&buf, nil))}
	for _, f := range srcs {
		s.sources = append(s.sources, f.source())
	}
	return s, &buf
}

// TestProcStatSamplerFirstSourceWins: a working first source answers and the fallback is never
// run, so on Linux a readable /proc means no ps subprocess at all.
func TestProcStatSamplerFirstSourceWins(t *testing.T) {
	first := &fakeProcStatSource{name: "first", agg: map[int]procAgg{1: {RSSBytes: 10}}}
	second := &fakeProcStatSource{name: "second", agg: map[int]procAgg{2: {RSSBytes: 20}}}
	s, buf := newTestSampler(first, second)

	smp, err := s.sample(context.Background())
	if err != nil {
		t.Fatalf("sample: %v", err)
	}
	if smp.groups[1].RSSBytes != 10 || second.calls != 0 {
		t.Errorf("got %v with %d fallback calls, want the first source's sample and no fallback", smp.groups, second.calls)
	}
	if buf.Len() != 0 {
		t.Errorf("a healthy sample logged %q, want nothing", buf.String())
	}
}

// TestProcStatSamplerFallsBack: a failing first source (no /proc) hands over to the next one
// (ps) quietly, since a sample was still taken.
func TestProcStatSamplerFallsBack(t *testing.T) {
	first := &fakeProcStatSource{name: "first", err: errors.New("not mounted")}
	second := &fakeProcStatSource{name: "second", agg: map[int]procAgg{2: {RSSBytes: 20}}}
	s, buf := newTestSampler(first, second)

	smp, err := s.sample(context.Background())
	if err != nil {
		t.Fatalf("sample: %v", err)
	}
	if smp.groups[2].RSSBytes != 20 {
		t.Errorf("got %v, want the fallback's sample", smp.groups)
	}
	if buf.Len() != 0 {
		t.Errorf("a fallback sample logged %q, want nothing", buf.String())
	}
}

// TestProcStatSamplerWarnsOncePerOutage: when every source fails the sample is an error naming
// each source, and the warning is logged once for the whole outage, not every poll. A recovery
// is logged once, and the next outage warns again.
func TestProcStatSamplerWarnsOncePerOutage(t *testing.T) {
	first := &fakeProcStatSource{name: "procfs", err: errors.New("not mounted")}
	second := &fakeProcStatSource{name: "ps", err: errors.New("executable file not found")}
	s, buf := newTestSampler(first, second)

	for i := 0; i < 3; i++ {
		_, err := s.sample(context.Background())
		if err == nil {
			t.Fatalf("poll %d: want an error when every source fails", i)
		}
		if msg := err.Error(); !strings.Contains(msg, "procfs: not mounted") || !strings.Contains(msg, "ps: executable file not found") {
			t.Errorf("poll %d: error %q does not name each source's failure", i, msg)
		}
	}
	if got := strings.Count(buf.String(), "level=WARN"); got != 1 {
		t.Fatalf("warnings after 3 failed polls = %d, want 1; log:\n%s", got, buf.String())
	}

	second.err = nil
	if _, err := s.sample(context.Background()); err != nil {
		t.Fatalf("sample after recovery: %v", err)
	}
	if _, err := s.sample(context.Background()); err != nil {
		t.Fatalf("second sample after recovery: %v", err)
	}
	if got := strings.Count(buf.String(), "level=INFO"); got != 1 {
		t.Errorf("recovery infos = %d, want 1; log:\n%s", got, buf.String())
	}

	second.err = errors.New("gone again")
	_, _ = s.sample(context.Background())
	_, _ = s.sample(context.Background())
	if got := strings.Count(buf.String(), "level=WARN"); got != 2 {
		t.Errorf("warnings after a second outage = %d, want 2 (one per outage); log:\n%s", got, buf.String())
	}
}

// TestProcStatSamplerQuietOnShutdown: a sample cut short by the lord shutting down is not an
// outage, so it neither warns nor tries the remaining sources.
func TestProcStatSamplerQuietOnShutdown(t *testing.T) {
	first := &fakeProcStatSource{name: "first", err: context.Canceled}
	second := &fakeProcStatSource{name: "second", agg: map[int]procAgg{}}
	s, buf := newTestSampler(first, second)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.sample(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if second.calls != 0 || s.failing || buf.Len() != 0 {
		t.Errorf("shutdown sample: fallback calls %d, failing %v, log %q; want none of them", second.calls, s.failing, buf.String())
	}
}

// procStatsBurnerEnv turns a re-exec of this test binary into a CPU burner for the Linux /proc
// test: the value is how many burners the process group should hold, so "2" starts one more
// (inheriting the process group, like a thrall's interpreter under its sh leader) and both burn.
const procStatsBurnerEnv = "AETHER_PROCSTATS_BURNER"

// procStatsBurnerLifetime bounds a burner that its test failed to kill.
const procStatsBurnerLifetime = 60 * time.Second

// runProcStatsBurnerIfAsked is the seam TestMain calls: it reports false unless this process is a
// burner re-exec, which then burns until killed (or its lifetime ends) and reports true.
func runProcStatsBurnerIfAsked() bool {
	v := os.Getenv(procStatsBurnerEnv)
	if v == "" {
		return false
	}
	if n, err := strconv.Atoi(v); err == nil && n > 1 {
		if exe, err := os.Executable(); err == nil {
			cmd := exec.Command(exe)
			cmd.Env = append(os.Environ(), fmt.Sprintf("%s=%d", procStatsBurnerEnv, n-1))
			_ = cmd.Start() // best effort: the test counts the group's processes itself
		}
	}
	burnCPU(procStatsBurnerLifetime)
	return true
}

// burnCPU keeps a core busy with a large share of both kernel and user time (about two thirds and
// one third), so a sample that dropped either stime or utime would fall well short: it reads
// /dev/zero (the kernel clears the buffer) and then sums a sparse stride of it (user mode).
func burnCPU(d time.Duration) {
	const burnStride = 16
	zero, err := os.Open("/dev/zero")
	if err != nil {
		return
	}
	defer zero.Close()
	buf := make([]byte, 64<<10)
	var sum byte
	for deadline := time.Now().Add(d); time.Now().Before(deadline); {
		if _, err := zero.Read(buf); err != nil {
			return
		}
		for i := 0; i < len(buf); i += burnStride {
			sum += buf[i]
		}
	}
	_ = sum
}

// TestPollProcStatsRestartsCPUBaselineOnSourceChange: the CPU % is a delta between two samples, and
// on Linux ps floors CPU time to whole seconds while /proc does not. A delta across a fallback and
// back (ps 10 s, then /proc 10.7 s) would report a burst that never happened, so a change of source
// starts a fresh baseline (0 %, as for a restarted thrall) and the next delta is real again.
func TestPollProcStatsRestartsCPUBaselineOnSourceChange(t *testing.T) {
	const pgid = 4242
	worker := &child{spec: ThrallSpec{Name: "worker"}, cmd: &exec.Cmd{Process: &os.Process{Pid: pgid}}}
	worker.live.Store(true)
	l := &Lord{appCtx: context.Background(), log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		metrics: newLordMetrics(), children: []*child{worker}}

	procfs := &fakeProcStatSource{name: "/proc"}
	ps := &fakeProcStatSource{name: "ps"}
	sampler := &procStatSampler{sources: []procStatSource{procfs.source(), ps.source()}, log: l.log}
	prev := map[string]cpuSample{}
	start := time.Now()
	poll := func(tick int, viaProcFS bool, cpuSeconds float64) float64 {
		procfs.err, ps.agg = nil, nil
		groups := map[int]procAgg{pgid: {RSSBytes: 1 << 20, CPUSeconds: cpuSeconds}}
		if viaProcFS {
			procfs.agg = groups
		} else {
			procfs.err, ps.agg = errors.New("transient"), groups
		}
		l.pollProcStatsOnce(sampler, prev, start.Add(time.Duration(tick)*2*time.Second))
		return l.metrics.snapshot()["worker"].CPUPercent
	}

	if got := poll(0, true, 9.9); got != 0 {
		t.Errorf("first sample: CPU %v %%, want 0 (no baseline yet)", got)
	}
	if got := poll(1, false, 10); got != 0 {
		t.Errorf("after falling back to ps: CPU %v %%, want 0 (fresh baseline)", got)
	}
	if got := poll(2, true, 10.7); got != 0 {
		t.Errorf("back on /proc: CPU %v %%, want 0 (fresh baseline), not a delta against the floored ps value", got)
	}
	if got := poll(3, true, 11.7); math.Abs(got-50) > 0.01 {
		t.Errorf("next /proc sample: CPU %v %%, want 50 (1 CPU second over 2 s)", got)
	}
}
