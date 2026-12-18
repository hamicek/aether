package lord

// Process resource sampling for the observer dashboard: each thrall's resident memory (RSS) and
// CPU %. A thrall runs in its own process group (Setpgid), and the PID the lord holds (child.pid())
// is often not the thrall: for a cmd thrall it is the `sh -c '<cmd>'` leader, whose RSS/CPU is tiny,
// and a launcher that does not exec the thrall stays the leader too. The real load is the
// interpreter grandchild, so both are summed over the WHOLE process group, keyed by pgid. One sample per poll
// covers every process; the poll then looks up each thrall's pgid.
//
// A sample comes from the first source that works, in the order procStatSources gives (one per
// OS, picked by build tags, no setting). On Linux that is /proc, read directly, then `ps` as the
// fallback: a minimal Linux (a distroless image, an initramfs without busybox) has no `ps` at all,
// but always has /proc. Elsewhere (macOS) there is no /proc, so `ps` is the only source. When every
// source fails the poll skips the sample and warns once until sampling recovers - supervision never
// depends on it.

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// procAgg is the aggregated resource use of one process group: summed resident memory (bytes) and
// summed cumulative CPU time (seconds) across every process sharing the pgid.
type procAgg struct {
	RSSBytes   int64
	CPUSeconds float64
}

// parseCPUTime parses a `ps -o time` value into seconds. The value is colon-separated with the
// seconds (possibly fractional) last, then minutes and hours, and an optional leading `DD-` day
// count - so it handles macOS `MMM:SS.ss` and Linux `[[DD-]HH:]MM:SS` alike.
func parseCPUTime(s string) float64 {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	var days float64
	if i := strings.IndexByte(s, '-'); i >= 0 {
		days, _ = strconv.ParseFloat(s[:i], 64)
		s = s[i+1:]
	}
	parts := strings.Split(s, ":")
	mult := []float64{1, 60, 3600} // seconds, minutes, hours - applied from the right
	var total float64
	for i := 0; i < len(parts) && i < len(mult); i++ {
		v, _ := strconv.ParseFloat(parts[len(parts)-1-i], 64)
		total += v * mult[i]
	}
	return total + days*86400
}

// parseProcStats parses `ps -A -o pgid=,rss=,time=` output into per-process-group aggregates: RSS
// converted from KB to bytes, CPU time summed, both grouped by pgid.
func parseProcStats(psOut string) map[int]procAgg {
	out := map[int]procAgg{}
	sc := bufio.NewScanner(strings.NewReader(psOut))
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 3 {
			continue
		}
		pgid, err := strconv.Atoi(fields[0])
		if err != nil {
			continue
		}
		rssKB, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			continue
		}
		agg := out[pgid]
		agg.RSSBytes += rssKB * 1024
		agg.CPUSeconds += parseCPUTime(fields[2])
		out[pgid] = agg
	}
	return out
}

// procStatSource is one way to sample every process at once, aggregated by process group.
type procStatSource struct {
	name   string
	sample func(context.Context) (map[int]procAgg, error)
}

// procStatSampler takes a sample from the first of its sources that succeeds. When all of them
// fail it logs one warning and stays quiet on later failures, until a sample succeeds again (logged
// once as info), so a host without any usable source does not flood the log every poll. It is
// owned by the poll goroutine, so it needs no locking.
type procStatSampler struct {
	sources    []procStatSource
	log        *slog.Logger
	failing    bool   // the last sample failed on every source and that was already logged
	lastSource string // the source of the last successful sample, "" before the first
}

// procStatSample is one successful sample.
type procStatSample struct {
	groups map[int]procAgg // per-process-group aggregates
	// sourceChanged reports a sample taken from another source than the previous successful one
	// (or the first sample). CPU times of two sources are not comparable - on Linux ps floors them
	// to whole seconds, /proc does not - so a CPU delta must not span the change.
	sourceChanged bool
}

// sample returns the aggregates from the first working source, or the joined errors of all of
// them. A canceled context (the lord shutting down) is returned as is, without logging or touching
// the failing state: it says nothing about the sources.
func (s *procStatSampler) sample(ctx context.Context) (procStatSample, error) {
	var errs []error
	for _, src := range s.sources {
		agg, err := src.sample(ctx)
		if err == nil {
			if s.failing {
				s.failing = false
				s.log.Info("thrall RSS/CPU sampling recovered", slog.String("source", src.name))
			}
			changed := src.name != s.lastSource
			s.lastSource = src.name
			return procStatSample{groups: agg, sourceChanged: changed}, nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return procStatSample{}, ctxErr
		}
		errs = append(errs, fmt.Errorf("%s: %w", src.name, err))
	}
	err := errors.Join(errs...)
	if !s.failing {
		s.failing = true
		s.log.Warn("thrall RSS/CPU sampling unavailable, the metrics are not updated until it recovers",
			slog.Any("error", err))
	}
	return procStatSample{}, err
}

// procStatsSampleTimeout bounds a single ps invocation. ps is not expected to hang, but a wedged one
// would otherwise stall the poll goroutine (further RSS/CPU samples) - a cheap insurance, not a
// supervision concern.
const procStatsSampleTimeout = 2 * time.Second

// samplePS is the `ps` source: it runs ps once and returns per-process-group aggregates. A single
// subprocess per poll, independent of the thrall count. The parent context (the lord's app context)
// plus a per-call timeout bound a hung ps, so lord shutdown or the deadline reclaims the goroutine.
func samplePS(ctx context.Context) (map[int]procAgg, error) {
	ctx, cancel := context.WithTimeout(ctx, procStatsSampleTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ps", "-A", "-o", "pgid=,rss=,time=").Output()
	if err != nil {
		return nil, err
	}
	return parseProcStats(string(out)), nil
}

// cpuPercent computes CPU usage as the fraction of wall time spent on CPU between two samples, in
// percent. It returns 0 for a non-positive interval or a CPU-time decrease (a restarted process
// whose counter reset), so a fresh or restarted thrall never reports a bogus value.
func cpuPercent(prevCPU, curCPU float64, elapsed time.Duration) float64 {
	sec := elapsed.Seconds()
	if sec <= 0 || curCPU < prevCPU {
		return 0
	}
	return (curCPU - prevCPU) / sec * 100
}

// cpuSample is a thrall's previous CPU time and when it was taken, for the percentage delta.
type cpuSample struct {
	cpuSeconds float64
	at         time.Time
}

// pollProcStats periodically samples each live thrall's process-group RSS and CPU and records
// them. It runs from Start, independent of the NATS mode. A failed sample is skipped, never fatal,
// so it cannot stall supervision. The previous CPU time per thrall lives here (only this
// goroutine touches it), so the CPU percentage is a delta over the poll interval.
func (l *Lord) pollProcStats() {
	if l.procStatsPollEvery <= 0 {
		return
	}
	sampler := &procStatSampler{sources: procStatSources(), log: l.log}
	prev := map[string]cpuSample{}
	t := time.NewTicker(l.procStatsPollEvery)
	defer t.Stop()
	for {
		select {
		case <-l.appCtx.Done():
			return
		case now := <-t.C:
			l.pollProcStatsOnce(sampler, prev, now)
		}
	}
}

// pollProcStatsOnce takes one sample and records RSS + CPU% for every live thrall, keyed by its
// process group (pgid == the leader pid, thanks to Setpgid). prev carries the last CPU time per
// thrall for the delta; entries for thralls no longer live are dropped, so a restarted thrall
// (fresh process, reset counter) starts clean instead of producing a bogus delta.
func (l *Lord) pollProcStatsOnce(sampler *procStatSampler, prev map[string]cpuSample, now time.Time) {
	sample, err := sampler.sample(l.appCtx)
	if err != nil {
		return // no source this tick (the sampler warned) - skip, never disturb supervision
	}
	if sample.sourceChanged {
		// A CPU delta across two sources would be bogus (a floored ps value against an exact /proc
		// one reads as a burst), so every thrall starts a fresh baseline, as a restarted one does.
		clear(prev)
	}
	agg := sample.groups

	type childSnap struct {
		name string
		pgid int
		live bool
	}
	l.childrenMu.RLock()
	kids := make([]childSnap, 0, len(l.children))
	for _, ch := range l.children {
		kids = append(kids, childSnap{ch.spec.Name, ch.pid(), ch.live.Load()})
	}
	l.childrenMu.RUnlock()

	seen := make(map[string]struct{}, len(kids))
	for _, k := range kids {
		seen[k.name] = struct{}{}
		if !k.live {
			// Not running: report zero rather than a stale figure, and drop the CPU baseline so a
			// restart starts clean.
			delete(prev, k.name)
			l.metrics.recordProcStats(k.name, 0, 0)
			continue
		}
		a, ok := agg[k.pgid]
		if !ok {
			continue // live but its process group is not in this sample - keep the last value
		}
		cpu := 0.0
		if p, ok := prev[k.name]; ok {
			cpu = cpuPercent(p.cpuSeconds, a.CPUSeconds, now.Sub(p.at))
		}
		prev[k.name] = cpuSample{cpuSeconds: a.CPUSeconds, at: now}
		l.metrics.recordProcStats(k.name, a.RSSBytes, cpu)
	}
	for name := range prev {
		if _, ok := seen[name]; !ok {
			delete(prev, name)
		}
	}
}
