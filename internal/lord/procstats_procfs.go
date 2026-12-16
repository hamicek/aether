package lord

// The /proc source of process resource sampling. Linux keeps each process's counters in
// /proc/<pid>/stat, so reading them needs no subprocess and works where `ps` is absent (a distroless
// image, an initramfs without busybox). The parsing and the walk over a procfs root are plain file
// reads with no build tag, so they are tested on every OS against a fake tree; procstats_linux.go
// points them at the real /proc.

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// procPIDStat is what sampling needs from one /proc/<pid>/stat: the process group, the CPU time
// spent in user and kernel mode together (clock ticks) and the resident set (pages).
type procPIDStat struct {
	pgid     int
	cpuTicks uint64
	rssPages int64
}

// Field numbers in /proc/<pid>/stat, counted from 1 as in proc(5). Field 2 is the command name in
// parentheses; the fields from 3 on follow its closing parenthesis.
const (
	statFieldState = 3
	statFieldPgrp  = 5
	statFieldUtime = 14
	statFieldStime = 15
	statFieldRSS   = 24
)

// parseProcPIDStat parses one /proc/<pid>/stat. The command name may hold spaces and parentheses
// itself (a process can name itself anything), so the fields are counted from the LAST closing
// parenthesis, never from the first space. A truncated or garbled line is an error.
func parseProcPIDStat(data []byte) (procPIDStat, error) {
	end := bytes.LastIndexByte(data, ')')
	if end < 0 {
		return procPIDStat{}, errors.New("no closing parenthesis after the command name")
	}
	fields := strings.Fields(string(data[end+1:]))
	if want := statFieldRSS - statFieldState + 1; len(fields) < want {
		return procPIDStat{}, fmt.Errorf("%d fields after the command name, want at least %d", len(fields), want)
	}
	field := func(n int) string { return fields[n-statFieldState] }

	pgid, err := strconv.Atoi(field(statFieldPgrp))
	if err != nil {
		return procPIDStat{}, fmt.Errorf("pgrp: %w", err)
	}
	utime, err := strconv.ParseUint(field(statFieldUtime), 10, 64)
	if err != nil {
		return procPIDStat{}, fmt.Errorf("utime: %w", err)
	}
	stime, err := strconv.ParseUint(field(statFieldStime), 10, 64)
	if err != nil {
		return procPIDStat{}, fmt.Errorf("stime: %w", err)
	}
	rss, err := strconv.ParseInt(field(statFieldRSS), 10, 64)
	if err != nil {
		return procPIDStat{}, fmt.Errorf("rss: %w", err)
	}
	return procPIDStat{pgid: pgid, cpuTicks: utime + stime, rssPages: rss}, nil
}

// auxvAtClkTck is AT_CLKTCK, the auxiliary vector entry carrying the kernel's clock ticks per
// second (the unit of utime and stime); auxvAtNull ends the vector.
const (
	auxvAtNull   = 0
	auxvAtClkTck = 17
)

// parseAuxvClockTick finds AT_CLKTCK in an auxiliary vector as /proc/self/auxv gives it: pairs of
// native-endian words the size of a pointer (the reading process's own layout). It reports false
// when the entry is missing, zero or the vector is truncated.
func parseAuxvClockTick(auxv []byte) (int64, bool) {
	word := bits.UintSize / 8
	for i := 0; i+2*word <= len(auxv); i += 2 * word {
		key, val := auxvWord(auxv[i:], word), auxvWord(auxv[i+word:], word)
		switch key {
		case auxvAtNull:
			return 0, false
		case auxvAtClkTck:
			return int64(val), val > 0
		}
	}
	return 0, false
}

func auxvWord(b []byte, size int) uint64 {
	if size == 8 {
		return binary.NativeEndian.Uint64(b)
	}
	return uint64(binary.NativeEndian.Uint32(b))
}

// defaultClockTicks is USER_HZ, the clock tick rate Linux exposes to user space on every
// architecture it ships (and what sysconf(_SC_CLK_TCK) answers), for when auxv cannot be read.
const defaultClockTicks = 100

// procFSClockTicks reads the clock ticks per second from <root>/self/auxv, falling back to
// defaultClockTicks.
func procFSClockTicks(root string) int64 {
	auxv, err := os.ReadFile(filepath.Join(root, "self", "auxv"))
	if err != nil {
		return defaultClockTicks
	}
	if ticks, ok := parseAuxvClockTick(auxv); ok {
		return ticks
	}
	return defaultClockTicks
}

// procFSUnits converts /proc counters to the units procAgg carries.
type procFSUnits struct {
	clockTicks int64 // utime/stime ticks per second
	pageSize   int64 // bytes per RSS page
}

// readProcFS reads the stat of every process under root, a mounted procfs. A process that exits
// between listing the directory and reading its stat (ENOENT, ESRCH), or whose stat is unreadable
// (hidepid) or garbled, is skipped: it must not cost the sample of the others. The sample fails
// only when root cannot be listed (procfs not mounted) or not a single process could be read. The
// context is checked between processes, so a large /proc does not hold up a lord shutdown.
func readProcFS(ctx context.Context, root string) ([]procPIDStat, error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	stats := make([]procPIDStat, 0, len(entries))
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if pid, err := strconv.Atoi(e.Name()); err != nil || pid <= 0 {
			continue // not a process directory (self, net, sys, ...)
		}
		data, err := os.ReadFile(filepath.Join(root, e.Name(), "stat"))
		if err != nil {
			continue
		}
		st, err := parseProcPIDStat(data)
		if err != nil {
			continue
		}
		stats = append(stats, st)
	}
	if len(stats) == 0 {
		return nil, fmt.Errorf("no readable process stat under %s", root)
	}
	return stats, nil
}

// aggregateProcPIDStats sums per-process stats into per-process-group aggregates in the units the
// ps source produces: RSS in bytes, CPU time in seconds.
func aggregateProcPIDStats(stats []procPIDStat, units procFSUnits) map[int]procAgg {
	ticks := map[int]uint64{}
	out := map[int]procAgg{}
	for _, st := range stats {
		agg := out[st.pgid]
		agg.RSSBytes += st.rssPages * units.pageSize
		out[st.pgid] = agg
		ticks[st.pgid] += st.cpuTicks
	}
	for pgid, t := range ticks {
		agg := out[pgid]
		agg.CPUSeconds = float64(t) / float64(units.clockTicks)
		out[pgid] = agg
	}
	return out
}

// sampleProcFS is the /proc source over a given procfs root.
func sampleProcFS(ctx context.Context, root string, units procFSUnits) (map[int]procAgg, error) {
	stats, err := readProcFS(ctx, root)
	if err != nil {
		return nil, err
	}
	return aggregateProcPIDStats(stats, units), nil
}
