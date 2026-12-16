package lord

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"testing"
)

func TestParseProcPIDStat(t *testing.T) {
	cases := []struct {
		name string
		line string
		want procPIDStat
	}{
		{
			// A real line, read on Linux (arm64) from a busy process.
			name: "plain name",
			line: "3570 (lord.test) R 3569 1 1 0 -1 4194304 446 0 0 0 266 34 0 0 20 0 6 0 63379378 1650941952 3789 18446744073709551615 65536 7496064 281474533601776 0 0 0 0 2 2143420157 0 0 0 17 4 0 0 0 0 0 15335424 15703936 1066799104 281474533605126 281474533605141 281474533605141 281474533605353 0\n",
			want: procPIDStat{pgid: 1, cpuTicks: 266 + 34, rssPages: 3789},
		},
		{
			// The name may hold spaces and parentheses; only the last ')' ends it.
			name: "name with space and parentheses",
			line: "4242 (my (weird) name) R 1 4240 4240 0 -1 4194560 1000 0 0 0 300 45 0 0 20 0 3 0 5000 120000000 2560 18446744073709551615 1 1 0 0 0 0 0 0 0 0 0 0 17 2 0 0 0 0 0\n",
			want: procPIDStat{pgid: 4240, cpuTicks: 345, rssPages: 2560},
		},
		{
			name: "name that is just a parenthesis",
			line: "77 ()) S 1 70 70 0 -1 0 0 0 0 0 7 3 0 0 20 0 1 0 1 1 9 0\n",
			want: procPIDStat{pgid: 70, cpuTicks: 10, rssPages: 9},
		},
	}
	for _, c := range cases {
		got, err := parseProcPIDStat([]byte(c.line))
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if got != c.want {
			t.Errorf("%s: got %+v, want %+v", c.name, got, c.want)
		}
	}
}

func TestParseProcPIDStatRejectsGarbage(t *testing.T) {
	for name, line := range map[string]string{
		"empty":          "",
		"no parenthesis": "12 sh S 1 12 12 0 -1 0 0 0 0 0 1 1 0 0 20 0 1 0 1 1 9",
		"truncated":      "12 (sh) S 1 12 12 0 -1 0 0 0 0 0 1 1",
		"bad pgrp":       "12 (sh) S 1 x 12 0 -1 0 0 0 0 0 1 1 0 0 20 0 1 0 1 1 9",
		"bad utime":      "12 (sh) S 1 12 12 0 -1 0 0 0 0 0 - 1 0 0 20 0 1 0 1 1 9",
		"bad rss":        "12 (sh) S 1 12 12 0 -1 0 0 0 0 0 1 1 0 0 20 0 1 0 1 1 ?",
	} {
		if got, err := parseProcPIDStat([]byte(line)); err == nil {
			t.Errorf("%s: parsed %+v, want an error", name, got)
		}
	}
}

// buildAuxv lays out an auxiliary vector the way the kernel hands it to this process: key/value
// pairs of native-endian, pointer-sized words.
func buildAuxv(pairs ...uint64) []byte {
	word := bits.UintSize / 8
	out := make([]byte, len(pairs)*word)
	for i, v := range pairs {
		if word == 8 {
			binary.NativeEndian.PutUint64(out[i*word:], v)
		} else {
			binary.NativeEndian.PutUint32(out[i*word:], uint32(v))
		}
	}
	return out
}

func TestParseAuxvClockTick(t *testing.T) {
	const atPagesz = 6
	if got, ok := parseAuxvClockTick(buildAuxv(atPagesz, 4096, auxvAtClkTck, 250, auxvAtNull, 0)); !ok || got != 250 {
		t.Errorf("with AT_CLKTCK: got %d, %v; want 250, true", got, ok)
	}
	if got, ok := parseAuxvClockTick(buildAuxv(atPagesz, 4096, auxvAtNull, 0)); ok {
		t.Errorf("without AT_CLKTCK: got %d, want not found", got)
	}
	// Entries after AT_NULL are not part of the vector.
	if got, ok := parseAuxvClockTick(buildAuxv(auxvAtNull, 0, auxvAtClkTck, 250)); ok {
		t.Errorf("AT_CLKTCK after AT_NULL: got %d, want not found", got)
	}
	if got, ok := parseAuxvClockTick(buildAuxv(auxvAtClkTck, 0, auxvAtNull, 0)); ok {
		t.Errorf("zero AT_CLKTCK: got %d, want not found", got)
	}
	truncated := buildAuxv(atPagesz, 4096, auxvAtClkTck, 250)
	if got, ok := parseAuxvClockTick(truncated[:len(truncated)-1]); ok {
		t.Errorf("truncated vector: got %d, want not found", got)
	}
}

func TestProcFSClockTicks(t *testing.T) {
	root := t.TempDir()
	if got := procFSClockTicks(root); got != defaultClockTicks {
		t.Errorf("no auxv: got %d, want the default %d", got, defaultClockTicks)
	}
	writeProcFile(t, filepath.Join(root, "self", "auxv"), string(buildAuxv(auxvAtClkTck, 300, auxvAtNull, 0)))
	if got := procFSClockTicks(root); got != 300 {
		t.Errorf("auxv with AT_CLKTCK 300: got %d", got)
	}
}

// statLine is a minimal /proc/<pid>/stat with the fields sampling reads.
func statLine(pid, pgid, utime, stime, rssPages int) string {
	return fmt.Sprintf("%d (proc %d) S 1 %d %d 0 -1 0 0 0 0 0 %d %d 0 0 20 0 1 0 1 1 %d 0\n",
		pid, pid, pgid, pgid, utime, stime, rssPages)
}

func writeProcFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestSampleProcFSSumsByPgid runs the /proc source over a fake procfs: a thrall group of two
// processes is summed, a lone process stays its own group, and the entries a real /proc also holds
// - non-process directories, a process that exited between the listing and the read, a garbled
// stat - are skipped without costing the others their sample.
func TestSampleProcFSSumsByPgid(t *testing.T) {
	root := t.TempDir()
	writeProcFile(t, filepath.Join(root, "1", "stat"), statLine(1, 1, 50, 50, 100))
	writeProcFile(t, filepath.Join(root, "20", "stat"), statLine(20, 20, 10, 5, 200))    // sh leader
	writeProcFile(t, filepath.Join(root, "21", "stat"), statLine(21, 20, 300, 85, 3000)) // interpreter
	writeProcFile(t, filepath.Join(root, "self", "stat"), statLine(1, 1, 999, 999, 999)) // not a pid dir
	writeProcFile(t, filepath.Join(root, "40", "stat"), "garbled")
	if err := os.MkdirAll(filepath.Join(root, "30"), 0o755); err != nil { // exited: no stat
		t.Fatal(err)
	}

	agg, err := sampleProcFS(context.Background(), root, procFSUnits{clockTicks: 100, pageSize: 4096})
	if err != nil {
		t.Fatalf("sampleProcFS: %v", err)
	}
	if len(agg) != 2 {
		t.Fatalf("groups = %v, want pgid 1 and 20 only", agg)
	}
	if got, want := agg[20].RSSBytes, int64((200+3000)*4096); got != want {
		t.Errorf("pgid 20 RSS = %d, want %d (summed over the group)", got, want)
	}
	if got := agg[20].CPUSeconds; math.Abs(got-4.0) > 1e-9 {
		t.Errorf("pgid 20 CPU = %v s, want 4.0 (utime+stime of both, 400 ticks at 100/s)", got)
	}
	if got := agg[1].CPUSeconds; math.Abs(got-1.0) > 1e-9 {
		t.Errorf("pgid 1 CPU = %v s, want 1.0", got)
	}
}

func TestSampleProcFSFails(t *testing.T) {
	units := procFSUnits{clockTicks: 100, pageSize: 4096}
	if _, err := sampleProcFS(context.Background(), filepath.Join(t.TempDir(), "absent"), units); err == nil {
		t.Error("unmounted root: want an error so the next source is tried")
	}

	empty := t.TempDir()
	if err := os.MkdirAll(filepath.Join(empty, "7"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := sampleProcFS(context.Background(), empty, units); err == nil {
		t.Error("no readable process: want an error so the next source is tried")
	}

	root := t.TempDir()
	writeProcFile(t, filepath.Join(root, "1", "stat"), statLine(1, 1, 1, 1, 1))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := sampleProcFS(ctx, root, units); err == nil {
		t.Error("canceled context: want an error")
	}
}
