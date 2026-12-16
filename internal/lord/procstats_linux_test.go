//go:build linux

package lord

import (
	"context"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"testing"
	"time"
)

// startBurnerGroup starts two CPU burners in a new process group, the shape of a thrall (a group
// leader plus a descendant), and returns the group id once both are in /proc. The group is killed
// when the test ends.
func startBurnerGroup(t *testing.T) int {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	cmd := exec.Command(exe)
	cmd.Env = append(os.Environ(), procStatsBurnerEnv+"=2")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start burner: %v", err)
	}
	pgid := cmd.Process.Pid
	t.Cleanup(func() {
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		_ = cmd.Wait()
	})

	deadline := time.Now().Add(10 * time.Second)
	for {
		n := len(groupMembers(t, pgid))
		if n == 2 {
			return pgid
		}
		if time.Now().After(deadline) {
			t.Fatalf("process group %d holds %d processes, want 2", pgid, n)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// groupMembers reads each process of the group from /proc on its own, as the oracle the
// aggregated sample is checked against.
func groupMembers(t *testing.T, pgid int) []procPIDStat {
	t.Helper()
	entries, err := os.ReadDir(procFSRoot)
	if err != nil {
		t.Fatalf("list %s: %v", procFSRoot, err)
	}
	var members []procPIDStat
	for _, e := range entries {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		data, err := os.ReadFile(procFSRoot + "/" + e.Name() + "/stat")
		if err != nil {
			continue
		}
		if st, err := parseProcPIDStat(data); err == nil && st.pgid == pgid {
			members = append(members, st)
		}
	}
	return members
}

// TestProcFSSamplesAThrallGroup reads a known process group straight from /proc, without ps: the
// memory is above zero and covers the whole group (the sum of its members, not one of them), and
// the CPU time grows while the group burns.
func TestProcFSSamplesAThrallGroup(t *testing.T) {
	pgid := startBurnerGroup(t)
	ctx := context.Background()

	first, err := sampleSystemProcFS(ctx)
	if err != nil {
		t.Fatalf("sample /proc: %v", err)
	}
	a, ok := first[pgid]
	if !ok {
		t.Fatalf("process group %d missing from the /proc sample", pgid)
	}
	if a.RSSBytes <= 0 {
		t.Errorf("group RSS = %d, want above zero", a.RSSBytes)
	}

	// The sample covers the whole group: more than any one process, and about their sum (the
	// members are read a moment later, so not to the byte).
	pageSize := int64(os.Getpagesize())
	var sum int64
	for _, m := range groupMembers(t, pgid) {
		rss := m.rssPages * pageSize
		if a.RSSBytes <= rss {
			t.Errorf("group RSS %d is not above one member's own %d: the group was not summed", a.RSSBytes, rss)
		}
		sum += rss
	}
	if a.RSSBytes < sum*3/4 || a.RSSBytes > sum*5/4 {
		t.Errorf("group RSS %d, want about the members' sum %d", a.RSSBytes, sum)
	}

	time.Sleep(300 * time.Millisecond)
	second, err := sampleSystemProcFS(ctx)
	if err != nil {
		t.Fatalf("second sample /proc: %v", err)
	}
	if b := second[pgid]; b.CPUSeconds <= a.CPUSeconds {
		t.Errorf("group CPU time went from %v s to %v s while burning, want it to grow", a.CPUSeconds, b.CPUSeconds)
	}
}

// TestProcFSAgreesWithPS samples the same burning group through ps and then through /proc. ps
// reads the same kernel counters but floors each process's CPU time to whole seconds, so /proc
// read afterwards can never be below it - unless a counter (utime or stime) is missed. Memory is
// compared with a tolerance, as the two reads are not the same instant.
func TestProcFSAgreesWithPS(t *testing.T) {
	if _, err := exec.LookPath("ps"); err != nil {
		t.Skip("no ps on this host to compare /proc with")
	}
	pgid := startBurnerGroup(t)
	ctx := context.Background()

	// Wait until ps reports two whole CPU seconds for the group, so a /proc sample missing a
	// part of the CPU time falls visibly below it.
	var viaPS procAgg
	deadline := time.Now().Add(20 * time.Second)
	for {
		sample, err := samplePS(ctx)
		if err != nil {
			t.Fatalf("sample ps: %v", err)
		}
		viaPS = sample[pgid]
		if viaPS.CPUSeconds >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("ps reports %v CPU s for the burning group after 20 s, want 2", viaPS.CPUSeconds)
		}
		time.Sleep(100 * time.Millisecond)
	}
	sample, err := sampleSystemProcFS(ctx)
	if err != nil {
		t.Fatalf("sample /proc: %v", err)
	}
	viaProc := sample[pgid]

	if viaProc.CPUSeconds < viaPS.CPUSeconds {
		t.Errorf("/proc CPU %v s is below ps %v s read before it", viaProc.CPUSeconds, viaPS.CPUSeconds)
	}
	diff := viaProc.RSSBytes - viaPS.RSSBytes
	if diff < 0 {
		diff = -diff
	}
	if tolerance := max(viaPS.RSSBytes/4, 4<<20); diff > tolerance {
		t.Errorf("RSS via /proc %d and via ps %d differ by %d, want at most %d", viaProc.RSSBytes, viaPS.RSSBytes, diff, tolerance)
	}
}
