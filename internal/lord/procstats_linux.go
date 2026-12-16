//go:build linux

package lord

import (
	"context"
	"os"
	"sync"
)

// procFSRoot is where Linux mounts procfs.
const procFSRoot = "/proc"

// systemProcFSUnits resolves the clock tick rate and the page size once, on the first /proc
// sample; neither changes while the lord runs.
var systemProcFSUnits = sync.OnceValue(func() procFSUnits {
	return procFSUnits{clockTicks: procFSClockTicks(procFSRoot), pageSize: int64(os.Getpagesize())}
})

// procStatSources on Linux reads /proc first: no subprocess per poll, finer CPU time than ps
// (clock ticks instead of whole seconds) and it works without ps installed. ps stays as the
// fallback for a lord that cannot read /proc (not mounted in its mount namespace).
func procStatSources() []procStatSource {
	return []procStatSource{
		{name: "/proc", sample: sampleSystemProcFS},
		{name: "ps", sample: samplePS},
	}
}

// sampleSystemProcFS is the /proc source over the system's procfs.
func sampleSystemProcFS(ctx context.Context) (map[int]procAgg, error) {
	return sampleProcFS(ctx, procFSRoot, systemProcFSUnits())
}
