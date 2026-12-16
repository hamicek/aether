//go:build linux

package lord

// procStatSources on Linux.
func procStatSources() []procStatSource {
	return []procStatSource{{name: "ps", sample: samplePS}}
}
