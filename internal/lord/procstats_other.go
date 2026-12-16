//go:build !linux

package lord

// procStatSources is `ps` alone outside Linux: macOS and the BSDs have no /proc with per-process
// stat files, and they always ship ps.
func procStatSources() []procStatSource {
	return []procStatSource{{name: "ps", sample: samplePS}}
}
