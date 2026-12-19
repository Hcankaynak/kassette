//go:build !(linux || darwin || freebsd)

package sqlite

// diskUsage is not implemented on this platform (the server targets Linux;
// other platforms only need the CLI).
func diskUsage(string) (free, total int64) { return 0, 0 }
