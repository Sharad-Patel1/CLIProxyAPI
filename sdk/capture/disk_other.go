//go:build !linux

package capture

// Non-Linux targets enforce the spool size ceiling without a free-space reserve.
func checkFreeSpace(string) error { return nil }
