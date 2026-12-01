//go:build !unix

package cli

import "io/fs"

// chownLike is a no-op where files have no Unix owner.
func chownLike(string, fs.FileInfo) error { return nil }
