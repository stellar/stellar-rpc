//go:build unix

package cli

import (
	"fmt"
	"io/fs"
	"os"
	"syscall"
)

// chownLike gives path like's owner and group when they differ from the
// running user's, as when `sudo stellar-rpc upgrade` rewrites a service
// user's config.
func chownLike(path string, like fs.FileInfo) error {
	st, ok := like.Sys().(*syscall.Stat_t)
	if !ok || (int(st.Uid) == os.Getuid() && int(st.Gid) == os.Getgid()) {
		return nil
	}
	if err := os.Chown(path, int(st.Uid), int(st.Gid)); err != nil {
		return fmt.Errorf("keep the config's owner %d:%d: %w", st.Uid, st.Gid, err)
	}
	return nil
}
