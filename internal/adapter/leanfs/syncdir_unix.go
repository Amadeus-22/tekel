//go:build !windows

package leanfs

import (
	"fmt"
	"os"
)

// syncDir makes the rename itself durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("leanfs: open dir %s: %w", dir, err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("leanfs: sync dir %s: %w", dir, err)
	}
	return nil
}
