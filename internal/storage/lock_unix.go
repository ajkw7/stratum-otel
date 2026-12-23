//go:build !windows

package storage

import (
	"errors"
	"io"
	"log"
	"os"
	"syscall"
)

// lockFile locks the file at path against other processes. The lock ends when the file is closed,
// also by a crash.
func lockFile(path string) (io.Closer, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			_ = f.Close()
			return nil, errLocked
		}
		// Some network file systems have no locks.
		log.Printf("storage: cannot lock %s, make sure that only one collector uses this data directory: %v", path, err)
	}
	return f, nil
}
