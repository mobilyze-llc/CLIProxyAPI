//go:build windows

package t3failover

import (
	"errors"
	"io"
	"os"
	"syscall"
)

func privateFile(path string) (data []byte, err error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return nil, err
	}
	defer func() {
		if errClose := f.Close(); errClose != nil && err == nil {
			data, err = nil, errClose
		}
	}()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, errors.New("expected private regular file")
	}
	return io.ReadAll(f)
}

func checkPrivateDir(dir string) bool {
	info, err := os.Lstat(dir)
	return err == nil && info.IsDir()
}

func syncDir(string) error { return nil }
