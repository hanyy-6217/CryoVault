package archive

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

// Volume is an exclusive, identified medium. Sync persists both file data
// and its discoverable index before the service commits metadata.
type Volume interface {
	ID() string
	Barcode() string
	Verify() error
	Write(name string, source io.Reader) (int64, error)
	Sync() error
	Stat(name string) (os.FileInfo, error)
	Open(name string) (io.ReadCloser, error)
}

type MountedVolume struct {
	root          *os.Root
	path          string
	id            string
	label         string
	directoryTest bool
}

func OpenMountedVolume(path, label string, directoryTest bool) (*MountedVolume, error) {
	path, err := filepath.EvalSymlinks(path)
	if err != nil {
		return nil, err
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	v := &MountedVolume{root: root, path: path, label: label, directoryTest: directoryTest}
	if directoryTest {
		info, err := os.Stat(path)
		if err == nil && info.IsDir() {
			v.id = "test:" + path
			return v, nil
		}
		root.Close()
		return nil, fmt.Errorf("invalid test directory %s: %v", path, err)
	}
	v.id, err = ltfsAttr(path, "volumeUUID")
	if err == nil {
		err = v.Verify()
	}
	if err != nil {
		root.Close()
		return nil, err
	}
	return v, nil
}

func ltfsAttr(path, name string) (string, error) {
	var buf [256]byte
	var last error
	for _, key := range []string{"user.ltfs." + name, "ltfs." + name} {
		n, err := unix.Getxattr(path, key, buf[:])
		if err == nil {
			value := strings.Trim(string(buf[:n]), "\x00 \r\n\t")
			if value == "" {
				return "", fmt.Errorf("empty LTFS attribute %s on %s", name, path)
			}
			return value, nil
		}
		last = err
	}
	return "", fmt.Errorf("read LTFS %s on %s: %w", name, path, last)
}

func (v *MountedVolume) Verify() error {
	if v.directoryTest {
		return nil
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(v.path, &fs); err != nil {
		return err
	}
	if fs.Type != unix.FUSE_SUPER_MAGIC {
		return fmt.Errorf("%s is not an LTFS FUSE mount", v.path)
	}
	id, err := ltfsAttr(v.path, "volumeUUID")
	if err != nil {
		return err
	}
	barcode, err := ltfsAttr(v.path, "mamBarcode")
	if err != nil {
		return err
	}
	if id != v.id || barcode != v.label {
		return fmt.Errorf("unexpected LTFS volume identity at %s", v.path)
	}
	return nil
}

func (v *MountedVolume) Write(name string, reader io.Reader) (int64, error) {
	if err := v.Verify(); err != nil {
		return 0, err
	}
	f, err := v.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return 0, err
	}
	n, err := io.Copy(f, reader)
	if err == nil && v.directoryTest {
		err = f.Sync()
	}
	return n, errors.Join(err, f.Close())
}

func (v *MountedVolume) Sync() error {
	if err := v.Verify(); err != nil {
		return err
	}
	if v.directoryTest {
		f, err := v.root.Open(".")
		if err != nil {
			return err
		}
		return errors.Join(f.Sync(), f.Close())
	}
	var last error
	for _, key := range []string{"user.ltfs.sync", "ltfs.sync"} {
		err := unix.Setxattr(v.path, key, []byte("1"), 0)
		if err == nil {
			return v.Verify()
		}
		last = err
		if !errors.Is(err, unix.ENOTSUP) && !errors.Is(err, unix.EINVAL) {
			break
		}
	}
	return fmt.Errorf("sync LTFS index on %s: %w", v.path, last)
}

func (v *MountedVolume) ID() string                              { return v.id }
func (v *MountedVolume) Barcode() string                         { return v.label }
func (v *MountedVolume) Close() error                            { return v.root.Close() }
func (v *MountedVolume) Stat(name string) (os.FileInfo, error)   { return v.root.Stat(name) }
func (v *MountedVolume) Open(name string) (io.ReadCloser, error) { return v.root.Open(name) }
