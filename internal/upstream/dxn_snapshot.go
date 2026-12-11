package upstream

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

const DXNSnapshotPrefix = "cryo-dxn-snapshot-v1:"

// DXNSnapshot identifies an upstream-owned TFS directory snapshot. The upstream
// must furnish the native inode and snapshot ID and reserve the snapshot name
// for this generation until CryoVault releases its last reference.
type DXNSnapshot struct {
	Instance string
	Export   string
	Root     string
	LiveDir  string
	Name     string
	Inode    uint64
	ID       uint64
}

type SnapshotFile struct {
	Relative string
	Source   string
	Ref      string
	Bytes    int64
	SHA256   string
}

type dxnFileReference struct {
	Snapshot DXNSnapshot
	Relative string
}

func (s DXNSnapshot) Version() string {
	return fmt.Sprintf("dxn:%d:%d", s.Inode, s.ID)
}

func (s DXNSnapshot) open(ctx context.Context) (*os.Root, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if !fs.ValidPath(s.LiveDir) || s.LiveDir == "." || !fs.ValidPath(s.Name) ||
		s.Name == "." || strings.Contains(s.Name, "/") || s.Inode == 0 || s.ID == 0 {
		return nil, "", errors.New("DXN requires a relative live directory, snapshot name, inode and native ID")
	}
	snapDir := path.Join(s.LiveDir, ".snap", s.Name)
	validation := NFSVersion{s.Instance, s.Export, s.Root, s.LiveDir, s.Version(), snapDir}
	if err := validation.validate(); err != nil {
		return nil, "", err
	}
	resolved, err := filepath.EvalSymlinks(s.Root)
	if err != nil {
		return nil, "", err
	}
	if resolved != s.Root {
		return nil, "", errors.New("NFS root must be the actual mount path")
	}
	baseID, err := readNFSMount(s.Root, s.Export)
	if err != nil {
		return nil, "", err
	}
	base, err := os.OpenRoot(s.Root)
	if err != nil {
		return nil, "", err
	}
	defer base.Close()
	baseDir, err := base.Open(".")
	if err != nil {
		return nil, "", err
	}
	err = verifyMountID(baseDir, baseID)
	baseDir.Close()
	if err != nil {
		return nil, "", err
	}

	root, err := base.OpenRoot(snapDir)
	if err != nil {
		return nil, "", err
	}
	mountID, err := s.verifyRoot(root, snapDir)
	if err != nil {
		root.Close()
		return nil, "", err
	}
	return root, mountID, nil
}

func (s DXNSnapshot) verifyRoot(root *os.Root, snapDir string) (string, error) {
	d, err := root.Open(".")
	if err != nil {
		return "", err
	}
	defer d.Close()
	info, err := d.Stat()
	if err != nil {
		return "", err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.IsDir() || stat.Ino != s.Inode {
		return "", fmt.Errorf("DXN snapshot directory inode does not match %s", strconv.FormatUint(s.Inode, 10))
	}
	// DXN NFSv3 exposes the snapshot as an NFS submount with its own FSID.
	mountID, err := readNFSMount(filepath.Join(s.Root, snapDir), s.Export+"/"+snapDir)
	if err != nil {
		return "", err
	}
	return mountID, verifyMountID(d, mountID)
}

// Inventory hashes the snapshot bytes used by the worker. An unreadable or
// unsupported entry fails the freeze instead of producing a partial manifest.
func (s DXNSnapshot) Inventory(ctx context.Context) ([]SnapshotFile, error) {
	root, mountID, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	var files []SnapshotFile
	err = fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("unsupported snapshot entry %q", name)
		}
		f, err := openSnapshotFile(root, name, mountID)
		if err != nil {
			return err
		}
		defer f.Close()
		sum := sha256.New()
		size, err := io.Copy(sum, f)
		if err != nil {
			return err
		}
		data, err := json.Marshal(dxnFileReference{s, name})
		if err != nil {
			return err
		}
		files = append(files, SnapshotFile{name, path.Join(s.LiveDir, name),
			DXNSnapshotPrefix + base64.RawURLEncoding.EncodeToString(data), size, hex.EncodeToString(sum.Sum(nil))})
		return nil
	})
	return files, err
}

func OpenDXNSnapshotReference(ctx context.Context, reference string) (*os.File, error) {
	encoded, ok := strings.CutPrefix(reference, DXNSnapshotPrefix)
	if !ok {
		return nil, errors.New("invalid DXN snapshot reference")
	}
	data, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, err
	}
	var ref dxnFileReference
	if err = json.Unmarshal(data, &ref); err != nil {
		return nil, err
	}
	root, mountID, err := ref.Snapshot.open(ctx)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return openSnapshotFile(root, ref.Relative, mountID)
}

func openSnapshotFile(root *os.Root, relative, mountID string) (*os.File, error) {
	if relative == "." || !fs.ValidPath(relative) {
		return nil, errors.New("invalid snapshot file path")
	}
	f, err := root.Open(relative)
	if err != nil {
		return nil, err
	}
	if err := verifyNFSFile(f, mountID); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}
