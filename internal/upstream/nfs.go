// Package upstream opens sources selected by a read-only upstream adapter.
package upstream

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const NFSPrefix = "cryo-nfs-v1:"

// NFSVersion binds a version to a particular export and read-only mount.
// VersionPath is supplied by the upstream, for example a path in a snapshot
// or one of its immutable generation directories.
type NFSVersion struct {
	Instance    string
	Export      string
	Root        string
	SourceKey   string
	Version     string
	VersionPath string
}

func (v NFSVersion) validate() error {
	host, path, ok := strings.Cut(v.Export, ":/")
	if !ok || host == "" || path == "" || strings.ContainsAny(v.Export, "\r\n\x00") ||
		!filepath.IsAbs(v.Root) || filepath.Clean(v.Root) != v.Root || v.Root == "/" ||
		strings.TrimSpace(v.Instance) == "" || strings.TrimSpace(v.Version) == "" {
		return errors.New("source instance, version, absolute mount root and host:/export are required")
	}
	if !fs.ValidPath(v.SourceKey) || !fs.ValidPath(v.VersionPath) ||
		v.SourceKey == "." || v.VersionPath == "." || v.SourceKey == v.VersionPath {
		return errors.New("the source key and its immutable version path must be distinct relative paths")
	}
	return nil
}

func (v NFSVersion) Reference() (string, error) {
	if err := v.validate(); err != nil {
		return "", err
	}
	data, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return NFSPrefix + base64.RawURLEncoding.EncodeToString(data), nil
}

func OpenNFSReference(ctx context.Context, ref string) (*os.File, error) {
	encoded, ok := strings.CutPrefix(ref, NFSPrefix)
	if !ok || len(encoded) > 16384 {
		return nil, errors.New("invalid NFS source reference")
	}
	b, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, err
	}
	var v NFSVersion
	if err = json.Unmarshal(b, &v); err != nil {
		return nil, err
	}
	return v.Open(ctx)
}

func (v NFSVersion) Open(ctx context.Context) (*os.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := v.validate(); err != nil {
		return nil, err
	}
	resolved, err := filepath.EvalSymlinks(v.Root)
	if err != nil {
		return nil, err
	}
	if resolved != v.Root {
		return nil, errors.New("NFS root must be the actual mount path")
	}
	mountID, err := readNFSMount(v.Root, v.Export)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(v.Root)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := root.Open(v.VersionPath)
	if err != nil {
		return nil, err
	}
	if err = verifyNFSFile(f, mountID); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

var unescapeMount = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, "\\")

func readNFSMount(root, export string) (string, error) {
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return "", err
	}
	defer f.Close()
	lines := bufio.NewScanner(f)
	var matchingID string
	for lines.Scan() {
		parts := strings.Fields(lines.Text())
		if len(parts) < 10 || unescapeMount.Replace(parts[4]) != root {
			continue
		}
		if matchingID != "" {
			return "", errors.New("NFS source has stacked mounts")
		}
		before, after, ok := strings.Cut(lines.Text(), " - ")
		if !ok {
			continue
		}
		mountOptions := strings.Fields(before)[5]
		filesystem := strings.Fields(after)
		if len(filesystem) < 3 {
			continue
		}
		if (filesystem[0] != "nfs" && filesystem[0] != "nfs4") ||
			unescapeMount.Replace(filesystem[1]) != export ||
			!strings.Contains(","+mountOptions+",", ",ro,") {
			return "", fmt.Errorf("expected read-only NFS export %s at %s", export, root)
		}
		matchingID = parts[0]
	}
	if err := lines.Err(); err != nil {
		return "", err
	}
	if matchingID == "" {
		return "", fmt.Errorf("no active read-only NFS export %s at %s", export, root)
	}
	return matchingID, nil
}

func verifyNFSFile(f *os.File, expectedMount string) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("NFS source version must be a regular file")
	}
	return verifyMountID(f, expectedMount)
}

func verifyMountID(f *os.File, expectedMount string) error {
	b, err := os.ReadFile("/proc/self/fdinfo/" + strconv.FormatUint(uint64(f.Fd()), 10))
	if err != nil {
		return err
	}
	for _, line := range strings.Split(string(b), "\n") {
		if value, ok := strings.CutPrefix(line, "mnt_id:"); ok && strings.TrimSpace(value) == expectedMount {
			return nil
		}
	}
	return errors.New("NFS version is not on the bound export mount")
}
