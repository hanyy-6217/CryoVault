package staging

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestStoreSyncsVerifiedExistingInodeBeforeAcknowledgement(t *testing.T) {
	for _, tc := range []struct {
		name string
		sync func(*testing.T, *os.File, string) error
	}{
		{"EIO from retained inode", func(t *testing.T, file *os.File, destination string) error {
			return unix.EIO
		}},
		{"replace digest name during retained sync", func(t *testing.T, file *os.File, destination string) error {
			if err := os.Rename(destination, destination+".old"); err != nil {
				t.Fatal(err)
			}
			// Even matching content at the same path is a different inode
			// and was not covered by the retained file's sync.
			if err := os.WriteFile(destination, []byte("abc"), 0o600); err != nil {
				t.Fatal(err)
			}
			return file.Sync()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			expected := syncTestReceipt()
			destination := filepath.Join(dir, expected.SHA256)
			// Simulate a matching imported file that has been closed without fsync.
			if err := os.WriteFile(destination, []byte("abc"), 0o600); err != nil {
				t.Fatal(err)
			}
			retained, err := os.Stat(destination)
			if err != nil {
				t.Fatal(err)
			}
			directory, err := os.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer directory.Close()
			synced := 0
			got, err := storeAt(dir, directory, strings.NewReader("abc"), &expected, func(file *os.File) error {
				synced++
				inode, err := file.Stat()
				if err != nil || !os.SameFile(inode, retained) {
					t.Fatalf("sync targeted the discarded candidate rather than the retained inode: %v", err)
				}
				return tc.sync(t, file, destination)
			}, (*os.File).Sync)
			if synced != 1 || got != (Blob{}) || err == nil {
				t.Fatalf("unsafe acknowledgement or missing retained sync: receipt=%+v err=%v syncs=%d", got, err, synced)
			}
			if tc.name == "EIO from retained inode" {
				if !errors.Is(err, unix.EIO) {
					t.Fatalf("retained writeback error was lost: %v", err)
				}
				if inode, err := os.Stat(destination); err != nil || !os.SameFile(inode, retained) {
					t.Fatalf("writeback failure replaced existing content: %v", err)
				}
			} else {
				if !strings.Contains(err.Error(), "changed during verification") {
					t.Fatalf("unexpected replacement error: %v", err)
				}
				if inode, err := os.Stat(destination + ".old"); err != nil || !os.SameFile(inode, retained) {
					t.Fatalf("replacement check touched original content: %v", err)
				}
			}
			if pending, err := filepath.Glob(filepath.Join(dir, ".incoming-*")); err != nil || len(pending) != 0 {
				t.Fatalf("failed duplicate path left tentative files: %v, %v", pending, err)
			}
			current, err := os.Stat(destination)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := StoreVerified(dir, strings.NewReader("abc"), expected); got != expected || err != nil {
				t.Fatalf("normal retry did not verify and sync the current destination: %+v, %v", got, err)
			}
			if inode, err := os.Stat(destination); err != nil || !os.SameFile(inode, current) {
				t.Fatalf("retry changed the inode rather than reusing it: %v", err)
			}
		})
	}
}

func TestStoreFirstPublishVerifiesDigestNameAfterDirectorySync(t *testing.T) {
	for _, replaceName := range []bool{true, false} {
		name := "replace digest inode"
		if !replaceName {
			name = "remove digest name"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			expected := syncTestReceipt()
			destination := filepath.Join(dir, expected.SHA256)
			directory, err := os.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer directory.Close()

			syncs := 0
			got, err := storeAt(dir, directory, strings.NewReader("abc"), &expected, func(*os.File) error {
				t.Fatal("first publication unexpectedly used the duplicate sync path")
				return nil
			}, func(file *os.File) error {
				syncs++
				if err := os.Rename(destination, destination+".shifted"); err != nil {
					t.Fatal(err)
				}
				if replaceName {
					if err := os.WriteFile(destination, []byte("abc"), 0o600); err != nil {
						t.Fatal(err)
					}
				}
				return file.Sync()
			})
			if syncs != 1 || got != (Blob{}) || err == nil {
				t.Fatalf("unsafe acknowledgement after digest binding changed: receipt=%+v err=%v syncs=%d", got, err, syncs)
			}
			if replaceName && !strings.Contains(err.Error(), "changed during verification") {
				t.Fatalf("unexpected replacement error: %v", err)
			}
			if !replaceName && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unexpected missing digest error: %v", err)
			}
			if data, err := os.ReadFile(destination + ".shifted"); err != nil || string(data) != "abc" {
				t.Fatalf("the original bytes were not retained: %q, %v", data, err)
			}
			if pending, err := filepath.Glob(filepath.Join(dir, ".incoming-*")); err != nil || len(pending) != 0 {
				t.Fatalf("first publication left tentative files: %v, %v", pending, err)
			}
		})
	}
}
