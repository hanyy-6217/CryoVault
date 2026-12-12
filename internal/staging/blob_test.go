package staging_test

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"cryovault/internal/staging"
)

const abcSHA256 = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"

func TestStorePublishesOneImmutableBlobWithConcurrentRetries(t *testing.T) {
	dir := t.TempDir()
	var saves sync.WaitGroup
	for range 8 {
		saves.Add(1)
		go func() {
			defer saves.Done()
			result, err := staging.Store(dir, strings.NewReader("abc"))
			if err != nil {
				t.Error(err)
				return
			}
			if result.SHA256 != abcSHA256 || result.Size != 3 {
				t.Errorf("wrong blob receipt: %+v", result)
			}
		}()
	}
	saves.Wait()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != abcSHA256 {
		t.Fatalf("expected one content-addressed blob, got %v", entries)
	}
	data, err := os.ReadFile(filepath.Join(dir, abcSHA256))
	if err != nil || string(data) != "abc" {
		t.Fatalf("unexpected persisted blob %q: %v", data, err)
	}
}

func TestStoreFailsClosedOnCorruptExistingBlob(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, abcSHA256)
	if err := os.WriteFile(path, []byte("bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := staging.Store(dir, strings.NewReader("abc")); err == nil {
		t.Fatal("corrupt existing content must not be acknowledged")
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "bad" {
		t.Fatalf("existing file was modified: %q, %v", data, err)
	}
}

func TestStoreFailedReadLeavesNoPublishedBlob(t *testing.T) {
	dir := t.TempDir()
	input := io.MultiReader(strings.NewReader("partial"), failingReader{})
	if _, err := staging.Store(dir, input); err == nil {
		t.Fatal("partial data should not be acknowledged")
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("failed operation left files: %v, %v", entries, err)
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) {
	return 0, errors.New("input interrupted")
}

func TestStoreVerifiedDiscardsMismatchedRecallBeforePublishing(t *testing.T) {
	dir := t.TempDir()
	expected := staging.Blob{SHA256: abcSHA256, Size: 3}
	for _, body := range []string{"ab", "abcd", "xyz"} {
		if _, err := staging.StoreVerified(dir, strings.NewReader(body), expected); !errors.Is(err, staging.ErrBlobMismatch) {
			t.Fatalf("bad recall %q returned %v", body, err)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("invalid recall left staged files: %v, %v", entries, err)
	}

	got, err := staging.StoreVerified(dir, strings.NewReader("abc"), expected)
	if err != nil || got != expected {
		t.Fatalf("good recall returned %+v, %v", got, err)
	}
	data, err := os.ReadFile(filepath.Join(dir, abcSHA256))
	if err != nil || string(data) != "abc" {
		t.Fatalf("verified recall staged %q: %v", data, err)
	}
}

func TestStoreDirectoryReplacementDoesNotLeakTentativeFile(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, "staging")
	moved := filepath.Join(parent, "moved")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}

	input := io.MultiReader(strings.NewReader("ab"), &onRead{Reader: strings.NewReader("c"), beforeRead: func() {
		if err := os.Rename(dir, moved); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}})
	if got, err := staging.Store(dir, input); got != (staging.Blob{}) || err == nil {
		t.Fatalf("staging into a replaced path returned %+v, %v", got, err)
	}
	for _, path := range []string{dir, moved} {
		if entries, err := os.ReadDir(path); err != nil || len(entries) != 0 {
			t.Fatalf("failed store left content in %s: %v, %v", path, entries, err)
		}
	}

	expected := staging.Blob{SHA256: abcSHA256, Size: 3}
	if got, err := staging.StoreVerified(dir, strings.NewReader("abc"), expected); got != expected || err != nil {
		t.Fatalf("retry into the current directory returned %+v, %v", got, err)
	}
}

type onRead struct {
	io.Reader
	beforeRead func()
}

func (r *onRead) Read(data []byte) (int, error) {
	if r.beforeRead != nil {
		r.beforeRead()
		r.beforeRead = nil
	}
	return r.Reader.Read(data)
}
