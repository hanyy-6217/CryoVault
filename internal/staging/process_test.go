package staging_test

import (
	"bufio"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cryovault/internal/staging"
)

func TestStageProcessRestart(t *testing.T) {
	dir := t.TempDir()
	ready := []byte("committed content")
	receipt := staging.Blob{SHA256: fmt.Sprintf("%x", sha256.Sum256(ready)), Size: int64(len(ready))}
	child, input, output := startStageProcess(t, dir)
	if _, err := input.Write(ready); err != nil {
		t.Fatal(err)
	}
	if err := input.Close(); err != nil {
		t.Fatal(err)
	}
	// The child reports success only after both the payload and directory
	// have been synced. Keep the process alive long enough to kill it.
	if line, err := output.ReadString('\n'); err != nil || line != receipt.SHA256+"\n" {
		t.Fatalf("child did not confirm local durability: %q, %v", line, err)
	}
	killStageProcess(t, child)

	pending := []byte("interrupted write")
	child, input, _ = startStageProcess(t, dir)
	if _, err := input.Write(pending); err != nil {
		t.Fatal(err)
	}
	waitForPartialFile(t, dir, pending)
	killStageProcess(t, child)
	// The second process saw no EOF. Its tentative bytes must remain
	// separate from published blobs when its defers cannot run.
	pendingPath := filepath.Join(dir, fmt.Sprintf("%x", sha256.Sum256(pending)))
	if _, err := os.Lstat(pendingPath); !os.IsNotExist(err) {
		t.Fatalf("interrupted stream became visible by digest: %v", err)
	}
	got, err := staging.StoreVerified(dir, strings.NewReader(string(ready)), receipt)
	if err != nil || got != receipt {
		t.Fatalf("restart failed to verify earlier durable content: %+v, %v", got, err)
	}
	waitForPartialFile(t, dir, pending)
}

func TestStageProcessHelper(t *testing.T) {
	dir := os.Getenv("CRYOVAULT_STAGE_TEST_DIRECTORY")
	if dir == "" {
		return
	}
	receipt, err := staging.Store(dir, os.Stdin)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println(receipt.SHA256)
	// Keep a live timer so the test process stays around for SIGKILL.
	time.Sleep(30 * time.Second)
}

func startStageProcess(t *testing.T, dir string) (*exec.Cmd, io.WriteCloser, *bufio.Reader) {
	t.Helper()
	return startStagingHelper(t, dir, "TestStageProcessHelper")
}

func startStagingHelper(t *testing.T, dir, testName string) (*exec.Cmd, io.WriteCloser, *bufio.Reader) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+testName+"$")
	cmd.Env = append(os.Environ(), "CRYOVAULT_STAGE_TEST_DIRECTORY="+dir)
	input, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		_ = cmd.Wait()
	})
	return cmd, input, bufio.NewReader(output)
}

func waitForPartialFile(t *testing.T, dir string, pending []byte) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		paths, err := filepath.Glob(filepath.Join(dir, ".incoming-*"))
		if err != nil {
			t.Fatal(err)
		}
		if len(paths) == 1 {
			data, err := os.ReadFile(paths[0])
			if err == nil && string(data) == string(pending) {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("incomplete write did not remain in a separate tentative file")
}

func killStageProcess(t *testing.T, child *exec.Cmd) {
	t.Helper()
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := child.Wait(); err == nil || child.ProcessState.Exited() {
		t.Fatalf("child did not terminate by signal: %v", err)
	}
}
