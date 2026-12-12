//go:build linux

package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestSafetyTokenStaysOnConfiguredOriginAndTransaction(t *testing.T) {
	var attached, redirected atomic.Bool
	redirectTarget := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirected.Store(true)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer redirectTarget.Close()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		attached.Store(request.Header.Get("Authorization") == "private-token")
		http.Redirect(w, request, redirectTarget.URL+"/v3/kv/txn", http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	client := server.Client()
	if err := addSafetyToken(client, server.URL, writeToken(t, "private-token\n", 0o600)); err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	_, err := client.Post(server.URL+"/v3/kv/txn", "application/json", strings.NewReader("{}"))
	if err == nil || !attached.Load() || redirected.Load() {
		t.Fatalf("unexpected credential routing: attached=%v redirected=%v err=%v", attached.Load(), redirected.Load(), err)
	}
}

func TestSafetyTokenRejectsUnsafeFileOrTransport(t *testing.T) {
	endpoint := "https://127.0.0.1:1234"
	private := writeToken(t, "private-token", 0o600)
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(private, link); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ endpoint, file string }{
		{"http://127.0.0.1:1234", private},
		{endpoint, writeToken(t, "private-token", 0o644)},
		{endpoint, writeToken(t, "private-token\nheader", 0o600)},
		{endpoint, writeToken(t, strings.Repeat("x", maxSafetyTokenBytes+1), 0o600)},
		{endpoint, link},
	} {
		if err := addSafetyToken(&http.Client{}, tc.endpoint, tc.file); err == nil || strings.Contains(err.Error(), "private-token") {
			t.Fatalf("unsafe token input accepted or exposed: %v", err)
		}
	}
}

func writeToken(t *testing.T, text string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte(text), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	return path
}
