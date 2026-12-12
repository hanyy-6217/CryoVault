package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSafetyStatusTLS(t *testing.T) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	clients := x509.NewCertPool()
	clients.AddCert(leaf)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	server.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clients}
	server.StartTLS()
	t.Cleanup(server.Close)
	privateDER, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	path := func(name, kind string, data []byte) string {
		t.Helper()
		target := filepath.Join(directory, name)
		if err := os.WriteFile(target, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0600); err != nil {
			t.Fatal(err)
		}
		return target
	}
	ca := path("ca.pem", "CERTIFICATE", server.Certificate().Raw)
	cert := path("client.pem", "CERTIFICATE", der)
	key := path("key.pem", "PRIVATE KEY", privateDER)
	tests := []struct {
		name, endpoint, ca, cert, key string
		configError, connectError     bool
	}{
		{name: "trusted mutual TLS", endpoint: server.URL, ca: ca, cert: cert, key: key},
		{name: "missing client pair", endpoint: server.URL, ca: ca, connectError: true},
		{name: "untrusted server CA", endpoint: server.URL, ca: cert, cert: cert, key: key, connectError: true},
		{name: "missing client key", endpoint: server.URL, ca: ca, cert: cert, configError: true},
		{name: "no certificates in CA bundle", endpoint: server.URL, ca: key, configError: true},
		{name: "plaintext", endpoint: "http://127.0.0.1:1", ca: ca, configError: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client, err := safetyStatusClient(test.endpoint, test.ca, test.cert, test.key)
			if test.configError {
				if err == nil {
					t.Fatal("expected TLS configuration error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseIdleConnections()
			response, err := client.Get(test.endpoint)
			if response != nil {
				response.Body.Close()
			}
			if test.connectError {
				if err == nil {
					t.Fatal("expected transport authentication failure")
				}
				return
			}
			if err != nil || response.StatusCode != http.StatusNoContent {
				t.Fatalf("TLS status request failed: %v", err)
			}
		})
	}
}
