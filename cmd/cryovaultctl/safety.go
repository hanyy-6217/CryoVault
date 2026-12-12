package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"time"

	"cryovault/internal/safety"
)

func safetyStatus(args []string) (safety.Inspection, error) {
	flags := flag.NewFlagSet("safety status", flag.ContinueOnError)
	endpoint := flags.String("endpoint", "", "etcd endpoint (HTTPS or local loopback)")
	cluster := flags.String("cluster", "", "CryoVault cluster ID")
	stopID := flags.String("stop-id", "", "active scoped stop ID for per-session acknowledgments")
	ca := flags.String("ca", "", "PEM CA bundle for verifying the HTTPS endpoint")
	cert := flags.String("cert", "", "PEM client certificate")
	key := flags.String("key", "", "PEM client private key file")
	if err := flags.Parse(args); err != nil {
		return safety.Inspection{}, err
	}
	if flags.NArg() != 0 || *endpoint == "" || *cluster == "" {
		return safety.Inspection{}, fmt.Errorf("safety status requires --endpoint and --cluster")
	}
	client, err := safetyStatusClient(*endpoint, *ca, *cert, *key)
	if err != nil {
		return safety.Inspection{}, err
	}
	defer client.CloseIdleConnections()
	authority, err := safety.NewEtcdStops(*endpoint, *cluster, client)
	if err != nil {
		return safety.Inspection{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return authority.Inspect(ctx, *stopID)
}

func safetyStatusClient(endpoint, ca, cert, key string) (*http.Client, error) {
	client := &http.Client{Timeout: 2 * time.Second}
	if ca == "" && cert == "" && key == "" {
		return client, nil
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" {
		return nil, fmt.Errorf("safety status TLS options require an HTTPS endpoint")
	}
	if (cert == "") != (key == "") {
		return nil, fmt.Errorf("safety status requires --cert and --key together")
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	if ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, fmt.Errorf("read etcd CA bundle: %w", err)
		}
		config.RootCAs = x509.NewCertPool()
		if !config.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("etcd CA bundle contains no certificates")
		}
	}
	if cert != "" {
		pair, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			return nil, fmt.Errorf("load etcd client certificate and key: %w", err)
		}
		config.Certificates = []tls.Certificate{pair}
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = config
	client.Transport = transport
	return client, nil
}
