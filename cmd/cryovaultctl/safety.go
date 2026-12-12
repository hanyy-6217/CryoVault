package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"cryovault/internal/safety"
)

type safetyEndpointFlags struct {
	endpoint, cluster, ca, cert, key, tokenFile string
}

func (options *safetyEndpointFlags) register(flags *flag.FlagSet) {
	flags.StringVar(&options.endpoint, "endpoint", "", "etcd endpoint (HTTPS or local loopback)")
	flags.StringVar(&options.cluster, "cluster", "", "CryoVault cluster ID")
	flags.StringVar(&options.ca, "ca", "", "PEM CA bundle for verifying the HTTPS endpoint")
	flags.StringVar(&options.cert, "cert", "", "PEM client certificate")
	flags.StringVar(&options.key, "key", "", "PEM client private key file")
	flags.StringVar(&options.tokenFile, "token-file", "", "private file with an etcd gateway authorization token (HTTPS only)")
}

func (options safetyEndpointFlags) open() (*safety.EtcdStops, func(), error) {
	client, err := safetyStatusClient(options.endpoint, options.ca, options.cert, options.key)
	if err != nil {
		return nil, nil, err
	}
	if options.tokenFile != "" {
		if err := addSafetyToken(client, options.endpoint, options.tokenFile); err != nil {
			client.CloseIdleConnections()
			return nil, nil, err
		}
	}
	authority, err := safety.NewEtcdStops(options.endpoint, options.cluster, client)
	if err != nil {
		client.CloseIdleConnections()
		return nil, nil, err
	}
	return authority, client.CloseIdleConnections, nil
}

func safetyStatus(args []string) (any, error) {
	flags := flag.NewFlagSet("safety status", flag.ContinueOnError)
	var options safetyEndpointFlags
	options.register(flags)
	stopID := flags.String("stop-id", "", "active scoped stop ID for per-session acknowledgments")
	recoveryID := flags.String("recovery-id", "", "recovery ID for authority permit and receipt inspection (JSON)")
	format := flags.String("format", "json", "output format: json or prometheus")
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	if flags.NArg() != 0 || options.endpoint == "" || options.cluster == "" {
		return nil, fmt.Errorf("safety status requires --endpoint and --cluster")
	}
	if *format != "json" && *format != "prometheus" {
		return nil, fmt.Errorf("unsupported safety status output format %q", *format)
	}
	if *recoveryID != "" && (*stopID != "" || *format != "json") {
		return nil, fmt.Errorf("--recovery-id requires JSON output and cannot be used with --stop-id")
	}
	authority, closeClient, err := options.open()
	if err != nil {
		return nil, err
	}
	defer closeClient()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if *recoveryID != "" {
		return authority.InspectRecovery(ctx, *recoveryID)
	}
	report, err := authority.Inspect(ctx, *stopID)
	if err != nil {
		return nil, err
	}
	if *format == "prometheus" {
		return safetyMetrics(report, time.Now()), nil
	}
	return report, nil
}

func safetyDrain(args []string) (any, error) {
	return safetyStop(args, "drain", safety.DrainScheduling)
}

func safetyHalt(args []string) (any, error) {
	return safetyStop(args, "halt", safety.HaltImmediate)
}

func safetyStop(args []string, action string, target safety.Mode) (any, error) {
	flags := flag.NewFlagSet("safety "+action, flag.ContinueOnError)
	var options safetyEndpointFlags
	options.register(flags)
	command := safety.StopCommand{Target: target}
	flags.StringVar(&command.ID, "id", "", "stable operator-chosen stop command ID")
	flags.StringVar(&command.Actor, "actor", "", "operator identity recorded in the receipt")
	flags.StringVar(&command.Reason, "reason", "", "reason for the scheduling drain")
	flags.StringVar(&command.Fence.Incarnation, "incarnation", "", "expected cluster incarnation")
	flags.Uint64Var(&command.Fence.Epoch, "epoch", 0, "expected Stop Epoch")
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	epochSet := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "epoch" {
			epochSet = true
		}
	})
	if flags.NArg() != 0 || options.endpoint == "" || options.cluster == "" || !epochSet ||
		strings.TrimSpace(command.ID) == "" || strings.TrimSpace(command.Actor) == "" ||
		strings.TrimSpace(command.Reason) == "" || strings.TrimSpace(command.Fence.Incarnation) == "" {
		return nil, fmt.Errorf("safety %s requires --endpoint, --cluster, --id, --actor, --reason, --incarnation and --epoch", action)
	}
	authority, closeClient, err := options.open()
	if err != nil {
		return nil, err
	}
	defer closeClient()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	apply := authority.ApplyStop
	if target == safety.HaltImmediate {
		apply = authority.RequestRegisteredHalt
	}
	result, err := apply(ctx, command)
	if errors.Is(err, safety.ErrUnavailable) {
		return nil, fmt.Errorf("%s receipt unavailable; retry with the same command ID and arguments: %w", action, err)
	}
	if err != nil {
		return nil, err
	}
	return result, nil
}

func safetyStatusClient(endpoint, ca, cert, key string) (*http.Client, error) {
	client := &http.Client{Timeout: 2 * time.Second}
	if ca == "" && cert == "" && key == "" {
		return client, nil
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" {
		return nil, fmt.Errorf("safety TLS options require an HTTPS endpoint")
	}
	if (cert == "") != (key == "") {
		return nil, fmt.Errorf("safety requires --cert and --key together")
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
