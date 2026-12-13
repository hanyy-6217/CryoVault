package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"cryovault/internal/safety"
)

type recoveryMirror interface {
	safety.Reader
	ReconcileRecovery(context.Context, recoveryReceiptAuthority, string) (safety.State, error)
}

type recoveryReceiptAuthority interface {
	ReadRecovery(context.Context, string) (safety.RecoveryResult, error)
}

type signedRecoveryInput struct {
	Request safety.RecoveryRequest
	Votes   []safety.SignedRecoveryVote
}

func readRecoveryDocument[T any](input io.Reader, kind string) (T, error) {
	var empty T
	const maxInput = 64 * 1024
	raw, err := io.ReadAll(io.LimitReader(input, maxInput+1))
	if err != nil {
		return empty, fmt.Errorf("read %s: %w", kind, err)
	}
	if len(raw) > maxInput {
		return empty, fmt.Errorf("%s exceeds %d bytes", kind, maxInput)
	}
	if !utf8.Valid(raw) {
		return empty, fmt.Errorf("%s must use valid UTF-8", kind)
	}
	if err := checkRecoveryJSONValue(json.NewDecoder(bytes.NewReader(raw))); err != nil {
		return empty, fmt.Errorf("read %s: %w", kind, err)
	}
	return readEvidence[T](bytes.NewReader(raw), kind)
}

func checkRecoveryJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	container, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	fields := make(map[string]struct{})
	for decoder.More() {
		if container == '{' {
			key, err := decoder.Token()
			if err != nil {
				return err
			}
			// Match the case-folded field lookup used by encoding/json.
			name := strings.Map(func(r rune) rune {
				for next := unicode.SimpleFold(r); next > r; next = unicode.SimpleFold(r) {
					r = next
				}
				return unicode.SimpleFold(r)
			}, key.(string))
			if _, exists := fields[name]; exists {
				return errors.New("duplicate JSON field")
			}
			fields[name] = struct{}{}
		}
		if err := checkRecoveryJSONValue(decoder); err != nil {
			return err
		}
	}
	_, err = decoder.Token()
	return err
}

func safetyRecoveryVotePayload(args []string, input io.Reader) (any, error) {
	flags := flag.NewFlagSet("safety recovery-vote-payload", flag.ContinueOnError)
	principal := flags.String("principal", "", "principal whose vote will be signed")
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	if flags.NArg() != 0 || *principal == "" {
		return nil, fmt.Errorf("recovery-vote-payload requires --principal")
	}
	request, err := readRecoveryDocument[safety.RecoveryRequest](input, "recovery request")
	if err != nil {
		return nil, err
	}
	return safety.PrepareRecoveryVote(request, *principal)
}

func safetyRecovery(args []string, action string, input io.Reader) (any, error) {
	flags := flag.NewFlagSet("safety "+action, flag.ContinueOnError)
	var options safetyEndpointFlags
	options.register(flags)
	clusterFile := flags.String("fdb-cluster-file", "", "explicit FoundationDB cluster file for the safety mirror")
	recoveryID := flags.String("recovery-id", "", "authority recovery receipt to mirror, for reconcile-recovery only")
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	if flags.NArg() != 0 || options.endpoint == "" || options.cluster == "" || *clusterFile == "" {
		return nil, fmt.Errorf("safety %s requires --endpoint, --cluster and --fdb-cluster-file", action)
	}
	if action == "reconcile-recovery" {
		if *recoveryID == "" {
			return nil, fmt.Errorf("reconcile-recovery requires --recovery-id")
		}
	} else if *recoveryID != "" {
		return nil, fmt.Errorf("recovery ID comes from the signed request")
	}
	mirror, closeMirror, err := openRecoveryMirror(*clusterFile, options.cluster)
	if err != nil {
		return nil, err
	}
	defer closeMirror()

	var signed signedRecoveryInput
	if action != "reconcile-recovery" {
		signed, err = readRecoveryDocument[signedRecoveryInput](input, "signed recovery request")
		if err != nil {
			return nil, err
		}
		if len(signed.Votes) != 2 || signed.Request.Scope != options.cluster {
			return nil, fmt.Errorf("signed recovery requires exactly two votes for the selected cluster")
		}
	}

	authority, closeClient, err := options.open()
	if err != nil {
		return nil, err
	}
	defer closeClient()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if action == "reconcile-recovery" {
		return mirror.ReconcileRecovery(ctx, authority, *recoveryID)
	}
	votes := [2]safety.SignedRecoveryVote{signed.Votes[0], signed.Votes[1]}
	if action == "authorize-recovery" {
		permit, err := authority.AuthorizeRegisteredRecovery(ctx, signed.Request, votes, mirror)
		if errors.Is(err, safety.ErrUnavailable) {
			return nil, fmt.Errorf("permit outcome unavailable; inspect or retry the same signed request: %w", err)
		}
		return permit, err
	}
	result, err := authority.ApplyRegisteredRecovery(ctx, signed.Request, votes, mirror)
	if errors.Is(err, safety.ErrUnavailable) {
		return nil, fmt.Errorf("recovery outcome unavailable; inspect or retry the same signed request: %w", err)
	}
	return result, err
}
