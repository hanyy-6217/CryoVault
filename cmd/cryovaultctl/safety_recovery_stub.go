//go:build !foundationdb || !cgo

package main

import "fmt"

func safetyFDBClientVersion() (any, error) {
	return nil, fmt.Errorf("this build does not link the FoundationDB client")
}

func openRecoveryMirror(_, _ string) (recoveryMirror, func(), error) {
	return nil, nil, fmt.Errorf("safety recovery requires an FDB-enabled build (-tags foundationdb with cgo)")
}
