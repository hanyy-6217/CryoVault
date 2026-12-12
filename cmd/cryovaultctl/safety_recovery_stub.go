//go:build !foundationdb || !cgo

package main

import "fmt"

func openRecoveryMirror(_, _ string) (recoveryMirror, func(), error) {
	return nil, nil, fmt.Errorf("safety recovery requires an FDB-enabled build (-tags foundationdb with cgo)")
}
