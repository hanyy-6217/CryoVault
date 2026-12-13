//go:build foundationdb && cgo

package main

/*
#define FDB_API_VERSION 740
#include <foundationdb/fdb_c.h>
*/
import "C"

import (
	"context"
	"fmt"
	"os"

	"cryovault/internal/safety"
	"cryovault/internal/safety/fdbmirror"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

type cliRecoveryMirror struct{ *fdbmirror.Mirror }

func safetyFDBClientVersion() (any, error) {
	if err := fdb.APIVersion(740); err != nil {
		return nil, err
	}
	version := C.GoString(C.fdb_get_client_version())
	if version == "" {
		return nil, fmt.Errorf("FoundationDB client did not report its version")
	}
	return version, nil
}

func (m cliRecoveryMirror) ReconcileRecovery(ctx context.Context, authority recoveryReceiptAuthority, id string) (safety.State, error) {
	return m.Mirror.ReconcileRecovery(ctx, authority, id)
}

func openRecoveryMirror(clusterFile, cluster string) (recoveryMirror, func(), error) {
	info, err := os.Stat(clusterFile)
	if err != nil {
		return nil, nil, fmt.Errorf("open FoundationDB cluster file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("FoundationDB cluster file must be a regular file")
	}
	if err := fdb.APIVersion(740); err != nil {
		return nil, nil, err
	}
	db, err := fdb.OpenDatabase(clusterFile)
	if err != nil {
		return nil, nil, err
	}
	mirror, err := fdbmirror.New(db, cluster)
	if err != nil {
		db.Close()
		return nil, nil, err
	}
	return cliRecoveryMirror{mirror}, db.Close, nil
}
