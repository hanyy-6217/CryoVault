//go:build !linux

package main

import (
	"errors"
	"io"
)

func openSafetyToken(string) (io.ReadCloser, error) {
	return nil, errors.New("safety status token files require Linux private regular-file opens")
}
