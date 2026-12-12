package main

import (
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
)

const maxSafetyTokenBytes = 8192

func addSafetyToken(client *http.Client, endpoint, path string) error {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" {
		return errors.New("safety status tokens require an HTTPS endpoint")
	}
	file, err := openSafetyToken(path)
	if err != nil {
		return err
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, maxSafetyTokenBytes+1))
	if err := errors.Join(readErr, file.Close()); err != nil {
		return errors.New("could not read etcd token file")
	}
	token := strings.TrimSuffix(strings.TrimSuffix(string(raw), "\n"), "\r")
	if len(raw) > maxSafetyTokenBytes || token == "" || strings.ContainsFunc(token, func(c rune) bool {
		return c < 0x21 || c > 0x7e
	}) {
		return errors.New("invalid etcd token file contents")
	}
	transport, ok := client.Transport.(*http.Transport)
	if !ok {
		transport = http.DefaultTransport.(*http.Transport).Clone()
	}
	client.Transport = etcdTokenTransport{Transport: transport, host: u.Host, token: token}
	return nil
}

type etcdTokenTransport struct {
	*http.Transport
	host  string
	token string
}

func (transport etcdTokenTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.Method != http.MethodPost || request.URL.Scheme != "https" || request.URL.Host != transport.host ||
		request.URL.EscapedPath() != "/v3/kv/txn" {
		return nil, errors.New("etcd token request outside the configured HTTPS transaction endpoint")
	}
	request = request.Clone(request.Context())
	request.Header.Set("Authorization", transport.token)
	return transport.Transport.RoundTrip(request)
}
