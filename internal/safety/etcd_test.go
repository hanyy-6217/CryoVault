package safety

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (send roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return send(r)
}

func loopbackURL(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return "http://" + l.Addr().String()
}

func TestEtcdStopsRejectsPlaintextOutsideLoopback(t *testing.T) {
	for _, endpoint := range []string{"http://192.0.2.4:2379", "http://etcd.test:2379", "http://127.0.0.1:2379/?query=1"} {
		if _, err := NewEtcdStops(endpoint, "test", http.DefaultClient); err == nil {
			t.Fatalf("accepted invalid etcd endpoint %q", endpoint)
		}
	}
	if _, err := NewEtcdStops("https://etcd.test:2379", "test", http.DefaultClient); err != nil {
		t.Fatal(err)
	}
}

func TestEtcdStopRecovery(t *testing.T) {
	binary := os.Getenv("CRYOVAULT_TEST_ETCD")
	if binary == "" {
		t.Skip("set CRYOVAULT_TEST_ETCD to the isolated test etcd executable")
	}
	dir := t.TempDir()
	clientAddress, peerAddress := loopbackURL(t), loopbackURL(t)
	client := &http.Client{Timeout: time.Second}
	store, err := NewEtcdStops(clientAddress, "integration", client)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	start := func() func() {
		t.Helper()
		log, err := os.OpenFile(filepath.Join(dir, "etcd.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		processCtx, stopProcess := context.WithCancel(ctx)
		proc := exec.CommandContext(processCtx, binary, "--name", "cv020",
			"--data-dir", filepath.Join(dir, "data"),
			"--listen-client-urls", clientAddress, "--advertise-client-urls", clientAddress,
			"--listen-peer-urls", peerAddress, "--initial-advertise-peer-urls", peerAddress,
			"--initial-cluster", "cv020="+peerAddress)
		proc.Stdout, proc.Stderr = log, log
		if err := proc.Start(); err != nil {
			stopProcess()
			log.Close()
			t.Fatal(err)
		}
		var once sync.Once
		stop := func() {
			once.Do(func() {
				stopProcess()
				_ = proc.Wait()
				_ = log.Close()
			})
		}
		t.Cleanup(stop)
		for range 75 {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, clientAddress+"/readyz", nil)
			if err != nil {
				t.Fatal(err)
			}
			response, err := client.Do(req)
			if err == nil {
				response.Body.Close()
				if response.StatusCode == http.StatusOK {
					return stop
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		stop()
		logs, _ := os.ReadFile(log.Name())
		t.Fatalf("etcd did not become ready: %s", logs)
		return nil
	}
	stop := start()
	if _, err := store.ReadSafety(ctx); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("uninitialized store can be read: %v", err)
	}
	running := State{Fence: Fence{Incarnation: "inc-a", Epoch: 4}, Mode: Running}
	state, _ := json.Marshal(running)
	seed := gatewayTxn{Success: []gatewayOperation{
		{Put: &gatewayPut{Key: []byte(store.prefix + "state"), Value: state}},
	}}
	if response, err := store.txn(ctx, seed); err != nil || !response.Succeeded {
		t.Fatalf("fixture bootstrap: %v, %v", response, err)
	}

	// Deliver the real etcd transaction, then discard its response.
	faultClient := &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		repeatableBody, err := req.GetBody()
		if err != nil {
			return nil, err
		}
		defer repeatableBody.Close()
		var sent gatewayTxn
		if err = json.NewDecoder(repeatableBody).Decode(&sent); err != nil {
			return nil, err
		}
		result, err := http.DefaultTransport.RoundTrip(req)
		if err == nil && len(sent.Compare) != 0 && result.StatusCode == http.StatusOK {
			result.Body.Close()
			return nil, errors.New("injected loss after etcd commit")
		}
		return result, err
	})}
	withLostReply, err := NewEtcdStops(clientAddress, "integration", faultClient)
	if err != nil {
		t.Fatal(err)
	}
	request := StopCommand{ID: "stop-1", Actor: "test-operator", Reason: "test drain",
		Fence: running.Fence, Target: DrainScheduling}
	if _, err := withLostReply.ApplyStop(ctx, request); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("missing response must leave outcome unknown, got %v", err)
	}
	saved, err := store.ApplyStop(ctx, request)
	if err != nil || saved.State.Mode != DrainScheduling || saved.State.Fence.Epoch != 5 {
		t.Fatalf("did not reconcile committed stop: %+v, %v", saved, err)
	}

	stale := Admission{OperationID: "read-test", Fence: running.Fence, Action: Read, Deadline: time.Now().Add(time.Minute)}
	if err := Check(ctx, store, reading(running), stale, time.Now); !errors.Is(err, ErrMismatch) {
		t.Fatalf("lagging mirror vs real Stop Epoch: %v", err)
	}
	stop()
	if err := Check(ctx, store, reading(saved.State), stale, time.Now); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("unavailable etcd during stop: %v", err)
	}
	start()
	persisted, err := store.ReadSafety(ctx)
	if err != nil || persisted != saved.State {
		t.Fatalf("restart lost stop state: %+v, %v", persisted, err)
	}
	same, err := store.ApplyStop(ctx, request)
	if err != nil || saved != same {
		t.Fatalf("restart lost receipt: %+v, %v", same, err)
	}
	changed := request
	changed.Reason = "changed input"
	if _, err := store.ApplyStop(ctx, changed); !errors.Is(err, ErrConflict) {
		t.Fatalf("reused ID changed its input: %v", err)
	}

	type outcome struct {
		result StopResult
		err    error
	}
	replies := make(chan outcome, 2)
	for _, id := range []string{"halt-race-a", "halt-race-b"} {
		go func() {
			result, err := store.ApplyStop(ctx, StopCommand{ID: id, Actor: "test-operator",
				Reason: "test concurrent escalation", Fence: saved.State.Fence, Target: HaltImmediate})
			replies <- outcome{result: result, err: err}
		}()
	}
	successes := 0
	for range 2 {
		reply := <-replies
		switch {
		case reply.err == nil:
			successes++
			if reply.result.State.Fence.Epoch != 6 {
				t.Fatalf("stop skipped an epoch: %+v", reply.result)
			}
		case !errors.Is(reply.err, ErrConflict):
			t.Fatal(reply.err)
		}
	}
	if successes != 1 {
		t.Fatalf("wanted exactly one successful CAS, got %d", successes)
	}
}
