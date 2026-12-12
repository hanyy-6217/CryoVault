package safety

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var etcdIdentity = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

// EtcdStops stores the durable Stop Epoch and command receipts. The supplied
// HTTP client owns transport authentication. The caller authorizes actors and
// publishes the FDB admission mirror through a separate contract.
type EtcdStops struct {
	endpoint string
	prefix   string
	client   *http.Client
}

func NewEtcdStops(endpoint, cluster string, client *http.Client) (*EtcdStops, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.EscapedPath() != "" && u.EscapedPath() != "/") {
		return nil, fmt.Errorf("invalid etcd v3 gateway endpoint")
	}
	if !etcdIdentity.MatchString(cluster) || client == nil {
		return nil, fmt.Errorf("invalid etcd safety cluster or client")
	}
	if u.Scheme == "http" && !net.ParseIP(u.Hostname()).IsLoopback() {
		return nil, fmt.Errorf("plaintext etcd gateway is restricted to a loopback test address")
	}
	transport := *client
	transport.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &EtcdStops{endpoint: strings.TrimSuffix(u.String(), "/"),
		prefix: "/cryovault/safety/" + cluster + "/", client: &transport}, nil
}

type gatewayRange struct {
	Key []byte `json:"key"`
}

type gatewayPut struct {
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
}

type gatewayCompare struct {
	Target string `json:"target"`
	Result string `json:"result"`
	Key    []byte `json:"key"`
	Mod    string `json:"modRevision"`
}

type gatewayOperation struct {
	Range *gatewayRange `json:"requestRange,omitempty"`
	Put   *gatewayPut   `json:"requestPut,omitempty"`
}

type gatewayTxn struct {
	Compare []gatewayCompare   `json:"compare,omitempty"`
	Success []gatewayOperation `json:"success"`
}

type gatewayKV struct {
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
	Mod   string `json:"mod_revision"`
	Lease string `json:"lease"`
}

type gatewayRead struct {
	Range *struct {
		KVs []gatewayKV `json:"kvs"`
	} `json:"response_range"`
	Put *struct{} `json:"response_put"`
}

type gatewayResponse struct {
	Succeeded bool          `json:"succeeded"`
	Responses []gatewayRead `json:"responses"`
}

func (s *EtcdStops) txn(ctx context.Context, in gatewayTxn) (gatewayResponse, error) {
	data, err := json.Marshal(in)
	if err != nil {
		return gatewayResponse{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.endpoint+"/v3/kv/txn", bytes.NewReader(data))
	if err != nil {
		return gatewayResponse{}, fmt.Errorf("%w: etcd request: %w", ErrUnavailable, err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := s.client.Do(request)
	if err != nil {
		return gatewayResponse{}, fmt.Errorf("%w: etcd request: %w", ErrUnavailable, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return gatewayResponse{}, fmt.Errorf("%w: etcd transaction returned HTTP %d", ErrUnavailable, response.StatusCode)
	}
	const maxResponse = 1 << 20
	body, err := io.ReadAll(io.LimitReader(response.Body, maxResponse+1))
	if err != nil || len(body) > maxResponse {
		return gatewayResponse{}, fmt.Errorf("%w: exceeded etcd response bounds or body read failed", ErrUnavailable)
	}
	var out gatewayResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return gatewayResponse{}, fmt.Errorf("%w: invalid etcd response: %w", ErrUnavailable, err)
	}
	return out, nil
}

func (s *EtcdStops) view(ctx context.Context, keys ...string) ([]gatewayKV, error) {
	operations := make([]gatewayOperation, len(keys))
	for i, key := range keys {
		operations[i] = gatewayOperation{Range: &gatewayRange{Key: []byte(key)}}
	}
	reply, err := s.txn(ctx, gatewayTxn{Success: operations})
	if err != nil {
		return nil, err
	}
	if !reply.Succeeded || len(reply.Responses) != len(keys) {
		return nil, fmt.Errorf("%w: invalid etcd range transaction", ErrUnavailable)
	}
	kvs := make([]gatewayKV, len(keys))
	for i, result := range reply.Responses {
		if result.Range == nil || result.Put != nil {
			return nil, fmt.Errorf("%w: missing etcd range response", ErrUnavailable)
		}
		if len(result.Range.KVs) == 0 {
			continue
		}
		if len(result.Range.KVs) != 1 {
			return nil, fmt.Errorf("%w: non-unique safety record", ErrUnavailable)
		}
		kv := result.Range.KVs[0]
		rev, err := strconv.ParseUint(kv.Mod, 10, 64)
		if string(kv.Key) != keys[i] || err != nil || rev == 0 ||
			(kv.Lease != "" && kv.Lease != "0") {
			return nil, fmt.Errorf("%w: invalid or leased safety record", ErrUnavailable)
		}
		kvs[i] = kv
	}
	return kvs, nil
}

func stateFromKV(kv gatewayKV) (State, error) {
	var wire struct {
		Fence struct {
			Incarnation string
			Epoch       *uint64
		}
		Mode Mode
	}
	if kv.Mod == "" || json.Unmarshal(kv.Value, &wire) != nil || wire.Fence.Incarnation == "" || wire.Fence.Epoch == nil {
		return State{}, fmt.Errorf("%w: safety state was not initialized or is invalid", ErrUnavailable)
	}
	state := State{Fence: Fence{Incarnation: wire.Fence.Incarnation, Epoch: *wire.Fence.Epoch}, Mode: wire.Mode}
	switch state.Mode {
	case Running, DrainScheduling, HaltImmediate, Halted, Maintenance, RecoveryReadonly:
		return state, nil
	default:
		return State{}, fmt.Errorf("%w: unknown safety mode", ErrUnavailable)
	}
}

func (s *EtcdStops) ReadSafety(ctx context.Context) (State, error) {
	kvs, err := s.view(ctx, s.prefix+"state")
	if err != nil {
		return State{}, err
	}
	return stateFromKV(kvs[0])
}

// ApplyStop CASes the current state and stores a non-leased receipt atomically.
// A transport error leaves the outcome unknown. Retry with the same command ID.
func (s *EtcdStops) ApplyStop(ctx context.Context, cmd StopCommand) (StopResult, error) {
	if !etcdIdentity.MatchString(cmd.ID) {
		return StopResult{}, ErrDenied
	}
	stateKey, receiptKey := s.prefix+"state", s.prefix+"commands/"+cmd.ID
	for attempt := 0; attempt < 3; attempt++ {
		kvs, err := s.view(ctx, stateKey, receiptKey)
		if err != nil {
			return StopResult{}, err
		}
		current, err := stateFromKV(kvs[0])
		if err != nil {
			return StopResult{}, err
		}
		if kvs[1].Mod != "" {
			var prior StopResult
			if err := json.Unmarshal(kvs[1].Value, &prior); err != nil {
				return StopResult{}, fmt.Errorf("%w: invalid stop receipt", ErrUnavailable)
			}
			planned, err := PlanStop(State{Fence: prior.Command.Fence, Mode: Running}, prior.Command, nil)
			if err != nil || planned != prior || prior.Command.ID != cmd.ID {
				return StopResult{}, fmt.Errorf("%w: inconsistent stop receipt", ErrUnavailable)
			}
			if prior.State.Fence.Incarnation != current.Fence.Incarnation ||
				prior.State.Fence.Epoch > current.Fence.Epoch {
				return StopResult{}, ErrConflict
			}
			return PlanStop(current, cmd, &prior)
		}
		result, err := PlanStop(current, cmd, nil)
		if err != nil {
			return StopResult{}, err
		}
		state, _ := json.Marshal(result.State)
		receipt, _ := json.Marshal(result)
		reply, err := s.txn(ctx, gatewayTxn{
			Compare: []gatewayCompare{
				{Target: "MOD", Result: "EQUAL", Key: []byte(stateKey), Mod: kvs[0].Mod},
				{Target: "MOD", Result: "EQUAL", Key: []byte(receiptKey), Mod: "0"},
			},
			Success: []gatewayOperation{
				{Put: &gatewayPut{Key: []byte(stateKey), Value: state}},
				{Put: &gatewayPut{Key: []byte(receiptKey), Value: receipt}},
			},
		})
		if err != nil {
			return StopResult{}, err
		}
		if reply.Succeeded {
			if len(reply.Responses) != 2 || reply.Responses[0].Put == nil || reply.Responses[1].Put == nil ||
				reply.Responses[0].Range != nil || reply.Responses[1].Range != nil {
				return StopResult{}, fmt.Errorf("%w: incomplete etcd stop CAS response", ErrUnavailable)
			}
			return result, nil
		}
	}
	return StopResult{}, ErrConflict
}
