// Package workerregistry resolves a configured local roster against private
// Unix Worker sockets. Scope and expected process identities come from the
// trusted supervisor, rather than from Worker discovery.
package workerregistry

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"cryovault/api/workerpb"
	"cryovault/internal/safety"
	"cryovault/internal/workerclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	ErrInvalidConfig = errors.New("invalid configured Worker roster")
	ErrIncomplete    = errors.New("configured Worker roster incomplete")
	ErrClosed        = errors.New("Worker roster snapshot is closed")
)

const (
	maxWorkers = 64
	maxProbes  = 8
)

var label = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

type Member struct {
	Role     workerpb.DeviceKind
	Identity safety.WorkerIdentity
	Socket   string
}

type Status string

const (
	Ready            Status = "ready"
	Missing          Status = "missing"
	Unavailable      Status = "unavailable"
	RejectedSocket   Status = "rejected_socket"
	ChangedSocket    Status = "changed_socket"
	DuplicateSocket  Status = "duplicate_socket"
	IdentityMismatch Status = "identity_mismatch"
	FenceMismatch    Status = "fence_mismatch"
)

type Observation struct {
	Member Member
	Status Status
	Detail string
}

type Registry struct {
	members []Member
}

// New copies the complete configured roster. A repeated logical Worker,
// regardless of session or role, and a repeated socket are invalid.
func New(members []Member) (*Registry, error) {
	if len(members) == 0 || len(members) > maxWorkers {
		return nil, fmt.Errorf("%w: expected 1–%d members", ErrInvalidConfig, maxWorkers)
	}
	type logicalWorker struct{ node, worker string }
	workers := make(map[logicalWorker]bool, len(members))
	sockets := make(map[string]bool, len(members))
	for _, member := range members {
		id := member.Identity
		if !label.MatchString(id.Node) || !label.MatchString(id.Worker) || !label.MatchString(id.Session) {
			return nil, fmt.Errorf("%w: Worker node, name and pinned session are required", ErrInvalidConfig)
		}
		if member.Role != workerpb.DeviceKind_DEVICE_KIND_TAPE &&
			member.Role != workerpb.DeviceKind_DEVICE_KIND_CHANGER {
			return nil, fmt.Errorf("%w: unsupported Worker role %s", ErrInvalidConfig, member.Role)
		}
		if !filepath.IsAbs(member.Socket) || filepath.Clean(member.Socket) != member.Socket ||
			filepath.Base(member.Socket) == "." || len(member.Socket) > 107 ||
			strings.ContainsRune(member.Socket, 0) {
			return nil, fmt.Errorf("%w: invalid absolute Unix socket for %s/%s", ErrInvalidConfig, id.Node, id.Worker)
		}
		key := logicalWorker{id.Node, id.Worker}
		if workers[key] || sockets[member.Socket] {
			return nil, fmt.Errorf("%w: duplicate Worker or socket for %s/%s", ErrInvalidConfig, id.Node, id.Worker)
		}
		workers[key], sockets[member.Socket] = true, true
	}
	ordered := slices.Clone(members)
	slices.SortFunc(ordered, func(a, b Member) int {
		if result := strings.Compare(a.Identity.Node, b.Identity.Node); result != 0 {
			return result
		}
		return strings.Compare(a.Identity.Worker, b.Identity.Worker)
	})
	return &Registry{members: ordered}, nil
}

type socketIdentity struct {
	device, inode uint64
}

type socketObservation struct {
	socket, directory socketIdentity
}

func fileIdentity(info os.FileInfo) socketIdentity {
	raw := info.Sys().(*syscall.Stat_t)
	return socketIdentity{device: uint64(raw.Dev), inode: uint64(raw.Ino)}
}

func observeSocket(path string) (socketObservation, Status, error) {
	directory := filepath.Dir(path)
	resolved, err := filepath.EvalSymlinks(directory)
	if err != nil {
		return socketObservation{}, socketFailure(err), err
	}
	if resolved != directory {
		return socketObservation{}, RejectedSocket, errors.New("Worker socket directory has a symlink ancestor")
	}
	parent, err := os.Lstat(directory)
	if err != nil {
		return socketObservation{}, socketFailure(err), err
	}
	uid := uint32(os.Geteuid())
	if !parent.IsDir() || parent.Mode().Perm()&0o077 != 0 || parent.Sys().(*syscall.Stat_t).Uid != uid {
		return socketObservation{}, RejectedSocket, errors.New("Worker socket directory must be owned and private")
	}
	entry, err := os.Lstat(path)
	if err != nil {
		return socketObservation{}, socketFailure(err), err
	}
	if entry.Mode()&os.ModeSocket == 0 || entry.Mode().Perm()&0o077 != 0 ||
		entry.Sys().(*syscall.Stat_t).Uid != uid {
		return socketObservation{}, RejectedSocket, errors.New("Worker socket must be owned, private and a Unix socket")
	}
	return socketObservation{socket: fileIdentity(entry), directory: fileIdentity(parent)}, Ready, nil
}

func socketFailure(err error) Status {
	if errors.Is(err, os.ErrNotExist) {
		return Missing
	}
	return Unavailable
}

type endpoint struct {
	session  *workerclient.SimulationSession
	socket   string
	evidence socketObservation
}

func (e *endpoint) DrainStop(ctx context.Context, fence safety.Fence) (safety.Confirmation, error) {
	before, _, err := observeSocket(e.socket)
	if err != nil || before != e.evidence {
		return safety.Confirmation{}, fmt.Errorf("%w: Worker endpoint no longer matches the snapshot", safety.ErrUnavailable)
	}
	reply, err := e.session.DrainStop(ctx, fence)
	if err != nil {
		return safety.Confirmation{}, err
	}
	after, _, err := observeSocket(e.socket)
	if err != nil || after != e.evidence {
		return safety.Confirmation{}, fmt.Errorf("%w: Worker endpoint changed during drain", safety.ErrUnavailable)
	}
	if reply.Worker != e.session.Identity() || reply.Fence != fence ||
		!reply.QueueDrained || reply.PhysicallyFenced {
		return safety.Confirmation{}, fmt.Errorf("%w: invalid Worker drain acknowledgement", safety.ErrMismatch)
	}
	return reply, nil
}

type resolvedMember struct {
	observed Observation
	evidence socketObservation
	endpoint *endpoint
}

// Snapshot keeps all configured observations, including failed probes. The
// certified roster is available exclusively from a complete, open snapshot.
type Snapshot struct {
	members  []resolvedMember
	err      error
	closed   atomic.Bool
	close    sync.Once
	closeErr error
}

// Resolve checks the pinned role, node, Worker, session and exact current fence
// before stop acceptance. Probes use only the configured Linux private
// sockets and the simulator drain protocol. A partially resolved snapshot
// carries evidence for review, and Roster refuses to return a partial scope.
func (r *Registry) Resolve(ctx context.Context, fence safety.Fence) (*Snapshot, error) {
	if r == nil || len(r.members) == 0 || !label.MatchString(fence.Incarnation) {
		return nil, ErrInvalidConfig
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	members := make([]resolvedMember, len(r.members))
	indices := make(chan int, len(members))
	for index := range members {
		indices <- index
	}
	close(indices)
	var group sync.WaitGroup
	for range min(len(members), maxProbes) {
		group.Add(1)
		go func() {
			defer group.Done()
			for index := range indices {
				members[index] = resolveMember(ctx, r.members[index], fence)
			}
		}()
	}
	group.Wait()

	checkDuplicates(members)
	snapshot := &Snapshot{members: members}
	for _, member := range members {
		if member.observed.Status != Ready {
			id := member.observed.Member.Identity
			snapshot.err = errors.Join(snapshot.err, fmt.Errorf("%w: %s/%s %s: %s",
				ErrIncomplete, id.Node, id.Worker, member.observed.Status, member.observed.Detail))
		}
	}
	if snapshot.err != nil {
		// Partial probes are diagnostics only. A caller can always Close the
		// returned snapshot, including on failure.
		_ = snapshot.Close()
	}
	return snapshot, snapshot.err
}

func resolveMember(ctx context.Context, member Member, fence safety.Fence) resolvedMember {
	result := resolvedMember{observed: Observation{Member: member}}
	fail := func(status Status, detail string) resolvedMember {
		result.observed.Status, result.observed.Detail = status, detail
		return result
	}
	if err := ctx.Err(); err != nil {
		return fail(Unavailable, err.Error())
	}
	before, checked, err := observeSocket(member.Socket)
	if err != nil {
		return fail(checked, err.Error())
	}
	result.evidence = before

	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	session, err := workerclient.OpenSimulation(ctx, member.Socket, member.Role)
	if err != nil {
		if errors.Is(err, safety.ErrMismatch) || status.Code(err) == codes.Unimplemented {
			return fail(IdentityMismatch, err.Error())
		}
		return fail(Unavailable, err.Error())
	}
	resolved := false
	defer func() {
		if !resolved {
			_ = session.Close()
		}
	}()
	if session.Identity() != member.Identity {
		return fail(IdentityMismatch, "health returned a different node, Worker or pinned session")
	}
	health, err := session.Status(ctx)
	if err != nil {
		if errors.Is(err, safety.ErrMismatch) {
			return fail(IdentityMismatch, err.Error())
		}
		return fail(Unavailable, err.Error())
	}
	if health.Fence != fence {
		return fail(FenceMismatch, "health returned a different incarnation or epoch")
	}
	after, _, err := observeSocket(member.Socket)
	if err != nil || after != before {
		return fail(ChangedSocket, "socket or private directory changed during health checks")
	}
	result.endpoint = &endpoint{session: session, socket: member.Socket, evidence: before}
	result.observed.Status = Ready
	resolved = true
	return result
}

func checkDuplicates(members []resolvedMember) {
	inodes := make(map[socketIdentity]int, len(members))
	for index := range members {
		member := &members[index]
		inode := member.evidence.socket
		if inode == (socketIdentity{}) {
			continue
		}
		if earlier, exists := inodes[inode]; exists {
			for _, duplicate := range []*resolvedMember{&members[earlier], member} {
				duplicate.observed.Status = DuplicateSocket
				duplicate.observed.Detail = "same socket inode as another configured member"
			}
		} else {
			inodes[inode] = index
		}
	}
}

func (s *Snapshot) Observations() []Observation {
	out := make([]Observation, 0, len(s.members))
	for _, member := range s.members {
		out = append(out, member.observed)
	}
	return out
}

func (s *Snapshot) Roster() ([]safety.WorkerIdentity, error) {
	if s.err != nil {
		return nil, s.err
	}
	if s.closed.Load() {
		return nil, ErrClosed
	}
	workers := make([]safety.WorkerIdentity, 0, len(s.members))
	for _, member := range s.members {
		workers = append(workers, member.observed.Member.Identity)
	}
	return workers, nil
}

func (s *Snapshot) Endpoints() map[safety.WorkerIdentity]workerclient.DrainEndpoint {
	if s.err != nil || s.closed.Load() {
		return nil
	}
	workers := make(map[safety.WorkerIdentity]workerclient.DrainEndpoint, len(s.members))
	for _, member := range s.members {
		workers[member.observed.Member.Identity] = member.endpoint
	}
	return workers
}

func (s *Snapshot) Close() error {
	s.close.Do(func() {
		s.closed.Store(true)
		for _, member := range s.members {
			if member.endpoint != nil {
				s.closeErr = errors.Join(s.closeErr, member.endpoint.session.Close())
			}
		}
	})
	return s.closeErr
}
