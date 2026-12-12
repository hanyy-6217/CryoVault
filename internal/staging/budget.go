package staging

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"unicode/utf8"
)

var (
	ErrQuota                = errors.New("staging quota exceeded")
	ErrBackpressure         = errors.New("staging high-water backpressure")
	ErrReservationConflict  = errors.New("staging reservation identity conflict")
	ErrReservationBusy      = errors.New("staging reservation is writing")
	ErrReservationClosed    = errors.New("staging reservation is closed")
	ErrNoReservation        = errors.New("staging reservation does not exist")
	ErrReleaseEvidence      = errors.New("staging reservation requires release evidence")
	ErrReservationUncertain = errors.New("staging write requires reconciliation")
	ErrReservationNotStaged = errors.New("staging reservation has no completed receipt")
	ErrBudgetClosed         = errors.New("staging budget is closed")
)

type Class uint8

const (
	Upload Class = iota
	Recall
	Replica
	Recovery
)

// ClassLimit gives an ordinary class a protected byte allocation and an
// absolute ceiling. Capacity above Guaranteed comes from unused, unreserved
// headroom under the high watermark.
type ClassLimit struct {
	Guaranteed int64
	Hard       int64
}

type TenantLimit struct {
	Bytes      int64
	Concurrent int
}

type BudgetConfig struct {
	Capacity        int64
	RecoveryReserve int64
	LowWater        int64
	HighWater       int64
	Classes         map[Class]ClassLimit
	DefaultTenant   TenantLimit
	Tenants         map[string]TenantLimit
}

type Request struct {
	ID     string
	Tenant string
	Class  Class
	Bytes  int64
}

type Usage struct {
	OrdinaryBytes int64
	RecoveryBytes int64
	Throttled     bool
}

type tenantUsage struct {
	bytes  int64
	active int
}

type reservation struct {
	request   Request
	receipt   Blob
	started   bool
	writing   bool
	staged    bool
	closed    bool
	uncertain bool
}

// Budget accounts for writes managed by a single local owner. Its configured
// capacity is the byte budget available to that owner. A caller must account
// for preexisting files and filesystem headroom before creating a Budget.
// Reservations and closed IDs are kept in memory for the lifetime of the
// owner. The production ledger, restart reconciliation and GC authorization
// require durable metadata outside this type.
type Budget struct {
	mu           sync.Mutex
	dir          string
	config       BudgetConfig
	usage        Usage
	classBytes   [Recovery]int64
	tenants      map[string]tenantUsage
	reservations map[string]*reservation
	ledger       *budgetLedger
	ledgerErr    error
	closed       bool
}

func NewBudget(dir string, cfg BudgetConfig) (*Budget, error) {
	if dir == "" || cfg.Capacity <= 0 || cfg.RecoveryReserve < 0 || cfg.RecoveryReserve >= cfg.Capacity ||
		cfg.LowWater < 0 || cfg.HighWater <= cfg.LowWater || cfg.HighWater > cfg.Capacity-cfg.RecoveryReserve ||
		len(cfg.Classes) != int(Recovery) || !validTenantLimit(cfg.DefaultTenant) {
		return nil, errors.New("invalid staging budget configuration")
	}

	classes := make(map[Class]ClassLimit, int(Recovery))
	free := cfg.HighWater
	for class := Upload; class < Recovery; class++ {
		limit, ok := cfg.Classes[class]
		if !ok || limit.Guaranteed < 0 || limit.Hard < limit.Guaranteed ||
			limit.Hard > cfg.HighWater || limit.Guaranteed > free {
			return nil, fmt.Errorf("invalid staging limit for class %d", class)
		}
		free -= limit.Guaranteed
		classes[class] = limit
	}
	tenants := make(map[string]TenantLimit, len(cfg.Tenants))
	for tenant, limit := range cfg.Tenants {
		if tenant == "" || !validTenantLimit(limit) {
			return nil, errors.New("invalid staging tenant limit")
		}
		tenants[tenant] = limit
	}
	cfg.Classes = classes
	cfg.Tenants = tenants
	return &Budget{dir: dir, config: cfg, tenants: make(map[string]tenantUsage),
		reservations: make(map[string]*reservation)}, nil
}

func validTenantLimit(limit TenantLimit) bool {
	return limit.Bytes > 0 && limit.Concurrent > 0
}

// Reserve charges bytes and one active slot before input is read. Retrying a
// live ID with the same inputs returns the existing reservation.
func (b *Budget) Reserve(req Request) error {
	if req.ID == "" || req.Tenant == "" || req.Class > Recovery || req.Bytes < 0 {
		return errors.New("invalid staging reservation request")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.checkOwner(); err != nil {
		return err
	}
	if b.ledger != nil && (!utf8.ValidString(req.ID) || !utf8.ValidString(req.Tenant)) {
		return errors.New("durable staging reservation identity must be valid UTF-8")
	}
	if prior, exists := b.reservations[req.ID]; exists {
		switch {
		case prior.request != req:
			return ErrReservationConflict
		case prior.closed:
			return ErrReservationClosed
		default:
			return nil
		}
	}

	used := b.tenants[req.Tenant]
	limit := b.config.DefaultTenant
	if custom, exists := b.config.Tenants[req.Tenant]; exists {
		limit = custom
	}
	if req.Bytes > limit.Bytes-used.bytes || used.active >= limit.Concurrent {
		return ErrQuota
	}
	if req.Class == Recovery {
		if b.config.RecoveryReserve == 0 || req.Bytes > b.config.RecoveryReserve-b.usage.RecoveryBytes {
			return ErrQuota
		}
		b.usage.RecoveryBytes += req.Bytes
	} else {
		if err := b.reserveOrdinary(req); err != nil {
			return err
		}
	}
	used.bytes += req.Bytes
	used.active++
	b.tenants[req.Tenant] = used
	b.reservations[req.ID] = &reservation{request: req}
	return b.persist()
}

func (b *Budget) reserveOrdinary(req Request) error {
	class := req.Class
	limit := b.config.Classes[class]
	if limit.Hard == 0 || req.Bytes > limit.Hard-b.classBytes[class] {
		return ErrQuota
	}
	headroom := b.config.HighWater - b.usage.OrdinaryBytes
	if b.usage.Throttled || req.Bytes > headroom {
		return ErrBackpressure
	}
	for other := Upload; other < Recovery; other++ {
		if other != class {
			unused := b.config.Classes[other].Guaranteed - b.classBytes[other]
			if unused > 0 {
				headroom -= unused
			}
		}
	}
	if req.Bytes > headroom {
		return ErrQuota
	}

	b.usage.OrdinaryBytes += req.Bytes
	b.classBytes[class] += req.Bytes
	b.usage.Throttled = b.usage.OrdinaryBytes == b.config.HighWater
	return nil
}

// StageVerified writes the first bound receipt under the reserved budget. A
// failure retains the charge and binds all retries to the same receipt so an
// ambiguous failure after file publication never admits an extra blob. A
// completed retry checks the existing blob without consuming the input.
// With nil input, an unwritten reservation returns ErrReservationNotStaged.
func (b *Budget) StageVerified(id string, source io.Reader, expected Blob) (Blob, error) {
	if !validReceipt(expected) {
		return Blob{}, ErrBlobMismatch
	}
	b.mu.Lock()
	if err := b.checkOwner(); err != nil {
		b.mu.Unlock()
		return Blob{}, err
	}
	entry, err := b.lookup(id)
	if err != nil {
		b.mu.Unlock()
		return Blob{}, err
	}
	if entry.started && entry.receipt != expected {
		b.mu.Unlock()
		return Blob{}, ErrReservationConflict
	}
	if expected.Size > entry.request.Bytes {
		b.mu.Unlock()
		return Blob{}, ErrQuota
	}
	if entry.writing {
		b.mu.Unlock()
		return Blob{}, ErrReservationBusy
	}
	if entry.uncertain {
		b.mu.Unlock()
		return Blob{}, ErrReservationUncertain
	}
	replay := entry.staged
	if source == nil && !replay {
		b.mu.Unlock()
		return Blob{}, ErrReservationNotStaged
	}
	entry.receipt = expected
	entry.started, entry.writing = true, true
	if !replay {
		if err := b.persist(); err != nil {
			entry.writing = false
			b.mu.Unlock()
			return Blob{}, err
		}
	}
	b.mu.Unlock()

	contentReturned := false
	defer func() {
		if contentReturned {
			return
		}
		// A panic or Goexit in a source can unwind the write without killing
		// the owner. The durable intent already records the unknown write
		// and its full charge, so this transition needs no second snapshot.
		b.mu.Lock()
		entry.writing = false
		if !entry.staged {
			entry.uncertain = true
		}
		b.mu.Unlock()
	}()

	var blob Blob
	if replay {
		if b.ledger == nil {
			err = verifyExisting(b.dir, expected)
		} else {
			err = verifyExistingInDirectory(b.dir, b.ledger.dir, expected)
		}
		if err != nil {
			err = fmt.Errorf("%w: verify staged receipt: %w", ErrBlobMismatch, err)
		} else {
			blob = expected
		}
	} else if b.ledger == nil {
		blob, err = StoreVerified(b.dir, source, expected)
	} else {
		blob, err = storeAt(b.dir, b.ledger.dir, source, &expected, (*os.File).Sync, (*os.File).Sync)
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	contentReturned = true
	entry.writing = false
	if ownerErr := b.checkOwner(); ownerErr != nil {
		return Blob{}, errors.Join(err, ownerErr)
	}
	if err == nil && !replay {
		// Keep the actual bytes charged until the ownership layer confirms
		// release. Physical deduplication can make this conservative.
		entry.staged = true
		b.uncharge(entry, entry.request.Bytes-blob.Size, true)
	}
	if !replay {
		// A failed durable write can have published bytes or left a candidate.
		// Reconciliation must establish that another write is safe.
		entry.uncertain = err != nil && b.ledger != nil
		if persistErr := b.persist(); persistErr != nil {
			return Blob{}, errors.Join(err, persistErr)
		}
	}
	return blob, err
}

func (b *Budget) lookup(id string) (*reservation, error) {
	entry := b.reservations[id]
	if entry == nil {
		return nil, ErrNoReservation
	}
	if entry.closed {
		return nil, ErrReservationClosed
	}
	return entry, nil
}

// Cancel releases an unused reservation. Replaying cancellation is safe.
func (b *Budget) Cancel(id string) error {
	return b.close(id, false)
}

// ConfirmReleased updates the ledger after the caller has independently
// verified that the reserved bytes no longer need a local capacity charge.
// It does not inspect files, evict data or authorize deletion.
func (b *Budget) ConfirmReleased(id string) error {
	return b.close(id, true)
}

func (b *Budget) close(id string, confirmed bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.checkOwner(); err != nil {
		return err
	}
	entry, err := b.lookup(id)
	switch {
	case errors.Is(err, ErrReservationClosed):
		return nil
	case err != nil:
		return err
	case entry.writing:
		return ErrReservationBusy
	case entry.started && !confirmed:
		return ErrReleaseEvidence
	}
	bytes := entry.request.Bytes
	if entry.staged {
		bytes = entry.receipt.Size
	}
	b.uncharge(entry, bytes, !entry.staged)
	entry.closed = true
	entry.uncertain = false
	return b.persist()
}

func (b *Budget) uncharge(entry *reservation, bytes int64, active bool) {
	req := entry.request
	if req.Class == Recovery {
		b.usage.RecoveryBytes -= bytes
	} else {
		b.classBytes[req.Class] -= bytes
		b.usage.OrdinaryBytes -= bytes
		if b.usage.OrdinaryBytes <= b.config.LowWater {
			b.usage.Throttled = false
		}
	}
	tenant := b.tenants[req.Tenant]
	tenant.bytes -= bytes
	if active {
		tenant.active--
	}
	if tenant == (tenantUsage{}) {
		delete(b.tenants, req.Tenant)
	} else {
		b.tenants[req.Tenant] = tenant
	}
}

func (b *Budget) Usage() Usage {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.usage
}
