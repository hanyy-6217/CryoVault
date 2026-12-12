// Package faulttest provides test-only gates for forcing operation order and
// injecting failures at named milestones. It does not instrument processes,
// devices, or production code.
package faulttest

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// Point identifies a single occurrence in a test scenario. Retries use the
// same operation identifier and a different attempt number.
type Point struct {
	Operation string
	Attempt   uint
	Step      string
}

func (p Point) String() string {
	return fmt.Sprintf("%s[%d]/%s", p.Operation, p.Attempt, p.Step)
}

var (
	ErrInvalidPoint    = errors.New("fault point needs an operation, attempt and step")
	ErrAlreadyArmed    = errors.New("fault point already armed")
	ErrAlreadyReached  = errors.New("armed fault point reached more than once")
	ErrNotReached      = errors.New("fault point not yet reached")
	ErrAlreadyReleased = errors.New("fault point already released")
)

// Harness records hit order and intercepts explicitly armed points. Its zero
// value is ready to use. Arm points before starting the workers being tested.
type Harness struct {
	mu    sync.Mutex
	gates map[Point]*Gate
	hits  []Point
}

// Gate is a single-use barrier. A test waits until the operation reaches it,
// then releases the operation with nil or an injected error.
type Gate struct {
	mu       sync.Mutex
	point    Point
	reached  chan struct{}
	released chan struct{}
	result   error
}

func (h *Harness) Arm(point Point) (*Gate, error) {
	if point.Operation == "" || point.Attempt == 0 || point.Step == "" {
		return nil, fmt.Errorf("%s: %w", point, ErrInvalidPoint)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, exists := h.gates[point]; exists {
		return nil, fmt.Errorf("%s: %w", point, ErrAlreadyArmed)
	}
	if h.gates == nil {
		h.gates = make(map[Point]*Gate)
	}
	gate := &Gate{point: point, reached: make(chan struct{}), released: make(chan struct{})}
	h.gates[point] = gate
	return gate, nil
}

// Reach records the point and, when armed, waits for the gate or context.
// Unarmed points record the trace without waiting.
func (h *Harness) Reach(ctx context.Context, point Point) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	h.mu.Lock()
	gate := h.gates[point]
	if gate != nil {
		select {
		case <-gate.reached:
			h.mu.Unlock()
			return fmt.Errorf("%s: %w", point, ErrAlreadyReached)
		default:
			close(gate.reached)
		}
	}
	h.hits = append(h.hits, point)
	h.mu.Unlock()

	if gate == nil {
		return nil
	}
	select {
	case <-gate.released:
		return gate.result
	case <-ctx.Done():
		return fmt.Errorf("%s: %w", point, ctx.Err())
	}
}

// Trace returns a snapshot of all reached points in observation order.
func (h *Harness) Trace() []Point {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]Point(nil), h.hits...)
}

// Wait observes that the worker reached the fault window.
func (g *Gate) Wait(ctx context.Context) error {
	select {
	case <-g.reached:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%s: %w", g.point, ctx.Err())
	}
}

// Release lets the worker proceed or returns the injected failure to it.
// A non-nil result is preserved for errors.Is and errors.As.
func (g *Gate) Release(result error) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	select {
	case <-g.reached:
	default:
		return fmt.Errorf("%s: %w", g.point, ErrNotReached)
	}
	select {
	case <-g.released:
		return fmt.Errorf("%s: %w", g.point, ErrAlreadyReleased)
	default:
		g.result = result
		close(g.released)
		return nil
	}
}
