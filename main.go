package main

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrCircuitOpen is returned when the breaker is OPEN and we fail fast
// instead of calling the downstream dependency.
var ErrCircuitOpen = errors.New("circuit breaker is open")

// State defines the behavior contract every concrete state must satisfy.
// Go has no "implements" keyword -- any type with this method set
// automatically satisfies the interface (structural typing).
type State interface {
	Name() string
	Execute(cb *CircuitBreaker, action func() error) error
}

// ---------------- Closed State ----------------

type ClosedState struct{}

func (s *ClosedState) Name() string { return "CLOSED" }

func (s *ClosedState) Execute(cb *CircuitBreaker, action func() error) error {
	// Run the real call OUTSIDE the lock. action() might be a slow network
	// call -- holding a mutex during I/O would block every other goroutine
	// using this breaker for no reason.
	err := action()

	cb.mu.Lock()
	defer cb.mu.Unlock()

	if err != nil {
		cb.failureCount++
		fmt.Printf("[CLOSED] call failed (%d/%d failures)\n", cb.failureCount, cb.failureThreshold)
		if cb.failureCount >= cb.failureThreshold {
			cb.transitionTo(&OpenState{})
		}
		return err
	}

	cb.failureCount = 0 // a success resets the failure streak
	return nil
}

// ---------------- Open State ----------------

type OpenState struct{}

func (s *OpenState) Name() string { return "OPEN" }

func (s *OpenState) Execute(cb *CircuitBreaker, action func() error) error {
	cb.mu.Lock()
	if time.Since(cb.lastStateChange) < cb.openTimeout {
		cb.mu.Unlock()
		// Fail fast -- we don't even call action(). This is the entire
		// point of a circuit breaker: give the downstream service
		// breathing room instead of hammering it with doomed requests.
		return ErrCircuitOpen
	}

	// Timeout elapsed -- promote to HALF_OPEN and let THIS call be the probe.
	cb.transitionTo(&HalfOpenState{})
	newState := cb.state
	cb.mu.Unlock()

	return newState.Execute(cb, action)
}

// ---------------- HalfOpen State ----------------

type HalfOpenState struct{}

func (s *HalfOpenState) Name() string { return "HALF_OPEN" }

func (s *HalfOpenState) Execute(cb *CircuitBreaker, action func() error) error {
	err := action() // the trial / probe request

	cb.mu.Lock()
	defer cb.mu.Unlock()

	if err != nil {
		// One failed probe is enough evidence the downstream is still sick.
		cb.transitionTo(&OpenState{})
		return err
	}

	cb.successCount++
	fmt.Printf("[HALF_OPEN] probe succeeded (%d/%d)\n", cb.successCount, cb.successThreshold)
	if cb.successCount >= cb.successThreshold {
		cb.transitionTo(&ClosedState{})
	}
	return nil
}

// ---------------- Context: CircuitBreaker ----------------

type CircuitBreaker struct {
	mu               sync.Mutex
	state            State
	failureCount     int
	successCount     int
	failureThreshold int
	successThreshold int
	openTimeout      time.Duration
	lastStateChange  time.Time
}

func NewCircuitBreaker(failureThreshold, successThreshold int, openTimeout time.Duration) *CircuitBreaker {
	return &CircuitBreaker{
		state:            &ClosedState{},
		failureThreshold: failureThreshold,
		successThreshold: successThreshold,
		openTimeout:      openTimeout,
		lastStateChange:  time.Now(),
	}
}

// Execute is the ONLY exported entry point callers use. It reads the
// current state under lock, then hands off the real work to that state.
// Locking here is why every exported method is safe to call from many
// goroutines at once.
func (cb *CircuitBreaker) Execute(action func() error) error {
	cb.mu.Lock()
	state := cb.state
	cb.mu.Unlock()

	return state.Execute(cb, action)
}

func (cb *CircuitBreaker) StateName() string {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state.Name()
}

// transitionTo is an internal helper. It must ONLY be called while the
// caller already holds cb.mu -- sync.Mutex in Go is non-reentrant, so
// locking again here would deadlock the goroutine against itself.
func (cb *CircuitBreaker) transitionTo(newState State) {
	fmt.Printf(">>> transition: %s -> %s\n", cb.state.Name(), newState.Name())
	cb.state = newState
	cb.lastStateChange = time.Now()
	cb.failureCount = 0
	cb.successCount = 0
}

// ---------------- demo ----------------

func main() {
	cb := NewCircuitBreaker(3, 2, 2*time.Second)

	// Two plain named closures instead of a closure-factory. Neither one
	// captures any mutable state, so there's no reason to wrap them in an
	// outer func(bool) func() error -- that indirection only earns its
	// keep when the returned function needs to carry state that changes
	// over time (a counter, an accumulator, etc). Here it's just a fixed
	// behavior decided once, so the plain closure is clearer.
	alwaysSucceed := func() error { return nil }
	alwaysFail := func() error { return errors.New("downstream timeout") }

	fmt.Println("--- tripping the breaker with 3 failures ---")
	for i := 0; i < 3; i++ {
		err := cb.Execute(alwaysFail)
		fmt.Println("call result:", err, "| state:", cb.StateName())
	}

	fmt.Println("--- call while OPEN: should fail fast, no action() call ---")
	err := cb.Execute(alwaysSucceed)
	fmt.Println("call result:", err, "| state:", cb.StateName())

	fmt.Println("--- sleeping past openTimeout ---")
	time.Sleep(2100 * time.Millisecond)

	fmt.Println("--- first call after timeout becomes the HALF_OPEN probe ---")
	cb.Execute(alwaysSucceed)
	fmt.Println("state after 1st probe:", cb.StateName())

	fmt.Println("--- second successful probe closes the circuit ---")
	cb.Execute(alwaysSucceed)
	fmt.Println("state after 2nd probe:", cb.StateName())
}
