package limiter

import (
	"context"
	"sync/atomic"
)

// FailurePolicy says what to do when the shared store is unreachable.
type FailurePolicy int

const (
	// FailOpen allows every request: the service stays up, the limit is not enforced.
	FailOpen FailurePolicy = iota
	// FailClosed rejects every request: the limit holds, the service is effectively down.
	FailClosed
	// FailLocal switches to an in-process limiter with the limit divided by the number of instances:
	// roughly the right total, no dependency on the store.
	FailLocal
)

// Fallback wraps a shared limiter and applies a policy when it returns an error.
type Fallback struct {
	Primary  Limiter
	Policy   FailurePolicy
	Local    Limiter // used by FailLocal; build it with Config{Limit: limit / instances}
	failures atomic.Int64
}

// Name implements Limiter.
func (f *Fallback) Name() string { return "fallback(" + f.Primary.Name() + ")" }

// Failures reports how many calls the primary failed.
func (f *Fallback) Failures() int64 { return f.failures.Load() }

// Allow implements Limiter.
func (f *Fallback) Allow(ctx context.Context, key string) (Decision, error) {
	d, err := f.Primary.Allow(ctx, key)
	if err == nil {
		return d, nil
	}
	f.failures.Add(1)
	switch f.Policy {
	case FailClosed:
		return Decision{Allowed: false}, nil
	case FailLocal:
		if f.Local != nil {
			return f.Local.Allow(ctx, key)
		}
	}
	return Decision{Allowed: true}, nil
}
