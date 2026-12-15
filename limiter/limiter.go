// Package limiter implements rate-limiting algorithms in memory and on Redis.
//
// Five algorithms are provided, each with the same contract: at most Limit requests per Window per
// key. They differ in how exactly they keep that promise, how bursty traffic may be, and what they
// cost; see the evaluation report.
package limiter

import (
	"context"
	"errors"
	"time"
)

// Decision is the outcome of one Allow call.
type Decision struct {
	Allowed    bool
	Remaining  int           // requests left in the current window (best effort for some algorithms)
	RetryAfter time.Duration // when a rejected caller may try again
	ResetAfter time.Duration // until the limit is fully available again
}

// Config is a limit: Limit requests per Window.
type Config struct {
	Limit  int
	Window time.Duration
}

// Validate reports whether the configuration is usable.
func (c Config) Validate() error {
	if c.Limit < 1 {
		return errors.New("limit must be at least 1")
	}
	if c.Window < time.Millisecond {
		return errors.New("window must be at least 1ms")
	}
	return nil
}

// Limiter decides whether a request for a key is allowed.
type Limiter interface {
	Allow(ctx context.Context, key string) (Decision, error)
	Name() string
}

// Clock returns the current time. Tests and simulations use a fake one.
type Clock func() time.Time

// Algorithm names.
const (
	FixedWindow   = "fixed-window"
	SlidingLog    = "sliding-log"
	SlidingWindow = "sliding-window-counter"
	TokenBucket   = "token-bucket"
	GCRA          = "gcra"
)

// Algorithms lists every algorithm name.
var Algorithms = []string{FixedWindow, SlidingLog, SlidingWindow, TokenBucket, GCRA}
