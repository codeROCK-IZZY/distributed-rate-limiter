package limiter

import (
	"context"
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func allowN(t *testing.T, l Limiter, n int) int {
	t.Helper()
	ok := 0
	for range n {
		d, err := l.Allow(context.Background(), "k")
		if err != nil {
			t.Fatal(err)
		}
		if d.Allowed {
			ok++
		}
	}
	return ok
}

func TestEveryAlgorithmEnforcesTheLimitWithinAWindow(t *testing.T) {
	for _, algo := range Algorithms {
		t.Run(algo, func(t *testing.T) {
			c := &clock{t: t0.Add(10 * time.Second)}
			l, err := NewMemory(algo, Config{Limit: 10, Window: time.Minute}, c.now)
			if err != nil {
				t.Fatal(err)
			}
			if got := allowN(t, l, 25); got != 10 {
				t.Fatalf("admitted %d of 25, want 10", got)
			}
		})
	}
}

func TestEveryAlgorithmRecoversAfterAWindow(t *testing.T) {
	for _, algo := range Algorithms {
		t.Run(algo, func(t *testing.T) {
			c := &clock{t: t0.Add(10 * time.Second)}
			l, _ := NewMemory(algo, Config{Limit: 10, Window: time.Minute}, c.now)
			allowN(t, l, 10)
			c.t = c.t.Add(2 * time.Minute)
			if got := allowN(t, l, 10); got != 10 {
				t.Fatalf("after two windows admitted %d, want 10", got)
			}
		})
	}
}

func TestFixedWindowAdmitsDoubleAtTheBoundary(t *testing.T) {
	c := &clock{t: t0.Add(59 * time.Second)}
	l, _ := NewMemory(FixedWindow, Config{Limit: 10, Window: time.Minute}, c.now)
	a := allowN(t, l, 10)
	c.t = t0.Add(61 * time.Second)
	b := allowN(t, l, 10)
	if a+b != 20 {
		t.Fatalf("expected the known 2x boundary burst, got %d", a+b)
	}
}

func TestSlidingLogIsExactAtTheBoundary(t *testing.T) {
	c := &clock{t: t0.Add(59 * time.Second)}
	l, _ := NewMemory(SlidingLog, Config{Limit: 10, Window: time.Minute}, c.now)
	a := allowN(t, l, 10)
	c.t = t0.Add(61 * time.Second)
	if b := allowN(t, l, 10); a+b != 10 {
		t.Fatalf("sliding log admitted %d across the boundary, want 10", a+b)
	}
}

func TestRetryAfterIsUseful(t *testing.T) {
	c := &clock{t: t0}
	l, _ := NewMemory(GCRA, Config{Limit: 6, Window: time.Minute}, c.now)
	allowN(t, l, 6)
	d, _ := l.Allow(context.Background(), "k")
	if d.Allowed || d.RetryAfter <= 0 || d.RetryAfter > 10*time.Second {
		t.Fatalf("want a rejection with retry-after about 10s, got %+v", d)
	}
	c.t = c.t.Add(d.RetryAfter)
	if d2, _ := l.Allow(context.Background(), "k"); !d2.Allowed {
		t.Fatal("retrying after Retry-After should succeed")
	}
}

func TestKeysAreIndependent(t *testing.T) {
	l, _ := NewMemory(TokenBucket, Config{Limit: 1, Window: time.Minute}, nil)
	a, _ := l.Allow(context.Background(), "a")
	b, _ := l.Allow(context.Background(), "b")
	if !a.Allowed || !b.Allowed {
		t.Fatal("each key has its own budget")
	}
}

func TestConfigValidation(t *testing.T) {
	if _, err := NewMemory(GCRA, Config{Limit: 0, Window: time.Second}, nil); err == nil {
		t.Fatal("limit 0 must be rejected")
	}
	if _, err := NewMemory("leaky", Config{Limit: 1, Window: time.Second}, nil); err == nil {
		t.Fatal("unknown algorithm must be rejected")
	}
}
