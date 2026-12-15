package limiter

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"
)

// NewMemory returns an in-process limiter. It is exact within one process and knows nothing about
// other instances of the service.
func NewMemory(algorithm string, cfg Config, clock Clock) (Limiter, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if clock == nil {
		clock = time.Now
	}
	m := &memory{algo: algorithm, cfg: cfg, now: clock, state: map[string]*memState{}}
	switch algorithm {
	case FixedWindow, SlidingLog, SlidingWindow, TokenBucket, GCRA:
		return m, nil
	}
	return nil, fmt.Errorf("unknown algorithm %q", algorithm)
}

type memState struct {
	windowStart time.Time
	count       int
	prevCount   int
	log         []time.Time
	tokens      float64
	last        time.Time
	tat         time.Time // GCRA theoretical arrival time
}

type memory struct {
	mu    sync.Mutex
	algo  string
	cfg   Config
	now   Clock
	state map[string]*memState
}

func (m *memory) Name() string { return "memory/" + m.algo }

func (m *memory) Allow(_ context.Context, key string) (Decision, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	s, ok := m.state[key]
	if !ok {
		s = &memState{tokens: float64(m.cfg.Limit), last: now}
		m.state[key] = s
	}
	limit, w := m.cfg.Limit, m.cfg.Window
	switch m.algo {
	case FixedWindow:
		start := now.Truncate(w)
		if !start.Equal(s.windowStart) {
			s.windowStart, s.count = start, 0
		}
		reset := start.Add(w).Sub(now)
		if s.count < limit {
			s.count++
			return Decision{true, limit - s.count, 0, reset}, nil
		}
		return Decision{false, 0, reset, reset}, nil

	case SlidingLog:
		cut := now.Add(-w)
		i := 0
		for i < len(s.log) && !s.log[i].After(cut) {
			i++
		}
		s.log = s.log[i:]
		if len(s.log) < limit {
			s.log = append(s.log, now)
			return Decision{true, limit - len(s.log), 0, s.log[0].Add(w).Sub(now)}, nil
		}
		retry := s.log[0].Add(w).Sub(now)
		return Decision{false, 0, retry, retry}, nil

	case SlidingWindow:
		// Weighted count: this window's requests plus the previous window's, scaled by how much of the
		// previous window still overlaps the sliding window. Two counters per key; approximate.
		start := now.Truncate(w)
		if !start.Equal(s.windowStart) {
			if start.Sub(s.windowStart) == w {
				s.prevCount = s.count
			} else {
				s.prevCount = 0
			}
			s.windowStart, s.count = start, 0
		}
		elapsed := float64(now.Sub(start)) / float64(w)
		est := float64(s.prevCount)*(1-elapsed) + float64(s.count)
		if est+1 <= float64(limit) {
			s.count++
			return Decision{true, int(float64(limit) - est - 1), 0, start.Add(w).Sub(now)}, nil
		}
		return Decision{false, 0, start.Add(w).Sub(now), start.Add(w).Sub(now)}, nil

	case TokenBucket:
		rate := float64(limit) / float64(w)
		s.tokens = math.Min(float64(limit), s.tokens+float64(now.Sub(s.last))*rate)
		s.last = now
		if s.tokens >= 1 {
			s.tokens--
			return Decision{true, int(s.tokens), 0, time.Duration((float64(limit) - s.tokens) / rate)}, nil
		}
		retry := time.Duration((1 - s.tokens) / rate)
		return Decision{false, 0, retry, time.Duration(float64(limit) / rate)}, nil

	case GCRA:
		// Generic cell rate algorithm: one timestamp per key. Emission interval T = window / limit;
		// burst tolerance lets up to `limit` requests arrive at once.
		t := w / time.Duration(limit)
		tau := w - t
		tat := s.tat
		if tat.Before(now) {
			tat = now
		}
		if tat.Sub(now) > tau {
			retry := tat.Sub(now) - tau
			return Decision{false, 0, retry, tat.Sub(now)}, nil
		}
		s.tat = tat.Add(t)
		remaining := int((tau - s.tat.Sub(now) + t) / t)
		return Decision{true, remaining, 0, s.tat.Sub(now)}, nil
	}
	return Decision{}, fmt.Errorf("unknown algorithm %q", m.algo)
}
