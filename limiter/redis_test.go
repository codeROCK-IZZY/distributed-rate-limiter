package limiter

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func redisClient(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	c := redis.NewClient(&redis.Options{Addr: addr})
	if err := c.Ping(context.Background()).Err(); err != nil {
		t.Skipf("Redis not available at %s: %v", addr, err)
	}
	return c
}

func TestRedisAlgorithmsEnforceTheLimit(t *testing.T) {
	rdb := redisClient(t)
	for _, algo := range Algorithms {
		t.Run(algo, func(t *testing.T) {
			l, err := NewRedis(rdb, algo, Config{Limit: 10, Window: time.Minute}, RedisOptions{Prefix: "test-" + time.Now().Format("150405.000000")})
			if err != nil {
				t.Fatal(err)
			}
			if got := allowN(t, l, 25); got < 10 || got > 10 {
				t.Fatalf("admitted %d of 25, want 10", got)
			}
		})
	}
}

func TestRedisIsSharedAcrossInstances(t *testing.T) {
	rdb := redisClient(t)
	prefix := "shared-" + time.Now().Format("150405.000000")
	a, _ := NewRedis(rdb, GCRA, Config{Limit: 10, Window: time.Minute}, RedisOptions{Prefix: prefix})
	b, _ := NewRedis(redis.NewClient(&redis.Options{Addr: rdb.Options().Addr}), GCRA, Config{Limit: 10, Window: time.Minute}, RedisOptions{Prefix: prefix})
	if got := allowN(t, a, 6) + allowN(t, b, 6); got != 10 {
		t.Fatalf("two instances admitted %d in total, want 10", got)
	}
}

type broken struct{}

func (broken) Allow(context.Context, string) (Decision, error) { return Decision{}, errors.New("down") }
func (broken) Name() string                                    { return "broken" }

func TestFallbackPolicies(t *testing.T) {
	local, _ := NewMemory(GCRA, Config{Limit: 2, Window: time.Minute}, nil)
	cases := map[FailurePolicy]int{FailOpen: 5, FailClosed: 0, FailLocal: 2}
	for pol, want := range cases {
		f := &Fallback{Primary: broken{}, Policy: pol, Local: local}
		if pol == FailLocal {
			local, _ = NewMemory(GCRA, Config{Limit: 2, Window: time.Minute}, nil)
			f.Local = local
		}
		if got := allowN(t, f, 5); got != want {
			t.Fatalf("policy %d admitted %d, want %d", pol, got, want)
		}
		if f.Failures() != 5 {
			t.Fatal("failures are counted")
		}
	}
}
