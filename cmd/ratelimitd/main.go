// Command ratelimitd is a small demo API protected by the Redis rate limiter.
//
//	REDIS_ADDR=localhost:6379 go run ./cmd/ratelimitd
//	curl -i -H 'X-API-Key: demo' localhost:8080/hello
package main

import (
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/codeROCK-IZZY/distributed-rate-limiter/limiter"
	"github.com/codeROCK-IZZY/distributed-rate-limiter/middleware"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	limit, _ := strconv.Atoi(env("LIMIT", "10"))
	cfg := limiter.Config{Limit: limit, Window: time.Minute}
	instances, _ := strconv.Atoi(env("INSTANCES", "1"))
	rdb := redis.NewClient(&redis.Options{Addr: env("REDIS_ADDR", "localhost:6379"), DialTimeout: 200 * time.Millisecond, ReadTimeout: 100 * time.Millisecond})
	primary, err := limiter.NewRedis(rdb, env("ALGORITHM", limiter.GCRA), cfg, limiter.RedisOptions{})
	if err != nil {
		log.Error("config", "err", err)
		os.Exit(1)
	}
	local, _ := limiter.NewMemory(limiter.GCRA, limiter.Config{Limit: max(1, limit/max(1, instances)), Window: time.Minute}, nil)
	l := &limiter.Fallback{Primary: primary, Policy: limiter.FailLocal, Local: local}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /hello", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("hello\n")) })
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	srv := &http.Server{
		Addr:              env("ADDR", ":8080"),
		Handler:           middleware.RateLimit(l, limit, middleware.ByAPIKey, log)(mux),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Info("listening", "addr", srv.Addr, "limit_per_minute", limit)
	if err := srv.ListenAndServe(); err != nil {
		log.Error("server", "err", err)
		os.Exit(1)
	}
}
