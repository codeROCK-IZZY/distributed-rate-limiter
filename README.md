# Distributed Rate Limiter (Go + Redis)

Five rate-limiting algorithms (fixed window, sliding log, sliding-window counter, token bucket and GCRA),
in memory and on Redis as **atomic Lua scripts**, with `net/http` middleware and a fallback policy for
when Redis is down. The evaluation measures what each algorithm actually promises, and the classic
production failures: per-instance limits, window-boundary bursts, clock skew and store outages.

[![CI](https://github.com/codeROCK-IZZY/distributed-rate-limiter/actions/workflows/ci.yml/badge.svg)](https://github.com/codeROCK-IZZY/distributed-rate-limiter/actions/workflows/ci.yml)

**Stack:** Go 1.24+ · Redis 7/8 · Lua scripting · go-redis v9 · `net/http` · `log/slog` · `go test -race` ·
golangci-lint · GitHub Actions

## The problem

"100 requests a minute" sounds like one rule, but implementations differ in ways that matter:

- **Per-instance limiters.** With eight servers each counting in memory, the real limit is eight times
  the configured one.
- **Fixed windows** let a client send the whole quota just before the minute and again just after:
  double the limit in two seconds.
- **Read-then-write in Redis** (GET, compare, INCR from the app) races under concurrency; each step must
  be one atomic script.
- **Client clocks.** If each server stamps requests with its own clock, a few seconds of skew between
  servers corrupts every time-based algorithm.
- **Redis down.** The limiter must either fail open, fail closed or fall back, and that should be a
  deliberate choice.

## How it works

- `limiter.NewMemory(algorithm, cfg, clock)`: in-process, exact within one process, for tests and
  single-instance services.
- `limiter.NewRedis(client, algorithm, cfg, opts)`: every algorithm is one Lua script (one round trip,
  atomic on the server). **The time comes from Redis (`TIME`)**, so app servers with skewed clocks still
  share one timeline. Keys use a hash tag (`{key}`) so a key's state stays on one slot in Redis Cluster.
- `limiter.Fallback{Primary, Policy, Local}`: `FailOpen`, `FailClosed`, or `FailLocal` (an in-process
  limiter at limit / instances).
- `middleware.RateLimit(...)` answers `429` with `Retry-After`, and sets `RateLimit-Limit`,
  `RateLimit-Remaining` and `RateLimit-Reset` on every response.

## Results

From `go run ./cmd/evaluate` against Redis 7 ([full report](eval/reports/evaluation.md)).

**What each algorithm promises** (one process, simulated clock, limit 100 per minute; the number is the
most requests admitted in any 60-second span divided by the limit):

| algorithm | boundary burst | steady 2x traffic | random bursts | state per key |
|---|---|---|---|---|
| fixed window | **2.00** | 1.00 | 1.62 | 1 counter |
| sliding log | **1.00** | 1.00 | **1.00** | one entry per request |
| sliding-window counter | 1.00 | 1.00 | 1.40 | 2 counters |
| token bucket | 1.01 | 1.99 | 1.88 | tokens + timestamp |
| GCRA | 1.01 | 1.99 | 1.88 | 1 timestamp |

Token bucket and GCRA limit the *rate* and allow a full burst on top, so a busy client can get up to
about twice the limit in one window; that is their design, not a bug. Only the sliding log is exact, and
it pays for that in memory (about 100 KB per key at a limit of 1,000, against 64 bytes for GCRA).

**Eight instances, one key, ten times the limit** (limit 100 per 10 s, peak in any 10-second span):

| where the state lives | peak admitted |
|---|---|
| in memory on each instance | **1,001** (the limit times eight, and more) |
| Redis, sliding log | **101** |
| Redis, GCRA / token bucket | 199 / 200 (burst plus rate, as designed) |
| Redis, sliding-window counter | 134 to 187 across runs (its estimate assumes evenly spread traffic) |

**Clock skew** (four instances off by -3 s, -1 s, +1 s, +3 s; sliding log, limit 100 per 10 s): with
Redis time the peak stays at **101**; with each instance's own clock it reaches **175**.

**Redis unreachable** (8 instances, 1,000 requests in 5 s): fail open admits all 1,000, fail closed admits
none, and the local fallback admits 136, close to the intended 100.

**Cost** on a laptop (Redis in Docker on Windows, so absolute numbers are pessimistic): 4,400 to 6,100
decisions a second from 64 callers, p99 23 to 37 ms; GCRA is the cheapest and the sliding log the most
expensive.

The single-request timing has 1 to 2 requests of jitter at window edges, because peaks are measured
with the client's clock after each reply; the gate allows for that.

## Choosing

| need | use |
|---|---|
| hard cap, small limits, audit-friendly | sliding log |
| cheap and smooth, bursts acceptable | GCRA (one key, one timestamp) |
| simple quota per calendar period (per day, per month) | fixed window |
| approximate sliding cap with tiny state | sliding-window counter |

## Run it

```bash
docker run -d -p 6379:6379 redis:8-alpine
go test -race ./...                              # Redis tests skip if Redis is not running
go run ./cmd/evaluate -redis localhost:6379      # writes eval/reports/evaluation.md
REDIS_ADDR=localhost:6379 LIMIT=5 go run ./cmd/ratelimitd
curl -i -H 'X-API-Key: demo' localhost:8080/hello
```

## Known limitations

- **No sharded keys.** A single very hot key is one Redis key on one node.
- **Retry-After from the sliding-window counter is approximate**, like its count.
- **The fallback divides the limit by a configured instance count**; with autoscaling, that number drifts.
- **Benchmarks** come from one laptop with Redis in Docker; network latency dominates them.

## License

MIT
