package limiter

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Every script is one atomic step on the Redis server. The current time comes from Redis (TIME), not
// from the caller, so application servers with skewed clocks still share one timeline. ClientClock
// switches that off for the evaluation's clock-skew ablation.
const luaNow = `
local function now_us(arg)
  local n = tonumber(arg)
  if n and n >= 0 then return n end
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000000 + tonumber(t[2])
end
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2]) * 1000
local now = now_us(ARGV[3])
`

var scripts = map[string]*redis.Script{
	FixedWindow: redis.NewScript(luaNow + `
local idx = math.floor(now / window)
local key = KEYS[1] .. ':' .. idx
local count = redis.call('INCR', key)
if count == 1 then redis.call('PEXPIRE', key, math.ceil(window / 1000)) end
local reset = (idx + 1) * window - now
if count <= limit then return {1, limit - count, 0, reset} end
return {0, 0, reset, reset}
`),
	SlidingLog: redis.NewScript(luaNow + `
local key = KEYS[1]
redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
local n = redis.call('ZCARD', key)
if n < limit then
  local seq = redis.call('INCR', key .. ':seq')
  redis.call('PEXPIRE', key .. ':seq', math.ceil(window / 1000))
  redis.call('ZADD', key, now, now .. ':' .. seq)
  redis.call('PEXPIRE', key, math.ceil(window / 1000))
  local oldest = tonumber(redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')[2])
  return {1, limit - n - 1, 0, oldest + window - now}
end
local oldest = tonumber(redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')[2])
return {0, 0, oldest + window - now, oldest + window - now}
`),
	SlidingWindow: redis.NewScript(luaNow + `
local idx = math.floor(now / window)
local cur = KEYS[1] .. ':' .. idx
local prev = KEYS[1] .. ':' .. (idx - 1)
local c = tonumber(redis.call('GET', cur) or '0')
local p = tonumber(redis.call('GET', prev) or '0')
local elapsed = (now - idx * window) / window
local est = p * (1 - elapsed) + c
local reset = (idx + 1) * window - now
if est + 1 <= limit then
  redis.call('INCR', cur)
  redis.call('PEXPIRE', cur, math.ceil(2 * window / 1000))
  return {1, math.floor(limit - est - 1), 0, reset}
end
return {0, 0, reset, reset}
`),
	TokenBucket: redis.NewScript(luaNow + `
local key = KEYS[1]
local rate = limit / window
local state = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(state[1]) or limit
local ts = tonumber(state[2]) or now
if now > ts then tokens = math.min(limit, tokens + (now - ts) * rate) end
local allowed = 0
if tokens >= 1 then tokens = tokens - 1; allowed = 1 end
redis.call('HSET', key, 'tokens', tokens, 'ts', math.max(now, ts))
redis.call('PEXPIRE', key, math.ceil(window / 1000) + 1000)
local retry = 0
if allowed == 0 then retry = (1 - tokens) / rate end
return {allowed, math.floor(tokens), math.ceil(retry), math.ceil((limit - tokens) / rate)}
`),
	GCRA: redis.NewScript(luaNow + `
local key = KEYS[1]
local t = window / limit
local tau = window - t
local tat = tonumber(redis.call('GET', key) or '0')
if tat < now then tat = now end
if tat - now > tau then
  return {0, 0, math.ceil(tat - now - tau), math.ceil(tat - now)}
end
tat = tat + t
redis.call('SET', key, tat, 'PX', math.ceil(window / 1000) + 1000)
return {1, math.floor((tau - (tat - now) + t) / t), 0, math.ceil(tat - now)}
`),
}

// RedisOptions tune the Redis limiter.
type RedisOptions struct {
	Prefix string
	// ClientClock makes the script use the caller's clock instead of Redis TIME. Only for measuring
	// what clock skew between application servers does; never use it in production.
	ClientClock Clock
}

type redisLimiter struct {
	rdb  redis.Scripter
	algo string
	cfg  Config
	opts RedisOptions
}

// NewRedis returns a limiter whose state lives in Redis, shared by every instance of the service.
func NewRedis(rdb redis.Scripter, algorithm string, cfg Config, opts RedisOptions) (Limiter, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if _, ok := scripts[algorithm]; !ok {
		return nil, fmt.Errorf("unknown algorithm %q", algorithm)
	}
	if opts.Prefix == "" {
		opts.Prefix = "rl"
	}
	return &redisLimiter{rdb: rdb, algo: algorithm, cfg: cfg, opts: opts}, nil
}

func (r *redisLimiter) Name() string { return "redis/" + r.algo }

func (r *redisLimiter) Allow(ctx context.Context, key string) (Decision, error) {
	now := int64(-1)
	if r.opts.ClientClock != nil {
		now = r.opts.ClientClock().UnixMicro()
	}
	full := fmt.Sprintf("%s:%s:{%s}", r.opts.Prefix, r.algo, key) // hash tag keeps a key's slots together on a cluster
	res, err := scripts[r.algo].Run(ctx, r.rdb, []string{full}, r.cfg.Limit, r.cfg.Window.Milliseconds(), now).Int64Slice()
	if err != nil {
		return Decision{}, fmt.Errorf("rate limiter: %w", err)
	}
	us := func(v int64) time.Duration { return time.Duration(v) * time.Microsecond }
	return Decision{Allowed: res[0] == 1, Remaining: int(res[1]), RetryAfter: us(res[2]), ResetAfter: us(res[3])}, nil
}
