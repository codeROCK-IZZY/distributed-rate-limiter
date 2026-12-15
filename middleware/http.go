// Package middleware applies a limiter to HTTP handlers.
package middleware

import (
	"log/slog"
	"math"
	"net"
	"net/http"
	"strconv"

	"github.com/codeROCK-IZZY/distributed-rate-limiter/limiter"
)

// KeyFunc picks the identity a limit applies to.
type KeyFunc func(*http.Request) string

// ByAPIKey limits per API key, falling back to the client IP.
func ByAPIKey(r *http.Request) string {
	if k := r.Header.Get("X-API-Key"); k != "" {
		return "key:" + k
	}
	return ByIP(r)
}

// ByIP limits per client IP (behind a proxy, put the real client IP in RemoteAddr first).
func ByIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	return "ip:" + host
}

// RateLimit returns middleware that answers 429 with Retry-After once the limit is reached, and sets
// the RateLimit-Limit / RateLimit-Remaining / RateLimit-Reset headers on every response.
func RateLimit(l limiter.Limiter, limit int, key KeyFunc, log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			d, err := l.Allow(r.Context(), key(r))
			if err != nil {
				// Only reached when the limiter has no fallback: keep serving, but say so.
				if log != nil {
					log.Warn("rate limiter unavailable", "err", err)
				}
				next.ServeHTTP(w, r)
				return
			}
			h := w.Header()
			h.Set("RateLimit-Limit", strconv.Itoa(limit))
			h.Set("RateLimit-Remaining", strconv.Itoa(max(0, d.Remaining)))
			h.Set("RateLimit-Reset", strconv.Itoa(int(math.Ceil(d.ResetAfter.Seconds()))))
			if !d.Allowed {
				h.Set("Retry-After", strconv.Itoa(max(1, int(math.Ceil(d.RetryAfter.Seconds())))))
				http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
