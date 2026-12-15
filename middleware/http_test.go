package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/codeROCK-IZZY/distributed-rate-limiter/limiter"
)

func TestRateLimitHeadersAnd429(t *testing.T) {
	l, _ := limiter.NewMemory(limiter.GCRA, limiter.Config{Limit: 2, Window: time.Minute}, nil)
	h := RateLimit(l, 2, ByAPIKey, nil)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	codes := []int{}
	var last *httptest.ResponseRecorder
	for range 3 {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("X-API-Key", "alice")
		last = httptest.NewRecorder()
		h.ServeHTTP(last, r)
		codes = append(codes, last.Code)
	}
	if codes[0] != 200 || codes[1] != 200 || codes[2] != 429 {
		t.Fatalf("codes %v", codes)
	}
	if last.Header().Get("Retry-After") == "" || last.Header().Get("RateLimit-Limit") != "2" {
		t.Fatalf("missing headers: %v", last.Header())
	}
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("X-API-Key", "bob")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatal("another key has its own limit")
	}
}
