package retry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/goleak"

	"github.com/VladimirovArtem/template/internal/config"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func testPolicy(t *testing.T) *Policy {
	t.Helper()
	p, err := New(config.Retry{MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: 2 * time.Second, Multiplier: 2}, slog.New(slog.DiscardHandler), noop.NewMeterProvider())
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestBackoff(t *testing.T) {
	p := testPolicy(t)
	for i, want := range []time.Duration{100, 200, 400, 800, 1600, 2000, 2000} {
		if got := p.Backoff(i + 1); got != want*time.Millisecond {
			t.Fatalf("delay %d = %v", i, got)
		}
	}
	p.cfg.Jitter = 0.2
	p.cfg.MaxAttempts = 1
	p.random = func() float64 { return 0 }
	if p.Backoff(1) != 80*time.Millisecond || p.Backoff(2000) != 1600*time.Millisecond {
		t.Fatal("low jitter")
	}
	p.random = func() float64 { return 1 }
	if p.delay(0) != 120*time.Millisecond || p.delay(2000) != 2*time.Second {
		t.Fatal("high jitter")
	}
	p.cfg.Max = math.MaxInt64
	if p.delay(2000) != time.Duration(math.MaxInt64) {
		t.Fatal("overflow")
	}
}

func TestPolicy(t *testing.T) {
	for _, tt := range []struct {
		name    string
		code    int
		header  string
		success int
		calls   int
		elapsed time.Duration
	}{
		{"transient", 503, "", 2, 2, 100 * time.Millisecond},
		{"permanent", 400, "", 0, 1, 0},
		{"unauthorized", 401, "", 0, 1, 0},
		{"exhausted", 500, "", 0, 3, 300 * time.Millisecond},
		{"hint", 429, "3", 2, 2, 3 * time.Second},
		{"immediate", 429, "0", 2, 2, 0},
		{"bad", 429, "-1", 2, 2, 100 * time.Millisecond},
		{"HTTP date", 429, "date", 2, 2, 2 * time.Second},
		{"over budget", 429, "10", 0, 1, 0},
		{"huge", 429, "999999999999999999999", 0, 1, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := testPolicy(t)
				start := time.Now()
				hint := tt.header
				if hint == "date" {
					hint = start.Add(2 * time.Second).UTC().Format(http.TimeFormat)
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				calls := 0
				err := p.Do(ctx, Push, Temporary, func(context.Context) error {
					calls++
					if calls == tt.success {
						return nil
					}
					return fmt.Errorf("call: %w", HTTPError{Status: tt.code, RetryAfter: hint})
				})
				if calls != tt.calls || (err == nil) != (tt.success != 0) || time.Since(start) != tt.elapsed {
					t.Fatalf("calls=%d, err=%v, time=%s", calls, err, time.Since(start))
				}
			})
		})
	}
}

func TestCancelBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testPolicy(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		calls := 0
		go func() {
			result <- p.Do(ctx, Push, Temporary, func(context.Context) error { calls++; return context.DeadlineExceeded })
		}()
		synctest.Wait()
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) || calls != 1 {
			t.Fatalf("calls=%d, err=%v", calls, err)
		}
	})
}
