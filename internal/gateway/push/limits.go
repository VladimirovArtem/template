package push

import (
	"context"
	"math"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/VladimirovArtem/template/internal/config"
)

type bucket struct {
	turn                chan struct{}
	rate, burst, tokens float64
	last                time.Time
}

func newBucket(rps, burst int) *bucket {
	return &bucket{turn: make(chan struct{}, 1), rate: float64(rps), burst: float64(burst), tokens: float64(burst), last: time.Now()}
}

// A caller that had to wait must revalidate the trip before sending the RPC.
func (b *bucket) acquire(ctx context.Context, changed <-chan struct{}) (allowed, waited bool) {
	select {
	case b.turn <- struct{}{}:
	default:
		waited = true
		select {
		case <-changed:
			return false, waited
		case b.turn <- struct{}{}:
		case <-ctx.Done():
			return false, waited
		}
	}
	defer func() { <-b.turn }()
	deadline, bounded := ctx.Deadline()
	for ctx.Err() == nil {
		select {
		case <-changed:
			return false, waited
		default:
		}
		now := time.Now()
		b.tokens = min(b.burst, b.tokens+now.Sub(b.last).Seconds()*b.rate)
		b.last = now
		if b.tokens >= 1 {
			b.tokens--
			return true, waited
		}
		wait := time.Duration(math.Ceil((1 - b.tokens) * float64(time.Second) / b.rate))
		if !bounded || wait >= time.Until(deadline) {
			return false, waited
		}
		waited = true
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false, waited
		case <-changed:
			timer.Stop()
			return false, waited
		case <-timer.C:
		}
	}
	return false, waited
}

const (
	closed   = "closed"
	open     = "open"
	halfOpen = "half-open"
)

type breaker struct {
	mu                  sync.Mutex
	limits              config.PushLimits
	state               string
	failures, successes int
	until               time.Time
	probing             bool
	generation          chan struct{}
	transitions         metric.Int64Counter
}

func (b *breaker) blocked() bool {
	return b.probing || (b.state == open && time.Now().Before(b.until))
}

func (b *breaker) admit(ctx context.Context) (<-chan struct{}, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.blocked() {
		return nil, false
	}
	if b.state == open {
		b.move(ctx, halfOpen)
	}
	b.probing = b.state == halfOpen
	return b.generation, true
}

func (b *breaker) move(ctx context.Context, to string) {
	b.transitions.Add(ctx, 1, metric.WithAttributes(attribute.String("from", b.state), attribute.String("to", to)))
	b.state = to
	close(b.generation)
	b.generation = make(chan struct{})
	b.failures, b.successes = 0, 0
	if to == open {
		b.until = time.Now().Add(b.limits.OpenTimeout)
	}
}

type outcome int

const (
	ignored outcome = iota
	succeeded
	failed
)

func (b *breaker) finish(ctx context.Context, generation <-chan struct{}, result outcome) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if generation != b.generation {
		return
	}
	b.probing = false
	switch result {
	case succeeded:
		b.failures = 0
		if b.state == halfOpen {
			b.successes++
			if b.successes >= b.limits.Successes {
				b.move(ctx, closed)
			}
		}
	case failed:
		b.failures++
		if b.state == halfOpen || b.failures >= b.limits.Failures {
			b.move(ctx, open)
		}
	}
}
