package retry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/VladimirovArtem/template/internal/config"
)

const (
	Push      = "push"
	Kafka     = "kafka"
	DLQ       = "dlq"
	Command   = "command"
	Success   = "success"
	Exhausted = "exhausted"
	Again     = "retry"
)

type Policy struct {
	cfg      config.Retry
	random   func() float64
	attempts metric.Int64Counter
	logger   *slog.Logger
}

func New(cfg config.Retry, logger *slog.Logger, meters metric.MeterProvider) (*Policy, error) {
	if cfg.MaxAttempts < 1 {
		return nil, errors.New("retry needs at least one attempt")
	}
	counter, err := meters.Meter("tripgo/retry").Int64Counter("tripgo.retry.attempts", metric.WithUnit("{attempt}"))
	if err != nil {
		return nil, fmt.Errorf("create retry counter: %w", err)
	}
	return &Policy{cfg: cfg, random: rand.Float64, logger: logger, attempts: counter}, nil
}

func (p *Policy) delay(index int) time.Duration {
	ceiling := float64(p.cfg.Max)
	base := min(ceiling, float64(p.cfg.Initial)*math.Pow(p.cfg.Multiplier, float64(index)))
	value := base * (1 + (2*p.random()-1)*p.cfg.Jitter)
	if value >= ceiling {
		return p.cfg.Max
	}
	return time.Duration(value)
}

// Backoff uses the persisted failure count for deliveries that survive restarts.
func (p *Policy) Backoff(failures int) time.Duration {
	return p.delay(failures - 1)
}

func (p *Policy) Observe(ctx context.Context, operation, outcome string) {
	p.attempts.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", operation), attribute.String("outcome", outcome)))
}

func (p *Policy) Do(ctx context.Context, operation string, temporary func(error) bool, call func(context.Context) error) error {
	return p.DoGuarded(ctx, operation, temporary, func(ctx context.Context, a *Attempt) error {
		a.Start()
		return call(ctx)
	})
}

// Attempt separates admission to a remote call from waiting for the next one.
type Attempt struct {
	onStart      func()
	started      bool
	Interrupt    <-chan struct{}
	InterruptErr error
}

func (a *Attempt) IsRetry() bool { return a.onStart != nil }

// Start records a retry only after local checks have allowed the remote call.
func (a *Attempt) Start() {
	a.started = true
	if a.onStart != nil {
		a.onStart()
	}
}

// DoGuarded allows a caller to interrupt backoff without canceling an in-flight call.
func (p *Policy) DoGuarded(ctx context.Context, operation string, temporary func(error) bool, call func(context.Context, *Attempt) error) error {
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		var a Attempt
		if attempt > 1 {
			a.onStart = func() { p.Observe(ctx, operation, Again) }
		}
		err := call(ctx, &a)
		if !a.started {
			return err
		}
		if err == nil {
			p.Observe(ctx, operation, Success)
			return nil
		}
		if !temporary(err) {
			return err
		}
		if attempt >= p.cfg.MaxAttempts || ctx.Err() != nil {
			p.Observe(ctx, operation, Exhausted)
			return err
		}
		delay, ok := serverDelay(err)
		if !ok {
			delay = p.delay(attempt - 1)
		}
		if deadline, ok := ctx.Deadline(); ok && delay >= time.Until(deadline) {
			p.Observe(ctx, operation, Exhausted)
			return err
		}
		p.logger.WarnContext(ctx, "retry scheduled", "operation", operation, "attempt", attempt+1, "delay", delay)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-a.Interrupt:
			timer.Stop()
			return a.InterruptErr
		case <-timer.C:
		}
	}
}
