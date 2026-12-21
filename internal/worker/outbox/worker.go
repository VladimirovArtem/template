package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/VladimirovArtem/template/internal/config"
	"github.com/VladimirovArtem/template/internal/infra/kafka"
	"github.com/VladimirovArtem/template/internal/infra/retry"
	"github.com/VladimirovArtem/template/internal/logging"
	"github.com/VladimirovArtem/template/internal/model"
)

type Worker struct {
	repo      repository
	tx        txManager
	sender    publisher
	retries   *retry.Policy
	cfg       config.Outbox
	logger    *slog.Logger
	pending   metric.Int64Gauge
	published metric.Int64Counter
	age       metric.Float64Histogram
}

func New(repo repository, tx txManager, sender publisher, retries *retry.Policy, cfg config.Outbox, logger *slog.Logger, meters metric.MeterProvider) (*Worker, error) {
	if cfg.PollInterval <= 0 || cfg.BatchSize <= 0 {
		return nil, errors.New("invalid outbox poll interval or batch size")
	}
	meter := meters.Meter("tripgo/outbox")
	pending, err := meter.Int64Gauge("tripgo.outbox.pending", metric.WithUnit("{event}"))
	if err != nil {
		return nil, fmt.Errorf("pending gauge: %w", err)
	}
	published, err := meter.Int64Counter("tripgo.outbox.published", metric.WithUnit("{event}"))
	if err != nil {
		return nil, fmt.Errorf("outbox counter: %w", err)
	}
	age, err := meter.Float64Histogram("tripgo.outbox.age", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("outbox age: %w", err)
	}
	return &Worker{repo: repo, tx: tx, sender: sender, retries: retries, cfg: cfg, logger: logger, pending: pending, published: published, age: age}, nil
}

func (w *Worker) Start(ctx context.Context) func() {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	workers.Go(func() { w.run(ctx, w.Poll) })
	workers.Go(func() { w.run(ctx, w.measure) })
	return func() { cancel(); workers.Wait() }
}

func (w *Worker) run(ctx context.Context, tick func(context.Context)) {
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tick(ctx)
		}
	}
}

func (w *Worker) measure(ctx context.Context) {
	defer func() {
		if recover() != nil {
			w.logger.ErrorContext(ctx, "outbox metrics panicked")
		}
	}()
	if ctx.Err() != nil {
		return
	}
	count, age, err := w.repo.Pending(ctx)
	if err == nil {
		w.pending.Record(ctx, count)
		if count > 0 {
			w.age.Record(ctx, age)
		}
	} else if ctx.Err() == nil {
		w.logger.LogAttrs(ctx, slog.LevelWarn, "read outbox metrics", logging.ErrorAttrs(err)...)
	}
}

func (w *Worker) Poll(ctx context.Context) {
	for range w.cfg.BatchSize {
		if ctx.Err() != nil || !w.deliver(ctx) {
			return
		}
	}
}

func (w *Worker) publish(ctx context.Context, event model.OutboxEvent) (err error) {
	defer func() {
		if recover() != nil {
			err = logging.ErrPanic
		}
	}()
	return w.sender.Publish(ctx, event)
}

func (w *Worker) deliver(ctx context.Context) bool {
	var id uuid.UUID
	defer func() {
		if recover() != nil {
			w.logger.ErrorContext(ctx, "outbox delivery panicked", "event_id", id)
		}
	}()
	var outcome string
	var sendErr error
	var delay time.Duration
	err := w.tx.Do(ctx, func(ctx context.Context) error {
		event, locked, err := w.repo.LockNext(ctx)
		if err != nil || !locked {
			return err
		}
		id = event.ID
		if event.Attempts > 0 {
			w.retries.Observe(ctx, retry.Kafka, retry.Again)
		}
		sendErr = w.publish(ctx, event)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if sendErr == nil {
			outcome = retry.Success
			return w.repo.Published(ctx, id)
		}
		permanent := kafka.PermanentDeliveryError(sendErr)
		if permanent {
			outcome = retry.Exhausted
		} else {
			delay, outcome = w.retries.Backoff(event.Attempts+1), retry.Again
		}
		return w.repo.Failed(ctx, id, kafka.FailureReason(sendErr), delay, permanent)
	})
	if err != nil {
		if ctx.Err() == nil {
			w.logger.LogAttrs(ctx, slog.LevelError, "outbox transaction failed", append(logging.ErrorAttrs(err), slog.String("event_id", id.String()))...)
		}
		return false
	}
	if outcome == "" {
		return false
	}
	result := "ok"
	if sendErr != nil {
		result = "error"
		level := slog.LevelWarn
		if outcome == retry.Exhausted || errors.Is(sendErr, logging.ErrPanic) {
			level = slog.LevelError
		}
		w.logger.Log(ctx, level, "outbox publish failed", "event_id", id, "error.type", kafka.FailureReason(sendErr), "outcome", outcome, "delay", delay)
	}
	w.published.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	if outcome != retry.Again {
		w.retries.Observe(ctx, retry.Kafka, outcome)
	}
	return true
}
