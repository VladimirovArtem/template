package positions

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/VladimirovArtem/template/internal/logging"
	"github.com/VladimirovArtem/template/internal/model"
)

type Pool struct {
	queue    *queue
	gateway  pushGateway
	checker  candidateChecker
	workers  int
	timeout  time.Duration
	logger   *slog.Logger
	observer requestObserver
	tracer   trace.Tracer
	mu       sync.Mutex
	started  bool
	closed   bool
	cancel   context.CancelFunc
	done     chan struct{}
}

func New(gateway pushGateway, checker candidateChecker, workers, capacity int, timeout time.Duration, logger *slog.Logger, observer requestObserver, tracer trace.Tracer) (*Pool, error) {
	if gateway == nil || checker == nil || logger == nil || observer == nil || tracer == nil {
		return nil, errors.New("position gateway, candidate checker, logger, observer and tracer must be set")
	}
	if workers <= 0 || capacity <= 0 || timeout <= 0 {
		return nil, errors.New("position workers, queue capacity and timeout must be positive")
	}
	return &Pool{
		queue: newQueue(capacity), gateway: gateway, checker: checker, workers: workers,
		timeout: timeout, logger: logger, observer: observer, tracer: tracer, done: make(chan struct{}),
	}, nil
}

func (p *Pool) Start(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started || p.closed {
		return errors.New("position pool already started or shut down")
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("start position workers: %w", err)
	}
	ctx, p.cancel = context.WithCancel(ctx)
	p.started = true
	exited := make(chan struct{}, p.workers)
	for range p.workers {
		go func() {
			defer func() { exited <- struct{}{} }()
			p.work(ctx)
		}()
	}
	go p.supervise(ctx, exited)
	p.logger.InfoContext(ctx, "position workers started", "workers", p.workers)
	return nil
}

func (p *Pool) Put(ctx context.Context, trip model.StaleTrip) PutResult {
	return p.queue.put(trip, trace.SpanContextFromContext(ctx))
}

func (p *Pool) Cancel(ctx context.Context, id uuid.UUID) bool {
	removed := p.queue.cancel(id)
	if removed {
		p.observer.Canceled(ctx)
	}
	return removed
}

func (p *Pool) Snapshot() (pending, active int) { return p.queue.snapshot() }
func (p *Pool) Done() <-chan struct{}           { return p.done }

func (p *Pool) Shutdown(ctx context.Context) error {
	p.mu.Lock()
	p.queue.close()
	if !p.started {
		if !p.closed {
			p.queue.stop()
			close(p.done)
		}
		p.closed = true
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	p.mu.Unlock()
	select {
	case <-p.done:
		return nil
	default:
	}
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		p.Abort()
		return ctx.Err()
	}
}

func (p *Pool) Abort() {
	p.mu.Lock()
	p.queue.stop()
	if !p.started && !p.closed {
		close(p.done)
	}
	p.closed = true
	cancel := p.cancel
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (p *Pool) supervise(ctx context.Context, exited <-chan struct{}) {
	canceled := ctx.Done()
	for remaining := p.workers; remaining > 0; {
		select {
		case <-canceled:
			p.queue.stop()
			canceled = nil
		case <-exited:
			remaining--
		}
	}
	p.queue.stop()
	p.cancel()
	p.logger.InfoContext(context.WithoutCancel(ctx), "position workers stopped")
	close(p.done)
}

func (p *Pool) work(ctx context.Context) {
	for {
		trip, ok := p.queue.take(ctx)
		if !ok {
			return
		}
		p.request(trip)
	}
}

type pushAttempt struct {
	id         uuid.UUID
	started    time.Time
	err        error
	rechecking bool
}

func (p *Pool) request(trip task) {
	ctx := trip.ctx
	var span trace.Span
	var attempt pushAttempt
	defer func() {
		if recover() != nil {
			attempt.err = logging.ErrPanic
		}
		duration := time.Duration(0)
		if !attempt.started.IsZero() {
			duration = time.Since(attempt.started)
		}
		canceled := p.queue.complete(trip.ID)
		if !canceled && errors.Is(attempt.err, model.ErrPositionRequestObsolete) {
			p.observer.Canceled(ctx)
			canceled = true
		}
		if span != nil {
			defer span.End()
		}
		p.recordAttempt(ctx, span, trip.ID, attempt, duration, canceled)
	}()

	options := []trace.SpanStartOption{trace.WithNewRoot()}
	if trip.check.IsValid() {
		options = append(options, trace.WithLinks(trace.Link{SpanContext: trip.check}))
	}
	ctx, span = p.tracer.Start(ctx, "positions.request", options...)
	requestCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	if attempt.err = requestCtx.Err(); attempt.err != nil {
		return
	}
	if gate, ok := p.gateway.(interface{ CheckAvailable() error }); ok {
		if attempt.err = gate.CheckAvailable(); attempt.err != nil {
			return
		}
	}
	var current bool
	attempt.rechecking = true
	current, attempt.err = p.checker.StillStale(requestCtx, trip.StaleTrip)
	if attempt.err != nil {
		return
	}
	attempt.rechecking = false
	if !current {
		return
	}
	input := model.PositionRequest{RequestID: uuid.New(), TripID: trip.ID, DriverID: trip.DriverID, ReferenceAt: trip.ReferenceAt}
	if attempt.err = requestCtx.Err(); attempt.err != nil {
		return
	}
	attempt.id = input.RequestID
	attempt.started = time.Now()
	attempt.err = p.gateway.RequestPosition(requestCtx, input)
}

func (p *Pool) recordAttempt(ctx context.Context, span trace.Span, tripID uuid.UUID, attempt pushAttempt, duration time.Duration, canceled bool) {
	if attempt.err != nil && (!canceled || errors.Is(attempt.err, logging.ErrPanic)) {
		p.reportFailure(ctx, span, tripID, attempt)
	}
	switch {
	case canceled:
		if !attempt.started.IsZero() {
			p.observer.CanceledDuration(ctx, duration)
		}
	case attempt.started.IsZero() && attempt.err != nil:
		p.observer.PreflightFailed(ctx, attempt.rechecking)
	case attempt.started.IsZero():
		p.observer.Canceled(ctx)
	case attempt.err != nil:
		p.observer.Requested(ctx, "error", duration)
	default:
		p.observer.Requested(ctx, "success", duration)
	}
}

func (p *Pool) reportFailure(ctx context.Context, span trace.Span, tripID uuid.UUID, attempt pushAttempt) {
	err := attempt.err
	message := "position request stopped before push"
	if attempt.rechecking {
		message = "stale trip recheck failed"
	}
	attrs := append(logging.ErrorAttrs(err), slog.String("trip_id", tripID.String()))
	if !attempt.started.IsZero() {
		message = "position request failed"
		attrs = append(attrs, slog.String("request_id", attempt.id.String()))
	}
	if span != nil {
		span.SetStatus(codes.Error, message)
		span.RecordError(logging.SafeError{Cause: err}, trace.WithStackTrace(errors.Is(err, logging.ErrPanic)))
		span.SetAttributes(attribute.String("error.type", logging.ErrorType(err)))
	}
	var status interface{ HTTPStatus() int }
	if errors.As(err, &status) {
		code := status.HTTPStatus()
		attrs = append(attrs, slog.Int("http.status_code", code))
		if span != nil {
			span.SetAttributes(attribute.Int("http.response.status_code", code))
		}
	}
	if !errors.Is(err, context.Canceled) {
		p.logger.LogAttrs(ctx, slog.LevelWarn, message, attrs...)
	}
}
