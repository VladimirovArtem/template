package positions

import (
	"context"
	"log/slog"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/VladimirovArtem/template/internal/logging"
	"github.com/VladimirovArtem/template/internal/model"
)

type ScanConfig struct {
	Interval   time.Duration
	StaleAfter time.Duration
	BatchSize  int
}

type scanner struct {
	repo     staleRepository
	snapshot func(context.Context, func(context.Context) error) error
	pool     *Pool
	config   ScanConfig
	now      func() time.Time
	observer scanObserver
	tracer   trace.Tracer
	logger   *slog.Logger
}

func (s *scanner) run(ctx context.Context, ticker Ticker) {
	defer ticker.Stop()
	s.logger.InfoContext(ctx, "position scanner started")
	defer s.logger.InfoContext(context.WithoutCancel(ctx), "position scanner stopped")
	ticks := ticker.Ticks()
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-ticks:
			if !ok || ctx.Err() != nil {
				return
			}
			s.scan(ctx)
		}
	}
}

func (s *scanner) scan(ctx context.Context) {
	ctx, span := s.tracer.Start(ctx, "positions.check", trace.WithNewRoot())
	defer span.End()
	rows := 0
	defer func() { s.observer.RowsRead(ctx, rows) }()
	var scanErr error
	defer func() {
		var stack []byte
		if recover() != nil {
			scanErr, stack = logging.ErrPanic, debug.Stack()
		}
		if scanErr == nil || (ctx.Err() != nil && stack == nil) {
			return
		}
		const message = "stale trip scan failed"
		span.SetStatus(codes.Error, message)
		span.RecordError(logging.SafeError{Cause: scanErr})
		attrs := logging.ErrorAttrs(scanErr)
		if stack != nil {
			attrs = append(attrs, slog.String("stack", string(stack)))
		}
		s.logger.LogAttrs(ctx, slog.LevelError, message, attrs...)
	}()

	checkedAt := s.now().UTC()
	scanErr = s.snapshot(ctx, func(ctx context.Context) error {
		var err error
		rows, err = s.readBatches(ctx, checkedAt)
		return err
	})
}

func (s *scanner) readBatches(ctx context.Context, checkedAt time.Time) (int, error) {
	rows := 0
	var cursor *model.StaleTripCursor
	for ctx.Err() == nil {
		batch, err := s.repo.ListStaleTrips(ctx, checkedAt, s.config.StaleAfter, s.config.BatchSize, cursor)
		if err != nil {
			return rows, err
		}
		rows += len(batch)
		for _, trip := range batch {
			if ctx.Err() != nil || !s.put(ctx, trip) {
				return rows, ctx.Err()
			}
		}
		if len(batch) < s.config.BatchSize {
			return rows, nil
		}
		last := batch[len(batch)-1]
		cursor = &model.StaleTripCursor{ReferenceAt: last.ReferenceAt, ID: last.ID}
	}
	return rows, ctx.Err()
}

func (s *scanner) put(ctx context.Context, trip model.StaleTrip) bool {
	result := s.pool.Put(ctx, trip)
	if result.Status == Closed {
		return false
	}
	s.observer.Checked(ctx, string(result.Status))
	if result.Evicted != nil {
		s.observer.Checked(ctx, string(Dropped))
		s.logger.WarnContext(ctx, "position queue evicted trip", "trip_id", result.Evicted.ID)
		return false
	}
	if result.Status == Dropped {
		s.logger.WarnContext(ctx, "position queue full", "trip_id", trip.ID)
		return false
	}
	return true
}

type systemTicker struct{ *time.Ticker }

func (t systemTicker) Ticks() <-chan time.Time { return t.C }

func NewTicker(interval time.Duration) Ticker { return systemTicker{time.NewTicker(interval)} }
