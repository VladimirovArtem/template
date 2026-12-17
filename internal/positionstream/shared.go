//go:generate go tool mockgen -source shared.go -destination mocks_test.go -package positionstream

package positionstream

import (
	"context"
	"log/slog"
	"math"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/VladimirovArtem/template/internal/logging"
	"github.com/VladimirovArtem/template/internal/model"
)

type source interface {
	LatestPositionID(context.Context, uuid.UUID) (int64, error)
	PositionChanges(context.Context, []model.PositionCursor, int) ([]model.PositionBatch, error)
}

// NewShared uses the same commit order for local and remote writes.
// Local notifications only wake the reader, so they cannot overtake remote writes.
func NewShared(reader source) *Registry {
	r := New()
	r.source = reader
	r.wake = make(chan uuid.UUID, 1)
	return r
}

func (r *Registry) notifyLocked(id uuid.UUID) {
	if len(r.trips[id]) == 0 {
		return
	}
	select {
	case r.wake <- id:
	default:
		// The next regular tick also covers this trip.
	}
}

func (r *Registry) Start(ctx context.Context, logger *slog.Logger) func() {
	if r.source == nil {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			var id uuid.UUID
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			case id = <-r.wake:
			}
			if err := r.refresh(ctx, id); err != nil && ctx.Err() == nil {
				logger.LogAttrs(ctx, slog.LevelWarn, "refresh position streams", logging.ErrorAttrs(err)...)
			}
		}
	}()
	return func() { cancel(); <-done }
}

func (r *Registry) snapshot(only uuid.UUID) ([]model.PositionCursor, map[uuid.UUID][]*Subscription) {
	r.mu.Lock()
	defer r.mu.Unlock()
	trips := r.trips
	if only != uuid.Nil {
		if len(trips[only]) == 0 {
			return nil, nil
		}
		trips = map[uuid.UUID]map[*Subscription]struct{}{only: trips[only]}
	}
	cursors := make([]model.PositionCursor, 0, len(trips))
	watching := make(map[uuid.UUID][]*Subscription, len(trips))
	for id, subscribers := range trips {
		cursor := model.PositionCursor{TripID: id, After: math.MaxInt64}
		for sub := range subscribers {
			cursor.After = min(cursor.After, sub.cursor)
			watching[id] = append(watching[id], sub)
		}
		cursors = append(cursors, cursor)
	}
	return cursors, watching
}

func (r *Registry) refresh(ctx context.Context, only uuid.UUID) error {
	cursors, watching := r.snapshot(only)
	for chunk := range slices.Chunk(cursors, 128) {
		batches, err := r.source.PositionChanges(ctx, chunk, bufferSize)
		if err != nil {
			return err
		}
		for _, batch := range batches {
			r.dispatch(batch, watching[batch.TripID])
		}
	}
	return nil
}

func (r *Registry) dispatch(batch model.PositionBatch, watching []*Subscription) {
	r.mu.Lock()
	defer r.mu.Unlock()
	full := len(batch.Positions) == bufferSize
	for _, sub := range watching {
		if _, active := r.trips[batch.TripID][sub]; !active {
			continue
		}
		for _, point := range batch.Positions {
			if point.ID > sub.cursor {
				r.sendLocked(sub, point)
				if sub.err != nil {
					break
				}
			}
		}
		if batch.Completed && !full {
			r.removeLocked(sub, nil)
		}
	}
	if full {
		r.notifyLocked(batch.TripID)
	}
}
