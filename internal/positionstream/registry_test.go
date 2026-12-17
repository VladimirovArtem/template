package positionstream

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	"github.com/VladimirovArtem/template/internal/model"
)

func TestSharedRegistryResumesAfterReadFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := NewMocksource(gomock.NewController(t))
		registry := NewShared(reader)
		stop := registry.Start(t.Context(), slog.New(slog.DiscardHandler))
		defer stop()
		time.Sleep(950 * time.Millisecond) // No queries without subscribers.
		id := uuid.New()
		start := []model.PositionCursor{{TripID: id, After: 3}}
		end := []model.PositionCursor{{TripID: id, After: 3 + bufferSize}}
		points := make([]trip.Position, bufferSize)
		for i := range points {
			points[i] = trip.Position{TripID: id, ID: int64(i) + 4}
		}
		gomock.InOrder(
			reader.EXPECT().LatestPositionID(t.Context(), id).Return(int64(3), nil),
			reader.EXPECT().PositionChanges(gomock.Any(), start, bufferSize).Return(nil, context.DeadlineExceeded),
			reader.EXPECT().PositionChanges(gomock.Any(), start, bufferSize).
				Return([]model.PositionBatch{{TripID: id, Positions: points, Completed: true}}, nil),
			reader.EXPECT().PositionChanges(gomock.Any(), end, bufferSize).
				Return([]model.PositionBatch{{TripID: id, Completed: true}}, nil),
		)
		sub, err := registry.Subscribe(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		registry.CloseTrip(id)
		synctest.Wait()
		select {
		case <-sub.Done():
			t.Fatal("closed subscription before the failed read was retried")
		default:
		}
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		for _, want := range points {
			if got := <-sub.Updates(); got != want {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		}
		if _, open := <-sub.Updates(); open || sub.Err() != nil {
			t.Fatalf("expected clean end of stream, got %v", sub.Err())
		}
		registry.Close()
		if _, err := registry.Subscribe(t.Context(), id); !errors.Is(err, ErrClosed) {
			t.Fatalf("subscribe during shutdown: %v", err)
		}
	})
}

func TestLockTripCancelsWaitingAndReleasesEntry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		registry := New()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		id := uuid.New()
		unlock, err := registry.LockTrip(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			unlock()
			registry.mu.Lock()
			defer registry.mu.Unlock()
			if len(registry.locks) != 0 {
				t.Error("registry retained a lock without users")
			}
		}()
		other, err := registry.LockTrip(ctx, uuid.New())
		if err != nil {
			t.Fatalf("lock for a different trip: %v", err)
		}
		other()

		waitCtx, cancelWait := context.WithCancel(ctx)
		defer cancelWait()
		done := make(chan error, 1)
		go func() {
			release, err := registry.LockTrip(waitCtx, id)
			if err == nil {
				release()
			}
			done <- err
		}()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("contender returned while the trip was locked: %v", err)
		default:
		}
		cancelWait()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceling a waiter: %v", err)
		}
	})
}

func TestRegistryRemovesClosedSubscriptions(t *testing.T) {
	t.Parallel()
	registry := New()
	id, otherID := uuid.New(), uuid.New()
	slow, _ := registry.Subscribe(t.Context(), id)
	fast, _ := registry.Subscribe(t.Context(), id)
	other, _ := registry.Subscribe(t.Context(), otherID)
	for i := 0; i <= cap(slow.Updates()); i++ {
		point := trip.Position{ID: int64(i + 1), TripID: id}
		registry.Publish(point)
		select {
		case got := <-fast.Updates():
			if got != point {
				t.Fatalf("fast subscription got %+v, want %+v", got, point)
			}
		default:
			t.Fatal("fast subscription missed a point")
		}
	}
	if !errors.Is(slow.Err(), ErrOverflow) || len(registry.trips[id]) != 1 {
		t.Fatalf("overflow = %v, remaining subscribers = %d", slow.Err(), len(registry.trips[id]))
	}
	fast.Close()
	fast.Close()
	if _, ok := registry.trips[id]; ok {
		t.Fatal("registry retained an empty trip subscription")
	}
	select {
	case <-other.Updates():
		t.Fatal("unrelated trip received a point")
	case <-other.Done():
		t.Fatal("unrelated subscription was closed")
	default:
	}
	registry.Close()
	select {
	case <-other.Done():
	default:
		t.Fatal("registry did not close the remaining subscription")
	}
	if _, err := registry.Subscribe(t.Context(), id); len(registry.trips) != 0 || !errors.Is(err, ErrClosed) {
		t.Fatal("closed registry kept or accepted a subscription")
	}
}
