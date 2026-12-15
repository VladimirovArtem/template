package positionstream

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"

	"github.com/VladimirovArtem/template/internal/domain/trip"
)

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
	slow, fast, other := registry.Subscribe(id), registry.Subscribe(id), registry.Subscribe(otherID)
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
	if len(registry.trips) != 0 || registry.Subscribe(id) != nil {
		t.Fatal("closed registry kept or accepted a subscription")
	}
}
