package positionstream

import (
	"context"
	"errors"
	"sync"

	"github.com/google/uuid"

	"github.com/VladimirovArtem/template/internal/domain/trip"
)

const bufferSize = 8

var (
	ErrClosed   = errors.New("position subscriptions are closed")
	ErrOverflow = errors.New("position subscription buffer is full")
)

type Registry struct {
	source source
	wake   chan uuid.UUID
	mu     sync.Mutex
	trips  map[uuid.UUID]map[*Subscription]struct{}
	locks  map[uuid.UUID]*tripLock
	closed bool
}

type tripLock struct {
	held  chan struct{}
	users int
}

func New() *Registry {
	return &Registry{trips: make(map[uuid.UUID]map[*Subscription]struct{}), locks: make(map[uuid.UUID]*tripLock)}
}

// LockTrip serializes each trip's writes through their post-commit buffer updates.
func (r *Registry) LockTrip(ctx context.Context, id uuid.UUID) (func(), error) {
	r.mu.Lock()
	lock := r.locks[id]
	if lock == nil {
		lock = &tripLock{held: make(chan struct{}, 1)}
		r.locks[id] = lock
	}
	lock.users++
	r.mu.Unlock()

	select {
	case lock.held <- struct{}{}:
		unlock := func() {
			<-lock.held
			r.releaseTripLock(id, lock)
		}
		if err := ctx.Err(); err != nil {
			unlock()
			return nil, err
		}
		return unlock, nil
	case <-ctx.Done():
		r.releaseTripLock(id, lock)
		return nil, ctx.Err()
	}
}

func (r *Registry) releaseTripLock(id uuid.UUID, lock *tripLock) {
	r.mu.Lock()
	defer r.mu.Unlock()
	lock.users--
	if lock.users == 0 {
		delete(r.locks, id)
	}
}

func (r *Registry) Subscribe(ctx context.Context, id uuid.UUID) (*Subscription, error) {
	var cursor int64
	if r.source != nil {
		r.mu.Lock()
		closed := r.closed
		r.mu.Unlock()
		if closed {
			return nil, ErrClosed
		}
		var err error
		cursor, err = r.source.LatestPositionID(ctx, id)
		if err != nil {
			return nil, err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrClosed
	}
	sub := &Subscription{registry: r, tripID: id, cursor: cursor, updates: make(chan trip.Position, bufferSize), done: make(chan struct{})}
	if r.trips[id] == nil {
		r.trips[id] = make(map[*Subscription]struct{})
	}
	r.trips[id][sub] = struct{}{}
	return sub, nil
}

func (r *Registry) Publish(position trip.Position) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.source != nil {
		r.notifyLocked(position.TripID)
		return
	}
	for sub := range r.trips[position.TripID] {
		r.sendLocked(sub, position)
	}
}

func (r *Registry) sendLocked(sub *Subscription, point trip.Position) {
	select {
	case sub.updates <- point:
		sub.cursor = point.ID
	default:
		r.removeLocked(sub, ErrOverflow)
	}
}

func (r *Registry) CloseTrip(id uuid.UUID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.source != nil {
		r.notifyLocked(id)
		return
	}
	for sub := range r.trips[id] {
		r.removeLocked(sub, nil)
	}
}

func (r *Registry) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	for _, subscribers := range r.trips {
		for sub := range subscribers {
			r.removeLocked(sub, ErrClosed)
		}
	}
}

func (r *Registry) removeLocked(sub *Subscription, err error) {
	subscribers := r.trips[sub.tripID]
	if _, ok := subscribers[sub]; !ok {
		return
	}
	delete(subscribers, sub)
	if len(subscribers) == 0 {
		delete(r.trips, sub.tripID)
	}
	sub.err = err
	close(sub.done)
	close(sub.updates)
}

type Subscription struct {
	registry *Registry
	tripID   uuid.UUID
	cursor   int64
	updates  chan trip.Position
	done     chan struct{}
	err      error
}

func (s *Subscription) Updates() <-chan trip.Position { return s.updates }
func (s *Subscription) Done() <-chan struct{}         { return s.done }

func (s *Subscription) Err() error {
	select {
	case <-s.done:
		return s.err
	default:
		return nil
	}
}

func (s *Subscription) Close() {
	s.registry.mu.Lock()
	defer s.registry.mu.Unlock()
	s.registry.removeLocked(s, ErrClosed)
}
