package positions

import (
	"container/heap"
	"context"
	"errors"
	"sync"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	"github.com/VladimirovArtem/template/internal/model"
)

type PutStatus string

const (
	Queued    PutStatus = "queued"
	Duplicate PutStatus = "duplicate"
	Dropped   PutStatus = "dropped"
	Closed    PutStatus = "closed"
)

type PutResult struct {
	Status  PutStatus
	Evicted *model.StaleTrip
}

var errPositionSaved = errors.New("position saved")

type activeRequest struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
}

type queue struct {
	mu       sync.Mutex
	ready    *sync.Cond
	capacity int
	oldest   tripHeap
	newest   tripHeap
	waiting  map[uuid.UUID]*entry
	inFlight map[uuid.UUID]activeRequest
	closed   bool
	stopped  bool
}

func newQueue(capacity int) *queue {
	q := &queue{
		capacity: capacity,
		oldest:   tripHeap{items: make([]*entry, 0, capacity), order: oldestFirst},
		newest:   tripHeap{items: make([]*entry, 0, capacity), order: newestFirst},
		waiting:  make(map[uuid.UUID]*entry, capacity), inFlight: make(map[uuid.UUID]activeRequest),
	}
	q.ready = sync.NewCond(&q.mu)
	return q
}

func (q *queue) put(trip model.StaleTrip, check trace.SpanContext) PutResult {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return PutResult{Status: Closed}
	}
	if _, exists := q.waiting[trip.ID]; exists {
		return PutResult{Status: Duplicate}
	}
	if _, exists := q.inFlight[trip.ID]; exists {
		return PutResult{Status: Duplicate}
	}
	result := PutResult{Status: Queued}
	if len(q.waiting) == q.capacity {
		newest := q.newest.items[0]
		if !earlier(trip, newest.trip) {
			return PutResult{Status: Dropped}
		}
		q.remove(newest)
		result.Evicted = &newest.trip
	}
	item := &entry{trip: trip, check: check}
	heap.Push(&q.oldest, item)
	heap.Push(&q.newest, item)
	q.waiting[trip.ID] = item
	q.ready.Signal()
	return result
}

func (q *queue) remove(item *entry) {
	heap.Remove(&q.oldest, item.index[oldestFirst])
	heap.Remove(&q.newest, item.index[newestFirst])
	delete(q.waiting, item.trip.ID)
}

func (q *queue) cancel(id uuid.UUID) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if item := q.waiting[id]; item != nil {
		q.remove(item)
		return true
	}
	request, ok := q.inFlight[id]
	if !ok || q.stopped || request.ctx.Err() != nil {
		return false
	}
	request.cancel(errPositionSaved)
	return errors.Is(context.Cause(request.ctx), errPositionSaved)
}

func (q *queue) take(ctx context.Context) (task, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.waiting) == 0 && !q.closed {
		q.ready.Wait()
	}
	if q.stopped || len(q.waiting) == 0 {
		return task{}, false
	}
	item := q.oldest.items[0]
	q.remove(item)
	ctx, cancel := context.WithCancelCause(ctx)
	q.inFlight[item.trip.ID] = activeRequest{ctx: ctx, cancel: cancel}
	return task{StaleTrip: item.trip, ctx: ctx, check: item.check}, true
}

func (q *queue) complete(id uuid.UUID) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	request, ok := q.inFlight[id]
	if !ok {
		return false
	}
	delete(q.inFlight, id)
	request.cancel(nil)
	return errors.Is(context.Cause(request.ctx), errPositionSaved)
}

func (q *queue) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	q.ready.Broadcast()
}

func (q *queue) stop() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed, q.stopped = true, true
	q.oldest.items = nil
	q.newest.items = nil
	clear(q.waiting)
	q.ready.Broadcast()
}

func (q *queue) snapshot() (int, int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.waiting), len(q.inFlight)
}
