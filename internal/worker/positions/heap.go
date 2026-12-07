package positions

import (
	"bytes"
	"context"

	"go.opentelemetry.io/otel/trace"

	"github.com/VladimirovArtem/template/internal/model"
)

type entry struct {
	trip  model.StaleTrip
	check trace.SpanContext
	index [2]int
}

type task struct {
	model.StaleTrip
	ctx   context.Context
	check trace.SpanContext
}

type heapOrder int

const (
	oldestFirst heapOrder = iota
	newestFirst
)

type tripHeap struct {
	items    []*entry
	order    heapOrder
	capacity int
}

func (h tripHeap) Len() int { return len(h.items) }
func (h tripHeap) Less(i, j int) bool {
	if h.order == newestFirst {
		i, j = j, i
	}
	return earlier(h.items[i].trip, h.items[j].trip)
}

func (h tripHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.items[i].index[h.order], h.items[j].index[h.order] = i, j
}

func (h *tripHeap) Push(value any) {
	item := value.(*entry)
	size := len(h.items)
	if size == cap(h.items) {
		capacity := size + min(max(1, size), h.capacity-size)
		items := make([]*entry, size, capacity)
		copy(items, h.items)
		h.items = items
	}
	item.index[h.order] = size
	h.items = append(h.items, item)
}

func (h *tripHeap) Pop() any {
	last := h.Len() - 1
	item := h.items[last]
	h.items[last] = nil
	h.items = h.items[:last]
	item.index[h.order] = -1
	return item
}

func earlier(a, b model.StaleTrip) bool {
	if !a.ReferenceAt.Equal(b.ReferenceAt) {
		return a.ReferenceAt.Before(b.ReferenceAt)
	}
	return bytes.Compare(a.ID[:], b.ID[:]) < 0
}
