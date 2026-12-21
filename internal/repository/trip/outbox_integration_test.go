//go:build integration

package trip_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/VladimirovArtem/template/internal/config"
	"github.com/VladimirovArtem/template/internal/domain/trip"
	"github.com/VladimirovArtem/template/internal/infra/postgres/transaction"
	"github.com/VladimirovArtem/template/internal/infra/retry"
	"github.com/VladimirovArtem/template/internal/model"
	repository "github.com/VladimirovArtem/template/internal/repository/trip"
	"github.com/VladimirovArtem/template/internal/usecase/trip/create"
	"github.com/VladimirovArtem/template/internal/usecase/trip/finish"
	"github.com/VladimirovArtem/template/internal/worker/outbox"
)

func checkCompletionEvent(t *testing.T, ctx context.Context, finished trip.Trip) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	var event model.TripCompletedEvent
	var count int
	err := testPool.QueryRow(ctx, `SELECT id,payload,count(*) OVER() FROM outbox_events WHERE aggregate_id=$1
 AND aggregate_type='trip' AND event_type='trip.completed' AND published_at IS NULL AND attempts=0`, finished.ID).Scan(&id, &event, &count)
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 || id == uuid.Nil || event.EventID != id || event.TripID != finished.ID || event.EventType != model.TripCompleted ||
		event.Price != finished.Price || event.DriverID != finished.DriverID || event.UserID != finished.UserID ||
		!event.FinishedAt.Equal(*finished.FinishedAt) || !event.StartedAt.Equal(finished.StartedAt) {
		t.Fatalf("unexpected completion event count=%d id=%s: %+v", count, id, event)
	}
	return id
}

type abortWrite struct{ reason error }

func (w abortWrite) InsertEvent(ctx context.Context, e model.OutboxEvent) error {
	if err := testOutbox.InsertEvent(ctx, e); err != nil {
		return err
	}
	tx, ok := transaction.FromContext(ctx)
	if !ok {
		return errors.New("missing transaction")
	}
	var exists bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM outbox_events e JOIN trips t ON t.id=e.aggregate_id
 WHERE e.id=$1 AND t.status='completed' AND (SELECT count(*) FROM trip_status_history WHERE trip_id=t.id)=2)`, e.ID).Scan(&exists)
	if err != nil {
		return err
	}
	if !exists {
		return errors.New("completion not visible in transaction")
	}
	return w.reason
}

func TestOutboxRollback(t *testing.T) {
	ctx := testContext(t)
	repo := repository.New(testPool, queryTimeout)
	tx := transaction.New(testPool, queryTimeout, slog.New(slog.DiscardHandler))
	created, err := create.New(repo, tx, uuid.New, time.Now, testEvents).Execute(ctx, newInput(t))
	if err != nil {
		t.Fatal(err)
	}
	cause := errors.New("fail after outbox insert")
	_, err = finish.New(repo, tx, time.Now, testEvents, abortWrite{cause}, nil, nil).Execute(ctx, created.ID)
	if !errors.Is(err, cause) {
		t.Fatalf("finish error: %v", err)
	}
	var count int
	if err := testPool.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE aggregate_id=$1", created.ID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	got, err := repo.Get(ctx, created.ID)
	if err != nil || got.Status != trip.StatusActive || got.FinishedAt != nil || len(readHistory(t, ctx, created.ID)) != 1 || count != 0 {
		t.Fatalf("partial finish after rollback: events=%d status=%s err=%v", count, got.Status, err)
	}
}

type publishFunc func(context.Context, model.OutboxEvent) error

func (p publishFunc) Publish(ctx context.Context, event model.OutboxEvent) error {
	return p(ctx, event)
}

func newPublisher(t *testing.T, send publishFunc) *outbox.Worker {
	t.Helper()
	return newPublisherWithDelay(t, send, time.Minute)
}

func newPublisherWithDelay(t *testing.T, send publishFunc, delay time.Duration) *outbox.Worker {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	meters := noop.NewMeterProvider()
	policy, err := retry.New(config.Retry{MaxAttempts: 3, Initial: delay, Multiplier: 2, Max: 2 * time.Minute}, logger, meters)
	if err != nil {
		t.Fatal(err)
	}
	worker, err := outbox.New(testOutbox, transaction.New(testPool, queryTimeout, logger), send, policy,
		config.Outbox{PollInterval: time.Second, BatchSize: 1}, logger, meters)
	if err != nil {
		t.Fatal(err)
	}
	return worker
}

func enqueueCompletion(t *testing.T, ctx context.Context) uuid.UUID {
	t.Helper()
	repo := repository.New(testPool, queryTimeout)
	tx := transaction.New(testPool, queryTimeout, slog.New(slog.DiscardHandler))
	created, err := create.New(repo, tx, uuid.New, time.Now, testEvents).Execute(ctx, newInput(t))
	if err != nil {
		t.Fatal(err)
	}
	finished, err := finish.New(repo, tx, time.Now, testEvents, testOutbox, nil, nil).Execute(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	return checkCompletionEvent(t, ctx, finished)
}

func TestOutboxRecoveryAndOrdering(t *testing.T) {
	ctx := testContext(t)
	first := enqueueCompletion(t, ctx)
	// Force the second UUID to sort before the first at the same timestamp.
	next := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	_, err := testPool.Exec(ctx, `INSERT INTO outbox_events (id,aggregate_type,aggregate_id,event_type,payload,created_at)
 SELECT $1,aggregate_type,aggregate_id,event_type,jsonb_set(payload,'{event_id}',to_jsonb($1::uuid)),created_at
 FROM outbox_events WHERE id=$2`, next, first)
	if err != nil {
		t.Fatal(err)
	}
	var sent []uuid.UUID
	sender := func(_ context.Context, e model.OutboxEvent) error {
		sent = append(sent, e.ID)
		var payload model.TripCompletedEvent
		if err := json.Unmarshal(e.Payload, &payload); err != nil || payload.EventID != e.ID {
			t.Fatalf("event ID mismatch: %v", err)
		}
		if len(sent) == 1 {
			return io.EOF
		}
		return nil
	}
	newPublisher(t, sender).Poll(ctx)
	var delayed bool
	err = testPool.QueryRow(ctx, `SELECT attempts=1 AND published_at IS NULL AND last_error IS NOT NULL AND
 next_attempt_at>now() AND isfinite(next_attempt_at) FROM outbox_events WHERE id=$1`, first).Scan(&delayed)
	if err != nil || !delayed {
		t.Fatalf("failed delivery was not rescheduled: %v", err)
	}
	restarted := newPublisher(t, sender)
	restarted.Poll(ctx)
	if len(sent) != 1 || sent[0] != first {
		t.Fatalf("out of order or early retry: %v", sent)
	}
	if _, err := testPool.Exec(ctx, "UPDATE outbox_events SET next_attempt_at=now() WHERE id=$1", first); err != nil {
		t.Fatal(err)
	}
	restarted.Poll(ctx)
	restarted.Poll(ctx)
	if len(sent) != 3 || sent[1] != first || sent[2] != next {
		t.Fatalf("unexpected delivery order: %v", sent)
	}
	count, _, err := testOutbox.Pending(ctx)
	if err != nil || count != 0 {
		t.Fatalf("pending=%d err=%v", count, err)
	}
}

func TestOutboxParallelPublishers(t *testing.T) {
	ctx, cancel := context.WithCancel(testContext(t))
	defer cancel()
	first := enqueueCompletion(t, ctx)
	second := enqueueCompletion(t, ctx)
	if _, err := testPool.Exec(ctx, "UPDATE outbox_events SET next_attempt_at=now()-interval '1 minute' WHERE id=$1", first); err != nil {
		t.Fatal(err)
	}
	entered, release, done := make(chan uuid.UUID, 1), make(chan struct{}), make(chan struct{})
	a := newPublisher(t, func(ctx context.Context, e model.OutboxEvent) error {
		entered <- e.ID
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	var other []uuid.UUID
	b := newPublisher(t, func(_ context.Context, e model.OutboxEvent) error { other = append(other, e.ID); return nil })
	go func() { defer close(done); a.Poll(ctx) }()
	defer func() { cancel(); <-done }()
	select {
	case id := <-entered:
		if id != first {
			t.Fatal("unexpected first event")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	b.Poll(ctx)
	if len(other) != 1 || other[0] != second {
		t.Fatalf("second replica did not skip locked event: %v", other)
	}
	close(release)
	<-done
	b.Poll(ctx)
	count, _, err := testOutbox.Pending(ctx)
	if err != nil || count != 0 || len(other) != 1 || len(entered) != 0 {
		t.Fatalf("duplicate or unconfirmed event, pending=%d err=%v", count, err)
	}
}

func TestOutboxAckBeforeRollback(t *testing.T) {
	ctx := testContext(t)
	id := enqueueCompletion(t, ctx)
	var sent []uuid.UUID
	publish := func(ctx context.Context, e model.OutboxEvent) error {
		sent = append(sent, e.ID)
		return ctx.Err()
	}
	tx := transaction.New(testPool, queryTimeout, slog.New(slog.DiscardHandler))
	interrupted := errors.New("stop before commit")
	err := tx.Do(ctx, func(txCtx context.Context) error {
		e, ok, err := testOutbox.LockNext(txCtx)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("expected event lock")
		}
		if err := publish(txCtx, e); err != nil {
			return err
		}
		if err := testOutbox.Published(txCtx, id); err != nil {
			return err
		}
		return interrupted
	})
	if !errors.Is(err, interrupted) {
		t.Fatal(err)
	}
	worker := newPublisher(t, publish)
	worker.Poll(ctx)
	worker.Poll(ctx)
	if len(sent) != 2 || sent[0] != id || sent[1] != id {
		t.Fatalf("expected redelivery of same id after rollback: %v", sent)
	}
}

func TestOutboxPanicDoesNotBlockNextTrip(t *testing.T) {
	ctx := testContext(t)
	id := enqueueCompletion(t, ctx)
	next := enqueueCompletion(t, ctx)
	var sent []uuid.UUID
	worker := newPublisher(t, func(_ context.Context, e model.OutboxEvent) error {
		sent = append(sent, e.ID)
		if e.ID == id {
			panic("test publish panic")
		}
		return nil
	})
	worker.Poll(ctx)
	worker.Poll(ctx)
	var delayed bool
	err := testPool.QueryRow(ctx, `SELECT attempts=1 AND last_error='panic' AND published_at IS NULL
 AND next_attempt_at>now() AND isfinite(next_attempt_at) FROM outbox_events WHERE id=$1`, id).Scan(&delayed)
	if err != nil || !delayed || len(sent) != 2 || sent[0] != id || sent[1] != next {
		t.Fatalf("panic recovery: sent=%v delayed=%t err=%v", sent, delayed, err)
	}
}

func TestOutboxPermanentErrorStopsRetries(t *testing.T) {
	ctx := testContext(t)
	id := enqueueCompletion(t, ctx)
	calls := 0
	publisher := newPublisher(t, func(_ context.Context, e model.OutboxEvent) error {
		calls++
		if e.ID != id || e.Attempts != 0 {
			t.Fatal("unexpected event or retry")
		}
		return kerr.MessageTooLarge
	})
	publisher.Poll(ctx)
	publisher.Poll(ctx)
	var stopped bool
	err := testPool.QueryRow(ctx, "SELECT attempts=1 AND next_attempt_at='infinity' AND last_error IS NOT NULL AND published_at IS NULL FROM outbox_events WHERE id=$1", id).Scan(&stopped)
	if err != nil || calls != 1 || !stopped {
		t.Fatalf("calls=%d stopped=%t err=%v", calls, stopped, err)
	}
}
