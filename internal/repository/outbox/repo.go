package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/VladimirovArtem/template/internal/infra/postgres/transaction"
	"github.com/VladimirovArtem/template/internal/model"
)

type Repository struct {
	pool    *pgxpool.Pool
	timeout time.Duration
}

func New(pool *pgxpool.Pool, timeout time.Duration) *Repository {
	return &Repository{pool: pool, timeout: timeout}
}

var errNoTransaction = errors.New("outbox operation requires a transaction")

func (r *Repository) InsertEvent(ctx context.Context, e model.OutboxEvent) error {
	return r.write(ctx, `INSERT INTO outbox_events(id,aggregate_type,aggregate_id,event_type,payload)
 VALUES ($1,'trip',$2,$3,$4)`, e.ID, e.AggregateID, e.Type, e.Payload)
}

func (r *Repository) LockNext(ctx context.Context) (model.OutboxEvent, bool, error) {
	var event model.OutboxEvent
	tx, ok := transaction.FromContext(ctx)
	if !ok {
		return event, false, errNoTransaction
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	// A locked or delayed predecessor still blocks its own aggregate.
	err := tx.QueryRow(ctx, `
		SELECT e.id, e.aggregate_id, e.event_type, e.payload, e.attempts
		FROM outbox_events e
		WHERE e.published_at IS NULL AND e.next_attempt_at <= now()
		  AND NOT EXISTS (
		    SELECT 1 FROM outbox_events prev
		    WHERE prev.aggregate_type = e.aggregate_type AND prev.aggregate_id = e.aggregate_id
		      AND prev.published_at IS NULL
		      AND (prev.created_at, prev.sequence_no) < (e.created_at, e.sequence_no)
		  )
		ORDER BY e.next_attempt_at, e.created_at, e.sequence_no
		LIMIT 1 FOR UPDATE OF e SKIP LOCKED`).Scan(
		&event.ID, &event.AggregateID, &event.Type, &event.Payload, &event.Attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return event, false, nil
	}
	if err != nil {
		return event, false, fmt.Errorf("lock outbox event: %w", err)
	}
	return event, true, nil
}

func (r *Repository) Published(ctx context.Context, id uuid.UUID) error {
	return r.write(ctx, `UPDATE outbox_events SET published_at=clock_timestamp(),last_error=NULL
 WHERE id=$1 AND published_at IS NULL`, id)
}

func (r *Repository) Failed(ctx context.Context, id uuid.UUID, reason string, delay time.Duration, permanent bool) error {
	return r.write(ctx, `UPDATE outbox_events SET attempts=attempts+1,last_error=$2,
 next_attempt_at=CASE WHEN $3 THEN 'infinity'::timestamptz ELSE clock_timestamp()+$4::bigint*interval '1 microsecond' END
 WHERE id=$1 AND published_at IS NULL`, id, reason, permanent, delay.Microseconds())
}

func (r *Repository) write(ctx context.Context, query string, args ...any) error {
	tx, ok := transaction.FromContext(ctx)
	if !ok {
		return errNoTransaction
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	tag, err := tx.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("write outbox event: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("outbox: expected one affected row, got %d", tag.RowsAffected())
	}
	return nil
}

func (r *Repository) Pending(ctx context.Context) (int64, float64, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	var count int64
	var age float64
	err := r.pool.QueryRow(ctx, `SELECT count(*),GREATEST(0,EXTRACT(EPOCH FROM now()-min(created_at)))::float8
 FROM outbox_events WHERE published_at IS NULL`).Scan(&count, &age)
	return count, age, err
}
