-- +goose Up
ALTER TABLE outbox_events ADD COLUMN sequence_no BIGINT GENERATED ALWAYS AS IDENTITY;

CREATE INDEX outbox_events_aggregate_pending_idx
    ON outbox_events (aggregate_type, aggregate_id, created_at, sequence_no)
    WHERE published_at IS NULL;

-- Older publishers parked non-timeout dial failures indefinitely.
UPDATE outbox_events SET next_attempt_at = now()
WHERE published_at IS NULL AND next_attempt_at = 'infinity' AND last_error = 'connection_error';

-- +goose Down
DROP INDEX outbox_events_aggregate_pending_idx;
ALTER TABLE outbox_events DROP COLUMN sequence_no;
