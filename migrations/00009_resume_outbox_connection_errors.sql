-- +goose Up
-- Version 8 could still park connection failures caused by local resource exhaustion.
UPDATE outbox_events SET next_attempt_at = now()
WHERE published_at IS NULL AND next_attempt_at = 'infinity' AND last_error = 'connection_error';

-- +goose Down
-- Do not disable delivery again or undo acknowledgments received since the upgrade.
SELECT 1;
