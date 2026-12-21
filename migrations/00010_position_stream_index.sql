-- +goose NO TRANSACTION

-- +goose Up
CREATE INDEX CONCURRENTLY trip_positions_trip_id_idx ON trip_positions (trip_id, id);

-- +goose Down
DROP INDEX CONCURRENTLY trip_positions_trip_id_idx;
