package trip

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	"github.com/VladimirovArtem/template/internal/model"
)

func (r *Repository) LatestPositionID(ctx context.Context, id uuid.UUID) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	const query = "SELECT COALESCE(max(id), 0) FROM trip_positions WHERE trip_id = $1"
	var cursor int64
	if err := r.pool.QueryRow(ctx, query, id).Scan(&cursor); err != nil {
		return 0, fmt.Errorf("read latest position ID: %w", err)
	}
	return cursor, nil
}

// PositionChanges reads completion and new points from the same snapshot. Writers
// lock the trip before allocating a position ID, so IDs order commits per trip.
func (r *Repository) PositionChanges(ctx context.Context, cursors []model.PositionCursor, limit int) ([]model.PositionBatch, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	const query = `
		SELECT w.trip_id, t.status IS DISTINCT FROM 'active',
		       coalesce(p.id, 0), coalesce(p.latitude, 0), coalesce(p.longitude, 0),
		       coalesce(p.recorded_at, 'epoch'), coalesce(p.created_at, 'epoch')
		FROM unnest($1::uuid[], $2::bigint[]) AS w(trip_id, after_id)
		LEFT JOIN trips t ON t.id = w.trip_id
		LEFT JOIN LATERAL (
			SELECT id, latitude, longitude, recorded_at, created_at
			FROM trip_positions WHERE trip_id = w.trip_id AND id > w.after_id
			ORDER BY id LIMIT $3
		) p ON true
		ORDER BY w.trip_id, p.id`
	ids := make([]uuid.UUID, len(cursors))
	after := make([]int64, len(cursors))
	for i, cursor := range cursors {
		ids[i], after[i] = cursor.TripID, cursor.After
	}
	rows, err := r.pool.Query(ctx, query, ids, after, limit)
	if err != nil {
		return nil, fmt.Errorf("select position changes: %w", err)
	}
	defer rows.Close()
	batches := make([]model.PositionBatch, 0, len(cursors))
	for rows.Next() {
		var point trip.Position
		var completed bool
		if err := rows.Scan(&point.TripID, &completed, &point.ID, &point.Coordinates.Latitude,
			&point.Coordinates.Longitude, &point.RecordedAt, &point.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan position change: %w", err)
		}
		if len(batches) == 0 || batches[len(batches)-1].TripID != point.TripID {
			batches = append(batches, model.PositionBatch{TripID: point.TripID, Completed: completed})
		}
		if point.ID != 0 {
			batch := &batches[len(batches)-1]
			batch.Positions = append(batch.Positions, point)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read position changes: %w", err)
	}
	return batches, nil
}
