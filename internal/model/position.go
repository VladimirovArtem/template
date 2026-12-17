package model

import (
	"time"

	"github.com/google/uuid"

	"github.com/VladimirovArtem/template/internal/domain/trip"
)

type CreatePositionInput struct {
	TripID      uuid.UUID
	Coordinates trip.Coordinates
	RecordedAt  time.Time
}

type PositionCursor struct {
	TripID uuid.UUID
	After  int64
}

type PositionBatch struct {
	TripID    uuid.UUID
	Positions []trip.Position
	Completed bool
}
