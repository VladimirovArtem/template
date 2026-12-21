package model

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

var ErrPositionRequestObsolete = errors.New("position request no longer needed")

type PositionRequest struct {
	RequestID   uuid.UUID
	TripID      uuid.UUID
	DriverID    uuid.UUID
	ReferenceAt time.Time
}
