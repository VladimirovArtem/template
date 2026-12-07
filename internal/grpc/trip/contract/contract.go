//go:generate go tool mockgen -source contract.go -destination ../mocks_test.go -package trip_test

package contract

import (
	"context"

	"github.com/google/uuid"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	"github.com/VladimirovArtem/template/internal/model"
)

type CreateTrip interface {
	Execute(context.Context, model.CreateTripInput) (trip.Trip, error)
}

type TripByID interface {
	Execute(context.Context, uuid.UUID) (trip.Trip, error)
}

type AddPosition interface {
	Execute(context.Context, model.CreatePositionInput) (trip.Position, error)
}

type ListPositions interface {
	Execute(context.Context, uuid.UUID) ([]trip.Position, error)
}
