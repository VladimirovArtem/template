package addposition

import (
	"context"

	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	"github.com/VladimirovArtem/template/internal/grpc/trip/contract"
	"github.com/VladimirovArtem/template/internal/grpc/trip/convert"
	"github.com/VladimirovArtem/template/internal/model"
)

type Handler struct {
	usecase contract.AddPosition
}

func New(usecase contract.AddPosition) *Handler {
	return &Handler{usecase: usecase}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	id, err := convert.ParseUUID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, err
	}

	coordinates, err := convert.CoordinatesFromProto(req.GetCoordinates(), "coordinates")
	if err != nil {
		return nil, err
	}

	at, err := convert.RecordedAtFromProto(req.GetRecordedAt())
	if err != nil {
		return nil, err
	}

	saved, err := h.usecase.Execute(ctx, model.CreatePositionInput{
		TripID:      id,
		Coordinates: coordinates,
		RecordedAt:  at,
	})
	if err != nil {
		return nil, err
	}

	return convert.PositionToProto(saved), nil
}
