package listpositions

import (
	"context"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	"github.com/VladimirovArtem/template/internal/grpc/trip/contract"
	"github.com/VladimirovArtem/template/internal/grpc/trip/convert"
)

type Handler struct {
	usecase contract.ListPositions
}

func New(usecase contract.ListPositions) *Handler {
	return &Handler{usecase: usecase}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	id, err := convert.ParseUUID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, err
	}

	if req.GetFrom() != nil || req.GetTo() != nil || req.GetLimit() != 0 {
		return nil, &trip.ValidationError{Field: "from/to/limit", Reason: "only the full route is supported"}
	}

	positions, err := h.usecase.Execute(ctx, id)
	if err != nil {
		return nil, err
	}

	result := &tripv1.ListPositionsResponse{Positions: make([]*tripv1.Position, 0, len(positions))}
	for _, position := range positions {
		result.Positions = append(result.Positions, convert.PositionToProto(position))
	}

	return result, nil
}
