package finish

import (
	"context"

	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	"github.com/VladimirovArtem/template/internal/grpc/trip/contract"
	"github.com/VladimirovArtem/template/internal/grpc/trip/convert"
)

type Handler struct {
	usecase contract.TripByID
}

func New(usecase contract.TripByID) *Handler {
	return &Handler{usecase: usecase}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	id, err := convert.ParseUUID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, err
	}

	finished, err := h.usecase.Execute(ctx, id)
	if err != nil {
		return nil, err
	}

	return convert.TripToProto(finished), nil
}
