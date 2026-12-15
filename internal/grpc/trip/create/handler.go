package create

import (
	"context"

	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	"github.com/VladimirovArtem/template/internal/grpc/trip/contract"
	"github.com/VladimirovArtem/template/internal/grpc/trip/convert"
	"github.com/VladimirovArtem/template/internal/model"
)

type Handler struct {
	usecase contract.CreateTrip
}

func New(usecase contract.CreateTrip) *Handler {
	return &Handler{usecase: usecase}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	userID, err := convert.ParseUUID(req.GetUserId(), "user_id")
	if err != nil {
		return nil, err
	}

	driverID, err := convert.ParseUUID(req.GetDriverId(), "driver_id")
	if err != nil {
		return nil, err
	}

	start, err := convert.CoordinatesFromProto(req.GetStartPoint(), "start_point")
	if err != nil {
		return nil, err
	}

	end, err := convert.CoordinatesFromProto(req.GetEndPoint(), "end_point")
	if err != nil {
		return nil, err
	}

	created, err := h.usecase.Execute(ctx, model.CreateTripInput{
		UserID:     userID,
		DriverID:   driverID,
		StartPoint: start,
		EndPoint:   end,
		Price:      req.GetPrice(),
	})
	if err != nil {
		return nil, err
	}

	return convert.TripToProto(created), nil
}
