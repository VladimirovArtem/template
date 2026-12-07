package trip

import (
	"context"

	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	"github.com/VladimirovArtem/template/internal/grpc/trip/addposition"
	"github.com/VladimirovArtem/template/internal/grpc/trip/create"
	"github.com/VladimirovArtem/template/internal/grpc/trip/finish"
	"github.com/VladimirovArtem/template/internal/grpc/trip/get"
	"github.com/VladimirovArtem/template/internal/grpc/trip/listpositions"
	"github.com/VladimirovArtem/template/internal/grpc/trip/watchpositions"
)

type Service struct {
	tripv1.UnimplementedTripServiceServer
	Create *create.Handler
	Get    *get.Handler
	Finish *finish.Handler
	Add    *addposition.Handler
	List   *listpositions.Handler
	Watch  *watchpositions.Handler
}

var _ tripv1.TripServiceServer = (*Service)(nil)

func (s *Service) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.Create.Handle(ctx, req)
}

func (s *Service) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.Get.Handle(ctx, req)
}

func (s *Service) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.Finish.Handle(ctx, req)
}

func (s *Service) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.Add.Handle(ctx, req)
}

func (s *Service) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return s.List.Handle(ctx, req)
}

func (s *Service) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer) error {
	return s.Watch.Handle(req, stream)
}
