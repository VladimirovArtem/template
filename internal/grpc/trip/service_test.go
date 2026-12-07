package trip_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	grpcserver "github.com/VladimirovArtem/template/internal/grpc"
	tripgrpc "github.com/VladimirovArtem/template/internal/grpc/trip"
	"github.com/VladimirovArtem/template/internal/grpc/trip/addposition"
	"github.com/VladimirovArtem/template/internal/grpc/trip/create"
	"github.com/VladimirovArtem/template/internal/grpc/trip/finish"
	"github.com/VladimirovArtem/template/internal/grpc/trip/get"
	"github.com/VladimirovArtem/template/internal/grpc/trip/listpositions"
	"github.com/VladimirovArtem/template/internal/model"
)

type fixture struct {
	ctx    context.Context
	conn   *grpc.ClientConn
	create *MockCreateTrip
	get    *MockTripByID
	finish *MockTripByID
	add    *MockAddPosition
	list   *MockListPositions
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	return startRPC(t, logger, tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider())
}

func startRPC(t *testing.T, logger *slog.Logger, traces trace.TracerProvider, meters metric.MeterProvider) fixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	f := fixture{
		create: NewMockCreateTrip(ctrl), get: NewMockTripByID(ctrl), finish: NewMockTripByID(ctrl),
		add: NewMockAddPosition(ctrl), list: NewMockListPositions(ctrl),
	}
	server, _, err := grpcserver.New(t.Context(), &tripgrpc.Service{
		Create: create.New(f.create), Get: get.New(f.get), Finish: finish.New(f.finish),
		Add: addposition.New(f.add), List: listpositions.New(f.list),
	}, logger, traces, meters)
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1 << 20)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///bufconn", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	f.ctx, f.conn = ctx, conn
	return f
}

func TestUnaryMethods(t *testing.T) {
	f := newFixture(t)
	id, userID, driverID := uuid.New(), uuid.New(), uuid.New()
	startedAt := time.Date(2026, 12, 6, 9, 0, 0, 123456789, time.UTC)
	recordedAt, finishedAt := startedAt.Add(time.Minute), startedAt.Add(2*time.Minute)
	start := &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61}
	end := &tripv1.Coordinates{Latitude: 59.94, Longitude: 30.31}
	createInput := model.CreateTripInput{
		UserID: userID, DriverID: driverID, Price: 1 << 34,
		StartPoint: trip.Coordinates{Latitude: 55.75, Longitude: 37.61},
		EndPoint:   trip.Coordinates{Latitude: 59.94, Longitude: 30.31},
	}
	active := trip.Trip{
		ID: id, UserID: userID, DriverID: driverID, Price: createInput.Price,
		StartPoint: createInput.StartPoint, EndPoint: createInput.EndPoint,
		Status: trip.StatusActive, StartedAt: startedAt,
	}
	finished := active
	finished.Status, finished.LastPositionAt, finished.FinishedAt = trip.StatusCompleted, &recordedAt, &finishedAt
	wantActive := &tripv1.Trip{
		Id: id.String(), UserId: userID.String(), DriverId: driverID.String(), Price: createInput.Price,
		StartPoint: start, EndPoint: end, Status: tripv1.TripStatus_TRIP_STATUS_ACTIVE, StartedAt: timestamppb.New(startedAt),
	}
	wantFinished := proto.CloneOf(wantActive)
	wantFinished.Status = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	wantFinished.LastPositionAt, wantFinished.FinishedAt = timestamppb.New(recordedAt), timestamppb.New(finishedAt)
	position := trip.Position{ID: 1 << 35, TripID: id, Coordinates: createInput.StartPoint, RecordedAt: recordedAt}
	nextPosition := position
	nextPosition.ID++
	nextPosition.RecordedAt = recordedAt.Add(time.Second)
	wantPosition := &tripv1.Position{Id: position.ID, TripId: id.String(), Coordinates: start, RecordedAt: timestamppb.New(recordedAt)}
	wantNextPosition := proto.CloneOf(wantPosition)
	wantNextPosition.Id, wantNextPosition.RecordedAt = nextPosition.ID, timestamppb.New(nextPosition.RecordedAt)

	cases := []struct {
		method   string
		request  proto.Message
		response proto.Message
		want     proto.Message
		expect   func(error)
	}{
		{
			tripv1.TripService_CreateTrip_FullMethodName,
			&tripv1.CreateTripRequest{UserId: userID.String(), DriverId: driverID.String(), StartPoint: start, EndPoint: end, Price: createInput.Price},
			&tripv1.Trip{}, wantActive,
			func(err error) { f.create.EXPECT().Execute(gomock.Any(), createInput).Return(active, err) },
		},
		{
			tripv1.TripService_GetTrip_FullMethodName, &tripv1.GetTripRequest{TripId: id.String()}, &tripv1.Trip{}, wantActive,
			func(err error) { f.get.EXPECT().Execute(gomock.Any(), id).Return(active, err) },
		},
		{
			tripv1.TripService_FinishTrip_FullMethodName, &tripv1.FinishTripRequest{TripId: id.String()}, &tripv1.Trip{}, wantFinished,
			func(err error) { f.finish.EXPECT().Execute(gomock.Any(), id).Return(finished, err) },
		},
		{
			tripv1.TripService_AddPosition_FullMethodName,
			&tripv1.AddPositionRequest{TripId: id.String(), Coordinates: start, RecordedAt: timestamppb.New(recordedAt)},
			&tripv1.Position{}, wantPosition,
			func(err error) {
				f.add.EXPECT().Execute(gomock.Any(), model.CreatePositionInput{
					TripID: id, Coordinates: position.Coordinates, RecordedAt: recordedAt,
				}).Return(position, err)
			},
		},
		{
			tripv1.TripService_ListPositions_FullMethodName, &tripv1.ListPositionsRequest{TripId: id.String()},
			&tripv1.ListPositionsResponse{}, &tripv1.ListPositionsResponse{Positions: []*tripv1.Position{wantPosition, wantNextPosition}},
			func(err error) {
				f.list.EXPECT().Execute(gomock.Any(), id).Return([]trip.Position{position, nextPosition}, err)
			},
		},
	}
	for _, tt := range cases {
		_, method, _ := strings.Cut(strings.TrimPrefix(tt.method, "/"), "/")
		t.Run(method, func(t *testing.T) {
			t.Run("success", func(t *testing.T) {
				tt.expect(nil)
				if err := f.conn.Invoke(f.ctx, tt.method, tt.request, tt.response); err != nil {
					t.Fatal(err)
				}
				if !proto.Equal(tt.response, tt.want) {
					t.Fatalf("response = %v, want %v", tt.response, tt.want)
				}
			})
			checkErrorMapping(t, func(err error) error {
				tt.expect(err)
				return f.conn.Invoke(f.ctx, tt.method, tt.request, tt.response)
			})
		})
	}
}

func checkErrorMapping(t *testing.T, call func(error) error) {
	t.Helper()
	for _, tt := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"validation", &trip.ValidationError{Field: "price", Reason: "must be non-negative"}, codes.InvalidArgument},
		{"invalid input", trip.ErrInvalidInput, codes.InvalidArgument},
		{"not found", trip.ErrNotFound, codes.NotFound},
		{"completed", trip.ErrCompleted, codes.FailedPrecondition},
		{"driver busy", trip.ErrDriverBusy, codes.AlreadyExists},
		{"database timeout", context.DeadlineExceeded, codes.Internal},
		{"database cancellation", context.Canceled, codes.Internal},
		{"upstream resource exhausted", status.Error(codes.ResourceExhausted, "private upstream detail"), codes.Internal},
		{"internal", errors.New("private database detail"), codes.Internal},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := call(fmt.Errorf("private operation: %w", tt.err))
			if status.Code(err) != tt.code || strings.Contains(err.Error(), "private") {
				t.Fatalf("status = %v, want %s without internal details", err, tt.code)
			}
		})
	}
}

func TestTransportValidation(t *testing.T) {
	f := newFixture(t)
	id := uuid.New().String()
	for _, tt := range []struct {
		name    string
		method  string
		request proto.Message
	}{
		{"bad UUID", tripv1.TripService_GetTrip_FullMethodName, &tripv1.GetTripRequest{TripId: "not-a-uuid"}},
		{"missing finish ID", tripv1.TripService_FinishTrip_FullMethodName, &tripv1.FinishTripRequest{}},
		{"missing endpoint", tripv1.TripService_CreateTrip_FullMethodName, &tripv1.CreateTripRequest{
			UserId: id, DriverId: id, StartPoint: &tripv1.Coordinates{},
		}},
		{"missing coordinates", tripv1.TripService_AddPosition_FullMethodName, &tripv1.AddPositionRequest{TripId: id}},
		{"bad timestamp", tripv1.TripService_AddPosition_FullMethodName, &tripv1.AddPositionRequest{
			TripId: id, Coordinates: &tripv1.Coordinates{}, RecordedAt: &timestamppb.Timestamp{Nanos: -1},
		}},
		{"from", tripv1.TripService_ListPositions_FullMethodName, &tripv1.ListPositionsRequest{TripId: id, From: &timestamppb.Timestamp{}}},
		{"to", tripv1.TripService_ListPositions_FullMethodName, &tripv1.ListPositionsRequest{TripId: id, To: &timestamppb.Timestamp{}}},
		{"limit", tripv1.TripService_ListPositions_FullMethodName, &tripv1.ListPositionsRequest{TripId: id, Limit: 1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := f.conn.Invoke(f.ctx, tt.method, tt.request, &emptypb.Empty{})
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("status = %v, want INVALID_ARGUMENT", err)
			}
		})
	}
}

func TestAddPositionLetsUsecaseValidateMissingTime(t *testing.T) {
	f := newFixture(t)
	id := uuid.New()
	f.add.EXPECT().Execute(gomock.Any(), model.CreatePositionInput{TripID: id}).
		Return(trip.Position{}, &trip.ValidationError{Field: "recorded_at", Reason: "must be set"})
	_, err := tripv1.NewTripServiceClient(f.conn).AddPosition(f.ctx, &tripv1.AddPositionRequest{
		TripId: id.String(), Coordinates: &tripv1.Coordinates{},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("status = %v, want INVALID_ARGUMENT", err)
	}
}
