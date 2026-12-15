package trip_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	"github.com/VladimirovArtem/template/internal/model"
)

type unaryCase struct {
	name     string
	err      error
	wantCode codes.Code
}

func unaryCases() []unaryCase {
	validation := &trip.ValidationError{Field: "price", Reason: "must be non-negative"}
	upstream := status.Error(codes.ResourceExhausted, "private upstream detail")
	wrapped := func(err error) error {
		return fmt.Errorf("private operation: %w", err)
	}

	return []unaryCase{
		{"success", nil, codes.OK},
		{"validation", wrapped(validation), codes.InvalidArgument},
		{"invalid input", wrapped(trip.ErrInvalidInput), codes.InvalidArgument},
		{"not found", wrapped(trip.ErrNotFound), codes.NotFound},
		{"completed", wrapped(trip.ErrCompleted), codes.FailedPrecondition},
		{"driver busy", wrapped(trip.ErrDriverBusy), codes.AlreadyExists},
		{"database timeout", wrapped(context.DeadlineExceeded), codes.Internal},
		{"database cancellation", wrapped(context.Canceled), codes.Internal},
		{"upstream resource exhausted", wrapped(upstream), codes.Internal},
		{"internal", wrapped(errors.New("private database detail")), codes.Internal},
	}
}

func (tt unaryCase) check(t *testing.T, got proto.Message, err error, want proto.Message) {
	t.Helper()

	if tt.wantCode != codes.OK {
		require.Error(t, err)
		assert.Equal(t, tt.wantCode, status.Code(err))
		assert.NotContains(t, err.Error(), "private")
		assert.Nil(t, got)

		return
	}

	require.NoError(t, err)
	assert.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
}

func activeTrip() (trip.Trip, *tripv1.Trip) {
	active := trip.Trip{
		ID:         uuid.New(),
		UserID:     uuid.New(),
		DriverID:   uuid.New(),
		StartPoint: trip.Coordinates{Latitude: 55.75, Longitude: 37.61},
		EndPoint:   trip.Coordinates{Latitude: 59.94, Longitude: 30.31},
		Price:      math.MaxInt64,
		Status:     trip.StatusActive,
		StartedAt:  time.Date(2026, 12, 6, 9, 0, 0, 123456789, time.UTC),
	}

	want := &tripv1.Trip{
		Id:         active.ID.String(),
		UserId:     active.UserID.String(),
		DriverId:   active.DriverID.String(),
		StartPoint: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
		EndPoint:   &tripv1.Coordinates{Latitude: 59.94, Longitude: 30.31},
		Price:      math.MaxInt64,
		Status:     tripv1.TripStatus_TRIP_STATUS_ACTIVE,
		StartedAt:  timestamppb.New(active.StartedAt),
	}

	return active, want
}

func TestCreateTrip(t *testing.T) {
	active, want := activeTrip()
	input := model.CreateTripInput{
		UserID:     active.UserID,
		DriverID:   active.DriverID,
		StartPoint: active.StartPoint,
		EndPoint:   active.EndPoint,
		Price:      active.Price,
	}
	req := &tripv1.CreateTripRequest{
		UserId:     want.UserId,
		DriverId:   want.DriverId,
		StartPoint: want.StartPoint,
		EndPoint:   want.EndPoint,
		Price:      want.Price,
	}

	for _, tt := range unaryCases() {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			f.create.EXPECT().Execute(gomock.Any(), input).Return(active, tt.err)

			got, err := f.client.CreateTrip(f.ctx, req)

			tt.check(t, got, err, want)
		})
	}
}

func TestGetTrip(t *testing.T) {
	active, want := activeTrip()
	req := &tripv1.GetTripRequest{TripId: active.ID.String()}

	for _, tt := range unaryCases() {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			f.get.EXPECT().Execute(gomock.Any(), active.ID).Return(active, tt.err)

			got, err := f.client.GetTrip(f.ctx, req)

			tt.check(t, got, err, want)
		})
	}
}

func TestFinishTrip(t *testing.T) {
	finished, want := activeTrip()
	recordedAt := finished.StartedAt.Add(time.Minute)
	finishedAt := recordedAt.Add(time.Minute)
	finished.Status = trip.StatusCompleted
	finished.LastPositionAt = &recordedAt
	finished.FinishedAt = &finishedAt

	req := &tripv1.FinishTripRequest{TripId: finished.ID.String()}
	want.Status = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	want.LastPositionAt = timestamppb.New(recordedAt)
	want.FinishedAt = timestamppb.New(finishedAt)

	for _, tt := range unaryCases() {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			f.finish.EXPECT().Execute(gomock.Any(), finished.ID).Return(finished, tt.err)

			got, err := f.client.FinishTrip(f.ctx, req)

			tt.check(t, got, err, want)
		})
	}
}

func TestAddPosition(t *testing.T) {
	input := model.CreatePositionInput{
		TripID:      uuid.New(),
		Coordinates: trip.Coordinates{Latitude: 55.75, Longitude: 37.61},
		RecordedAt:  time.Date(2026, 12, 6, 9, 1, 0, 123456789, time.UTC),
	}
	saved := trip.Position{
		ID:          math.MaxInt64,
		TripID:      input.TripID,
		Coordinates: input.Coordinates,
		RecordedAt:  input.RecordedAt,
	}

	req := &tripv1.AddPositionRequest{
		TripId:      input.TripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
		RecordedAt:  timestamppb.New(input.RecordedAt),
	}
	want := &tripv1.Position{
		Id:          saved.ID,
		TripId:      req.TripId,
		Coordinates: req.Coordinates,
		RecordedAt:  req.RecordedAt,
	}

	for _, tt := range unaryCases() {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			f.add.EXPECT().Execute(gomock.Any(), input).Return(saved, tt.err)

			got, err := f.client.AddPosition(f.ctx, req)

			tt.check(t, got, err, want)
		})
	}
}

func TestListPositions(t *testing.T) {
	id := uuid.New()
	first := time.Date(2026, 12, 6, 9, 1, 0, 0, time.UTC)
	second := first.Add(time.Second)
	positions := []trip.Position{
		{ID: 1, TripID: id, Coordinates: trip.Coordinates{Latitude: 55, Longitude: 37}, RecordedAt: first},
		{ID: 2, TripID: id, Coordinates: trip.Coordinates{Latitude: 56, Longitude: 38}, RecordedAt: second},
	}

	req := &tripv1.ListPositionsRequest{TripId: id.String()}
	want := &tripv1.ListPositionsResponse{
		Positions: []*tripv1.Position{
			{
				Id:          1,
				TripId:      id.String(),
				Coordinates: &tripv1.Coordinates{Latitude: 55, Longitude: 37},
				RecordedAt:  timestamppb.New(first),
			},
			{
				Id:          2,
				TripId:      id.String(),
				Coordinates: &tripv1.Coordinates{Latitude: 56, Longitude: 38},
				RecordedAt:  timestamppb.New(second),
			},
		},
	}

	for _, tt := range unaryCases() {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			f.list.EXPECT().Execute(gomock.Any(), id).Return(positions, tt.err)

			got, err := f.client.ListPositions(f.ctx, req)

			tt.check(t, got, err, want)
		})
	}
}

func TestTransportValidation(t *testing.T) {
	id := uuid.New().String()

	t.Run("bad UUID", func(t *testing.T) {
		f := newFixture(t)

		_, err := f.client.GetTrip(f.ctx, &tripv1.GetTripRequest{TripId: "not-a-uuid"})

		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	t.Run("missing finish ID", func(t *testing.T) {
		f := newFixture(t)

		_, err := f.client.FinishTrip(f.ctx, &tripv1.FinishTripRequest{})

		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	t.Run("missing endpoint", func(t *testing.T) {
		f := newFixture(t)
		req := &tripv1.CreateTripRequest{
			UserId:     id,
			DriverId:   id,
			StartPoint: &tripv1.Coordinates{},
		}

		_, err := f.client.CreateTrip(f.ctx, req)

		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	t.Run("missing coordinates", func(t *testing.T) {
		f := newFixture(t)

		_, err := f.client.AddPosition(f.ctx, &tripv1.AddPositionRequest{TripId: id})

		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	t.Run("bad timestamp", func(t *testing.T) {
		f := newFixture(t)
		req := &tripv1.AddPositionRequest{
			TripId:      id,
			Coordinates: &tripv1.Coordinates{},
			RecordedAt:  &timestamppb.Timestamp{Nanos: -1},
		}

		_, err := f.client.AddPosition(f.ctx, req)

		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	})
}

func TestListPositionsRejectsFilters(t *testing.T) {
	id := uuid.New().String()

	tests := []struct {
		name string
		req  *tripv1.ListPositionsRequest
	}{
		{"from", &tripv1.ListPositionsRequest{TripId: id, From: &timestamppb.Timestamp{}}},
		{"to", &tripv1.ListPositionsRequest{TripId: id, To: &timestamppb.Timestamp{}}},
		{"limit", &tripv1.ListPositionsRequest{TripId: id, Limit: 1}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)

			_, err := f.client.ListPositions(f.ctx, tt.req)

			assert.Equal(t, codes.InvalidArgument, status.Code(err))
		})
	}
}

func TestAddPositionLetsUsecaseValidateMissingTime(t *testing.T) {
	f := newFixture(t)
	id := uuid.New()
	input := model.CreatePositionInput{TripID: id}
	validation := &trip.ValidationError{Field: "recorded_at", Reason: "must be set"}
	f.add.EXPECT().Execute(gomock.Any(), input).Return(trip.Position{}, validation)

	_, err := f.client.AddPosition(f.ctx, &tripv1.AddPositionRequest{
		TripId:      id.String(),
		Coordinates: &tripv1.Coordinates{},
	})

	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}
