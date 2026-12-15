package convert

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	"github.com/VladimirovArtem/template/internal/validation"
)

func ParseUUID(value, field string) (uuid.UUID, error) {
	id, ok := validation.ParseUUID(value)
	if !ok {
		return uuid.Nil, &trip.ValidationError{Field: field, Reason: "must be a UUID in hyphenated form"}
	}

	return id, nil
}

func CoordinatesFromProto(point *tripv1.Coordinates, field string) (trip.Coordinates, error) {
	if point == nil {
		return trip.Coordinates{}, &trip.ValidationError{Field: field, Reason: "must be set"}
	}

	return trip.Coordinates{Latitude: point.GetLatitude(), Longitude: point.GetLongitude()}, nil
}

func RecordedAtFromProto(stamp *timestamppb.Timestamp) (time.Time, error) {
	if stamp == nil {
		return time.Time{}, nil
	}
	if err := stamp.CheckValid(); err != nil {
		return time.Time{}, &trip.ValidationError{Field: "recorded_at", Reason: "must be a valid Timestamp"}
	}

	return stamp.AsTime(), nil
}

func TripToProto(value trip.Trip) *tripv1.Trip {
	return &tripv1.Trip{
		Id:             value.ID.String(),
		UserId:         value.UserID.String(),
		DriverId:       value.DriverID.String(),
		StartPoint:     coordinatesToProto(value.StartPoint),
		EndPoint:       coordinatesToProto(value.EndPoint),
		Price:          value.Price,
		Status:         statusToProto(value.Status),
		StartedAt:      timeToProto(value.StartedAt),
		FinishedAt:     optionalTimeToProto(value.FinishedAt),
		LastPositionAt: optionalTimeToProto(value.LastPositionAt),
	}
}

func PositionToProto(value trip.Position) *tripv1.Position {
	return &tripv1.Position{
		Id:          value.ID,
		TripId:      value.TripID.String(),
		Coordinates: coordinatesToProto(value.Coordinates),
		RecordedAt:  timeToProto(value.RecordedAt),
	}
}

func coordinatesToProto(point trip.Coordinates) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: point.Latitude, Longitude: point.Longitude}
}

func statusToProto(status trip.Status) tripv1.TripStatus {
	switch status {
	case trip.StatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case trip.StatusCompleted:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}
}

func timeToProto(at time.Time) *timestamppb.Timestamp {
	if at.IsZero() {
		return nil
	}

	return timestamppb.New(at)
}

func optionalTimeToProto(at *time.Time) *timestamppb.Timestamp {
	if at == nil {
		return nil
	}

	return timeToProto(*at)
}
