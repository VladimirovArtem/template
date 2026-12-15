package tripcommands

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	"github.com/VladimirovArtem/template/internal/model"
	"github.com/VladimirovArtem/template/internal/validation"
)

func decodeCommand(data []byte) (uuid.UUID, model.CreateTripInput, error) {
	var (
		input model.CreateTripInput
		body  map[string]json.RawMessage
	)

	if err := json.Unmarshal(data, &body); err != nil || body == nil {
		return uuid.Nil, input, &trip.ValidationError{Field: "body", Reason: "must be a JSON object"}
	}

	var id uuid.UUID
	for _, field := range []struct {
		name string
		dest *uuid.UUID
	}{
		{"command_id", &id},
		{"user_id", &input.UserID},
		{"driver_id", &input.DriverID},
	} {
		value, err := required[string](body, field.name)
		if err != nil {
			return uuid.Nil, input, err
		}

		parsed, ok := validation.ParseUUID(value)
		if !ok || parsed == uuid.Nil {
			return uuid.Nil, input, &trip.ValidationError{Field: field.name, Reason: "must be a non-zero UUID in hyphenated form"}
		}

		*field.dest = parsed
	}

	var err error
	input.StartPoint, err = coordinates(body, "start_point")
	if err != nil {
		return uuid.Nil, input, err
	}

	input.EndPoint, err = coordinates(body, "end_point")
	if err != nil {
		return uuid.Nil, input, err
	}

	input.Price, err = required[int64](body, "price")
	if err != nil {
		return uuid.Nil, input, err
	}

	issuedAt, err := required[string](body, "issued_at")
	if err != nil {
		return uuid.Nil, input, err
	}
	if _, err := time.Parse(time.RFC3339, issuedAt); err != nil {
		return uuid.Nil, input, &trip.ValidationError{Field: "issued_at", Reason: "must be an RFC 3339 timestamp"}
	}

	return id, input, nil
}

func coordinates(body map[string]json.RawMessage, field string) (trip.Coordinates, error) {
	point, err := required[map[string]json.RawMessage](body, field)
	if err != nil {
		return trip.Coordinates{}, err
	}

	lat, err := required[float64](point, "latitude")
	if err != nil {
		return trip.Coordinates{}, &trip.ValidationError{Field: field + ".latitude", Reason: "must be a number"}
	}

	lon, err := required[float64](point, "longitude")
	if err != nil {
		return trip.Coordinates{}, &trip.ValidationError{Field: field + ".longitude", Reason: "must be a number"}
	}

	decoded := trip.Coordinates{Latitude: lat, Longitude: lon}

	return decoded, decoded.Validate(field)
}

func required[T any](body map[string]json.RawMessage, field string) (T, error) {
	var value *T
	if raw, ok := body[field]; ok {
		if err := json.Unmarshal(raw, &value); err == nil && value != nil {
			return *value, nil
		}
	}

	var zero T

	return zero, &trip.ValidationError{Field: field, Reason: "missing or invalid value"}
}
