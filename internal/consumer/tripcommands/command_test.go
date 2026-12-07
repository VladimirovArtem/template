package tripcommands

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	"github.com/VladimirovArtem/template/internal/model"
)

const (
	latitudeField   = "latitude"
	longitudeField  = "longitude"
	startPointField = "start_point"
	endPointField   = "end_point"
	priceField      = "price"
	issuedAtField   = "issued_at"
)

func commandBody(id uuid.UUID, input model.CreateTripInput) map[string]any {
	return map[string]any{
		"command_id": id.String(), "user_id": input.UserID.String(), "driver_id": input.DriverID.String(),
		startPointField: map[string]any{latitudeField: input.StartPoint.Latitude, longitudeField: input.StartPoint.Longitude},
		endPointField:   map[string]any{latitudeField: input.EndPoint.Latitude, longitudeField: input.EndPoint.Longitude},
		priceField:      input.Price, issuedAtField: "2026-12-06T15:00:00+03:00",
	}
}

func encodeCommand(t *testing.T, fields map[string]any) []byte {
	t.Helper()
	data, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestDecodeCommand(t *testing.T) {
	id := uuid.New()
	input := model.CreateTripInput{
		UserID: uuid.New(), DriverID: uuid.New(), EndPoint: trip.Coordinates{Latitude: -90, Longitude: 180}, Price: 9007199254740993,
	}
	for _, tt := range []struct {
		name  string
		field string
		value any
	}{
		{"missing command UUID", "command_id", nil},
		{"driver UUID syntax", "driver_id", "not-a-uuid"},
		{"zero user UUID", "user_id", uuid.Nil.String()},
		{"missing point", startPointField, nil},
		{"invalid point", endPointField, map[string]float64{latitudeField: 91, longitudeField: 0}},
		{"missing latitude", startPointField, map[string]float64{longitudeField: 0}},
		{"missing longitude", endPointField, map[string]float64{latitudeField: 0}},
		{"missing price", priceField, nil},
		{"fractional price", priceField, 1.5},
		{"overflowing price", priceField, json.Number("9223372036854775808")},
		{"quoted price", priceField, "100"},
		{"missing timestamp", issuedAtField, nil},
		{"invalid timestamp", issuedAtField, "2026-12-06"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fields := commandBody(id, input)
			fields[tt.field] = tt.value
			if _, _, err := decodeCommand(encodeCommand(t, fields)); !errors.Is(err, trip.ErrInvalidInput) {
				t.Fatalf("decode error = %v, want invalid input", err)
			}
		})
	}
	fields := commandBody(id, input)
	fields["extra_field"] = []bool{false, true}
	fields["START_POINT"] = nil
	if gotID, got, err := decodeCommand(encodeCommand(t, fields)); err != nil || gotID != id || got != input {
		t.Fatalf("decoded command = %v %+v, error=%v", gotID, got, err)
	}
}
