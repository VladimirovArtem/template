package tripcommands

import (
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	"github.com/VladimirovArtem/template/internal/model"
)

const (
	commandIDField  = "command_id"
	latitudeField   = "latitude"
	longitudeField  = "longitude"
	startPointField = "start_point"
	endPointField   = "end_point"
	priceField      = "price"
	issuedAtField   = "issued_at"
)

func commandBody(id uuid.UUID, input model.CreateTripInput) map[string]any {
	return map[string]any{
		commandIDField: id.String(),
		"user_id":      input.UserID.String(),
		"driver_id":    input.DriverID.String(),
		startPointField: map[string]any{
			latitudeField:  input.StartPoint.Latitude,
			longitudeField: input.StartPoint.Longitude,
		},
		endPointField: map[string]any{
			latitudeField:  input.EndPoint.Latitude,
			longitudeField: input.EndPoint.Longitude,
		},
		priceField:    input.Price,
		issuedAtField: "2026-12-06T15:00:00+03:00",
	}
}

func encodeCommand(t *testing.T, fields map[string]any) []byte {
	t.Helper()

	data, err := json.Marshal(fields)
	require.NoError(t, err)

	return data
}

func TestDecodeCommand(t *testing.T) {
	id := uuid.MustParse("ae7d1027-acd3-4427-83fe-ba12ebba14f4")
	want := model.CreateTripInput{
		UserID:   uuid.New(),
		DriverID: uuid.New(),
		EndPoint: trip.Coordinates{Latitude: -90, Longitude: 180},
		Price:    math.MaxInt64,
	}
	fields := commandBody(id, want)
	fields[commandIDField] = strings.ToUpper(id.String())
	fields["extra_field"] = []bool{false, true}
	fields["START_POINT"] = nil

	gotID, got, err := decodeCommand(encodeCommand(t, fields))

	require.NoError(t, err)
	assert.Equal(t, id, gotID)
	assert.Equal(t, want, got)
}

func TestDecodeCommandRejectsInvalidFields(t *testing.T) {
	const priceAboveMaxInt64 = json.Number("9223372036854775808")

	id := uuid.New()
	input := model.CreateTripInput{UserID: uuid.New(), DriverID: uuid.New()}

	tests := []struct {
		name  string
		field string
		value any
	}{
		{"null command UUID", commandIDField, nil},
		{"zero command UUID", commandIDField, uuid.Nil.String()},
		{"command UUID without hyphens", commandIDField, strings.ReplaceAll(id.String(), "-", "")},
		{"command UUID in braces", commandIDField, "{" + id.String() + "}"},
		{"command UUID as URN", commandIDField, id.URN()},
		{"driver UUID syntax", "driver_id", "not-a-uuid"},
		{"zero user UUID", "user_id", uuid.Nil.String()},
		{"null point", startPointField, nil},
		{"invalid point", endPointField, map[string]float64{latitudeField: 91, longitudeField: 0}},
		{"missing latitude", startPointField, map[string]float64{longitudeField: 0}},
		{"missing longitude", endPointField, map[string]float64{latitudeField: 0}},
		{"null price", priceField, nil},
		{"fractional price", priceField, 1.5},
		{"overflowing price", priceField, priceAboveMaxInt64},
		{"quoted price", priceField, "100"},
		{"null timestamp", issuedAtField, nil},
		{"invalid timestamp", issuedAtField, "2026-12-06"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fields := commandBody(id, input)
			fields[tt.field] = tt.value

			_, _, err := decodeCommand(encodeCommand(t, fields))

			assert.ErrorIs(t, err, trip.ErrInvalidInput)
		})
	}
}

func TestDecodeCommandRequiresAllFields(t *testing.T) {
	id := uuid.New()
	input := model.CreateTripInput{UserID: uuid.New(), DriverID: uuid.New()}

	for field := range commandBody(id, input) {
		t.Run(field, func(t *testing.T) {
			fields := commandBody(id, input)
			delete(fields, field)

			_, _, err := decodeCommand(encodeCommand(t, fields))

			assert.ErrorIs(t, err, trip.ErrInvalidInput)
		})
	}
}
