package convert_test

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	"github.com/VladimirovArtem/template/internal/grpc/trip/convert"
)

func TestTimeFromProto(t *testing.T) {
	regular := time.Date(2026, 12, 6, 12, 0, 0, 123, time.FixedZone("MSK", 3*60*60))

	tests := []struct {
		name  string
		stamp *timestamppb.Timestamp
		want  time.Time
	}{
		{"missing", nil, time.Time{}},
		{"zero Go time", timestamppb.New(time.Time{}), time.Time{}},
		{"epoch", &timestamppb.Timestamp{}, time.Unix(0, 0)},
		{"nanoseconds and timezone", timestamppb.New(regular), regular},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := convert.RecordedAtFromProto(tt.stamp)

			require.NoError(t, err)
			assert.Equal(t, tt.want.UTC(), got)
			assert.Same(t, time.UTC, got.Location())
		})
	}
}

func TestTimeToProto(t *testing.T) {
	zero := time.Time{}
	got := convert.TripToProto(trip.Trip{LastPositionAt: &zero})

	assert.Nil(t, got.GetStartedAt())
	assert.Nil(t, got.GetFinishedAt())
	assert.Nil(t, got.GetLastPositionAt())
	assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED, got.GetStatus())
	assert.Nil(t, convert.PositionToProto(trip.Position{}).GetRecordedAt())

	epoch := time.Unix(0, 0).UTC()
	stamp := convert.PositionToProto(trip.Position{RecordedAt: epoch}).GetRecordedAt()

	require.NotNil(t, stamp)
	assert.Equal(t, epoch, stamp.AsTime())
}

func TestParseUUID(t *testing.T) {
	id := uuid.MustParse("ae7d1027-acd3-4427-83fe-ba12ebba14f4")

	tests := []struct {
		name  string
		value string
		want  uuid.UUID
	}{
		{"lowercase", id.String(), id},
		{"uppercase", strings.ToUpper(id.String()), id},
		{"zero UUID", uuid.Nil.String(), uuid.Nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := convert.ParseUUID(tt.value, "trip_id")

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseUUIDRejectsInvalidFormat(t *testing.T) {
	id := uuid.New()

	tests := []struct {
		name  string
		value string
	}{
		{"empty", ""},
		{"URN", id.URN()},
		{"braces", "{" + id.String() + "}"},
		{"no hyphens", strings.ReplaceAll(id.String(), "-", "")},
		{"invalid digit", "xe7d1027-acd3-4427-83fe-ba12ebba14f4"},
		{"wrong grouping", "1234567-89ab-cdef-0123-456789abcdef0"},
		{"trailing newline", id.String() + "\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := convert.ParseUUID(tt.value, "trip_id")

			require.ErrorIs(t, err, trip.ErrInvalidInput)

			var invalid *trip.ValidationError
			require.ErrorAs(t, err, &invalid)
			assert.Equal(t, "trip_id", invalid.Field)
		})
	}
}
