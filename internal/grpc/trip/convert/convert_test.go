package convert_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	"github.com/VladimirovArtem/template/internal/grpc/trip/convert"
)

func TestTimeFromProto(t *testing.T) {
	regular := time.Date(2026, 12, 6, 12, 0, 0, 123, time.FixedZone("MSK", 3*60*60))
	for _, tt := range []struct {
		name  string
		stamp *timestamppb.Timestamp
		want  time.Time
	}{
		{"missing", nil, time.Time{}},
		{"zero Go time", timestamppb.New(time.Time{}), time.Time{}},
		{"epoch", &timestamppb.Timestamp{}, time.Unix(0, 0)},
		{"nanoseconds and timezone", timestamppb.New(regular), regular},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := convert.RecordedAtFromProto(tt.stamp)
			if err != nil || !got.Equal(tt.want) || got.Location() != time.UTC {
				t.Fatalf("time = %v, error = %v, want %v in UTC", got, err, tt.want)
			}
		})
	}
}

func TestTimeToProto(t *testing.T) {
	epoch, zero := time.Unix(0, 0), time.Time{}
	got := convert.TripToProto(trip.Trip{LastPositionAt: &zero})
	if got.GetStartedAt() != nil || got.GetFinishedAt() != nil || got.GetLastPositionAt() != nil {
		t.Fatalf("absent or zero times should be unset: %v", got)
	}
	if got.GetStatus() != tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED {
		t.Fatalf("empty status = %v", got.GetStatus())
	}
	if got := convert.PositionToProto(trip.Position{}).GetRecordedAt(); got != nil {
		t.Fatalf("zero position time = %v", got)
	}
	gotEpoch := convert.PositionToProto(trip.Position{RecordedAt: epoch}).GetRecordedAt()
	if gotEpoch == nil || !gotEpoch.AsTime().Equal(epoch) {
		t.Fatalf("epoch timestamp = %v", gotEpoch)
	}
}

func TestParseUUID(t *testing.T) {
	id := uuid.New()
	for _, input := range []string{"", id.URN(), "11111111111141118111111111111111", "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"} {
		if _, err := convert.ParseUUID(input, "trip_id"); !errors.Is(err, trip.ErrInvalidInput) {
			t.Errorf("ParseUUID(%q) error = %v, want validation error", input, err)
		}
	}
	for _, want := range []uuid.UUID{id, uuid.Nil} {
		if got, err := convert.ParseUUID(want.String(), "trip_id"); got != want || err != nil {
			t.Errorf("ParseUUID(%q) = %s, %v", want, got, err)
		}
	}
}
