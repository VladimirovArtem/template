package container

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	grpcserver "github.com/VladimirovArtem/template/internal/grpc"
	tripgrpc "github.com/VladimirovArtem/template/internal/grpc/trip"
	grpcfinish "github.com/VladimirovArtem/template/internal/grpc/trip/finish"
	"github.com/VladimirovArtem/template/internal/http/response"
	httpfinish "github.com/VladimirovArtem/template/internal/http/trip/finish"
	"github.com/VladimirovArtem/template/internal/infra/kafka"
	"github.com/VladimirovArtem/template/internal/infra/telemetry"
	"github.com/VladimirovArtem/template/internal/usecase/trip/finish"
)

func TestFinishSucceedsWhenKafkaUnavailable(t *testing.T) {
	broker, err := kgo.NewClient(kgo.SeedBrokers("broker.invalid:9092"), kgo.Dialer(func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("broker refused connection")
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(broker.Close)
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	publisher, err := kafka.NewPublisher(broker, "trip.events.v1", 50*time.Millisecond, logger,
		tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider())
	if err != nil {
		t.Fatal(err)
	}
	observer, err := telemetry.NewTrips(metricnoop.NewMeterProvider(), logger)
	if err != nil {
		t.Fatal(err)
	}
	for _, transport := range []string{"http", "grpc"} {
		t.Run(transport, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo, tx := NewMockfinishRepository(ctrl), NewMocktxManager(ctrl)
			active := trip.Trip{ID: uuid.New(), Status: trip.StatusActive, StartedAt: time.Now().Add(-time.Hour)}
			expected := active
			at := time.Now().UTC()
			expected.Status, expected.FinishedAt, expected.UpdatedAt = trip.StatusCompleted, &at, at
			tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
				return fn(ctx)
			})
			repo.EXPECT().Get(gomock.Any(), active.ID).Return(active, nil)
			repo.EXPECT().Finish(gomock.Any(), expected).Return(expected, nil)
			repo.EXPECT().AddHistory(gomock.Any(), gomock.Any()).Return(nil)
			usecase := finish.New(repo, tx, func() time.Time { return at }, observer, publisher, nil)
			if transport == "grpc" {
				checkGRPCFinish(t, usecase, active.ID)
				return
			}
			recorder := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/v1/trips/"+active.ID.String()+"/finish", nil)
			httpfinish.New(usecase, response.New(logger)).Handle(recorder, req, active.ID)
			if recorder.Code != http.StatusOK {
				t.Fatalf("HTTP finish status = %d, want 200", recorder.Code)
			}
		})
	}
	if strings.Count(logs.String(), "trip event publish failed") != 2 || strings.Count(logs.String(), "\"level\":\"ERROR\"") != 2 {
		t.Fatalf("expected one publish error per finish request: %s", &logs)
	}
}

func checkGRPCFinish(t *testing.T, usecase *finish.Usecase, id uuid.UUID) {
	t.Helper()
	server, _, err := grpcserver.New(t.Context(), &tripgrpc.Service{Finish: grpcfinish.New(usecase)}, slog.New(slog.NewJSONHandler(io.Discard, nil)),
		tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider())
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
	defer cancel()
	got, err := tripv1.NewTripServiceClient(conn).FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id.String()})
	if err != nil || got.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED || got.GetId() != id.String() {
		t.Fatalf("gRPC finish = %v, error = %v", got, err)
	}
}
