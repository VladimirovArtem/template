package trip_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	grpcserver "github.com/VladimirovArtem/template/internal/grpc"
	tripgrpc "github.com/VladimirovArtem/template/internal/grpc/trip"
	"github.com/VladimirovArtem/template/internal/grpc/trip/addposition"
	"github.com/VladimirovArtem/template/internal/grpc/trip/create"
	"github.com/VladimirovArtem/template/internal/grpc/trip/finish"
	"github.com/VladimirovArtem/template/internal/grpc/trip/get"
	"github.com/VladimirovArtem/template/internal/grpc/trip/listpositions"
)

type fixture struct {
	ctx    context.Context
	client tripv1.TripServiceClient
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
		create: NewMockCreateTrip(ctrl),
		get:    NewMockTripByID(ctrl),
		finish: NewMockTripByID(ctrl),
		add:    NewMockAddPosition(ctrl),
		list:   NewMockListPositions(ctrl),
	}

	service := &tripgrpc.Service{
		Create: create.New(f.create),
		Get:    get.New(f.get),
		Finish: finish.New(f.finish),
		Add:    addposition.New(f.add),
		List:   listpositions.New(f.list),
	}
	server, stopControlStreams, err := grpcserver.New(t.Context(), service, logger, traces, meters)
	require.NoError(t, err)

	const bufferSize = 1 << 20
	listener := bufconn.Listen(bufferSize)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()

	t.Cleanup(func() {
		stopControlStreams()
		server.Stop()

		if err := <-served; !errors.Is(err, grpc.ErrServerStopped) {
			assert.NoError(t, err)
		}
	})

	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	f.ctx = ctx
	f.client = tripv1.NewTripServiceClient(conn)

	return f
}
