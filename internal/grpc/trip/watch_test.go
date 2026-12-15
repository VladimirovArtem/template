package trip_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"runtime/pprof"
	"testing"
	"time"

	"github.com/google/uuid"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	grpcserver "github.com/VladimirovArtem/template/internal/grpc"
	tripgrpc "github.com/VladimirovArtem/template/internal/grpc/trip"
	"github.com/VladimirovArtem/template/internal/grpc/trip/watchpositions"
	"github.com/VladimirovArtem/template/internal/positionstream"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestWatchTripPositionsBroadcastAndFinish(t *testing.T) {
	f := newWatchFixture(t)
	id := uuid.New()
	f.get.EXPECT().Execute(gomock.Any(), id).Return(trip.Trip{ID: id, Status: trip.StatusActive}, nil).Times(2)
	point := trip.Position{
		ID: 42, TripID: id, RecordedAt: time.Date(2026, 12, 6, 9, 0, 0, 123456000, time.UTC),
		Coordinates: trip.Coordinates{Latitude: 55.75, Longitude: 37.61},
	}
	f.registry.Publish(point)
	first, second := f.open(t, f.ctx, id), f.open(t, f.ctx, id)
	point.ID++
	f.registry.Publish(point)

	for _, stream := range []tripv1.TripService_WatchTripPositionsClient{first, second} {
		got, err := stream.Recv()
		want := &tripv1.Position{
			Id: point.ID, TripId: id.String(), RecordedAt: timestamppb.New(point.RecordedAt),
			Coordinates: &tripv1.Coordinates{Latitude: point.Coordinates.Latitude, Longitude: point.Coordinates.Longitude},
		}
		if err != nil || !proto.Equal(got, want) {
			t.Fatalf("Recv() = %v, %v, want %v", got, err, want)
		}
	}
	f.registry.CloseTrip(id)

	for _, stream := range []tripv1.TripService_WatchTripPositionsClient{first, second} {
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("finished stream: %v, want EOF", err)
		}
	}
}

func TestWatchTripPositionsStatuses(t *testing.T) {
	f := newWatchFixture(t)
	for _, tt := range []struct {
		name string
		id   string
		code codes.Code
	}{
		{name: "invalid UUID", id: "invalid", code: codes.InvalidArgument},
		{name: "zero UUID", id: uuid.Nil.String(), code: codes.InvalidArgument},
		{name: "missing trip", id: uuid.NewString(), code: codes.NotFound},
		{name: "finished trip", id: uuid.NewString(), code: codes.FailedPrecondition},
	} {
		t.Run(tt.name, func(t *testing.T) {
			switch tt.code {
			case codes.NotFound:
				f.get.EXPECT().Execute(gomock.Any(), uuid.MustParse(tt.id)).
					Return(trip.Trip{}, fmt.Errorf("read trip: %w", trip.ErrNotFound))
			case codes.FailedPrecondition:
				f.get.EXPECT().Execute(gomock.Any(), uuid.MustParse(tt.id)).
					Return(trip.Trip{Status: trip.StatusCompleted}, nil)
			}
			stream, err := f.client.WatchTripPositions(f.ctx, &tripv1.WatchTripPositionsRequest{TripId: tt.id})
			if err == nil {
				_, err = stream.Recv()
			}
			if status.Code(err) != tt.code {
				t.Fatalf("WatchTripPositions() = %v, want %s", err, tt.code)
			}
		})
	}
}

func TestWatchTripPositionsDrainsBufferOnFinish(t *testing.T) {
	f := newWatchFixture(t)
	id := uuid.New()
	reading, readDone := make(chan struct{}), make(chan struct{})
	f.get.EXPECT().Execute(gomock.Any(), id).DoAndReturn(func(ctx context.Context, _ uuid.UUID) (trip.Trip, error) {
		close(reading)

		select {
		case <-readDone:
			return trip.Trip{ID: id, Status: trip.StatusActive}, nil
		case <-ctx.Done():
			return trip.Trip{}, ctx.Err()
		}
	})
	stream, err := f.client.WatchTripPositions(f.ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	awaitWatch(t, f.ctx, reading)
	// Hold the trip read until finish has closed a subscription with one queued point.
	point := trip.Position{ID: 42, TripID: id}
	f.registry.Publish(point)
	f.registry.CloseTrip(id)
	close(readDone)
	got, err := stream.Recv()
	if err != nil || got.GetId() != point.ID || got.GetTripId() != id.String() {
		t.Fatalf("buffered position: %v, %v", got, err)
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("finished stream: %v, want EOF", err)
	}
}

func TestWatchTripPositionsClientCancellation(t *testing.T) {
	f := newWatchFixture(t)
	id := uuid.New()
	f.get.EXPECT().Execute(gomock.Any(), id).Return(trip.Trip{ID: id, Status: trip.StatusActive}, nil)
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	stream := f.open(t, ctx, id)
	cancel()
	if _, err := stream.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("canceled stream: %v", err)
	}
	if err := awaitWatch(t, f.ctx, f.service.finished); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled handler: %v", err)
	}
}

func TestWatchTripPositionsReleasesBlockedSend(t *testing.T) {
	for _, tt := range []struct {
		name     string
		overflow bool
	}{
		{name: "overflow", overflow: true},
		{name: "finish"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newWatchFixture(t)
			id := uuid.New()
			f.get.EXPECT().Execute(gomock.Any(), id).Return(trip.Trip{ID: id, Status: trip.StatusActive}, nil).Times(2)
			slow := f.open(t, metadata.AppendToOutgoingContext(f.ctx, slowWatchKey, "1"), id)
			fast := f.open(t, f.ctx, id)
			publish := func(positionID int64) {
				t.Helper()
				f.registry.Publish(trip.Position{ID: positionID, TripID: id})
				got, err := fast.Recv()
				if err != nil || got.GetId() != positionID {
					t.Fatalf("fast client got %v, %v, want position %d", got, err, positionID)
				}
			}

			publish(1)
			awaitWatch(t, f.ctx, f.service.sends.started)
			if err := awaitWatch(t, f.ctx, f.service.sends.returned); err != nil {
				t.Fatalf("first Send: %v", err)
			}
			publish(2)
			awaitWatch(t, f.ctx, f.service.sends.started)
			waitForBlockedSend(t, f.ctx, f.service.sends.returned)

			if tt.overflow {
				for n := int64(3); n < 20; n++ {
					publish(n)
				}
			} else {
				f.registry.CloseTrip(id)
			}
			releaseCtx, cancel := context.WithTimeout(f.ctx, time.Second)
			defer cancel()
			if err := awaitWatch(t, releaseCtx, f.service.sends.returned); err == nil {
				t.Fatal("blocked Send succeeded before the slow client read")
			}

			var terminal error
			for terminal == nil {
				_, terminal = slow.Recv()
			}
			if tt.overflow {
				if status.Code(terminal) != codes.ResourceExhausted {
					t.Fatalf("slow stream after overflow: %v", terminal)
				}
				publish(20)

				return
			}
			if !errors.Is(terminal, io.EOF) {
				t.Fatalf("slow stream after finish: %v, want EOF", terminal)
			}
			if _, err := fast.Recv(); !errors.Is(err, io.EOF) {
				t.Fatalf("fast stream after finish: %v, want EOF", err)
			}
		})
	}
}

func waitForBlockedSend(t *testing.T, ctx context.Context, returned <-chan error) {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	for {
		var stacks bytes.Buffer
		if err := pprof.Lookup("goroutine").WriteTo(&stacks, 2); err != nil {
			t.Fatal(err)
		}

		for stack := range bytes.SplitSeq(stacks.Bytes(), []byte("\n\n")) {
			if bytes.Contains(stack, []byte("(*slowWatchStream).Send")) &&
				bytes.Contains(stack, []byte("transport.(*writeQuota).get")) {
				return
			}
		}

		select {
		case err := <-returned:
			t.Fatalf("second Send returned before reaching flow control: %v", err)
		case <-ctx.Done():
			t.Fatal("Send never blocked on gRPC transport flow control")
		case <-ticker.C:
		}
	}
}

const slowWatchKey = "test-slow-watch"

type watchFixture struct {
	ctx      context.Context
	registry *positionstream.Registry
	get      *MockTripByID
	client   tripv1.TripServiceClient
	service  *observedWatchService
}

func newWatchFixture(t *testing.T) watchFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	lookup := NewMockTripByID(gomock.NewController(t))
	registry := positionstream.New()
	t.Cleanup(registry.Close)
	service := &observedWatchService{
		Service:  &tripgrpc.Service{Watch: watchpositions.New(lookup, registry)},
		finished: make(chan error, 8),
		sends:    &observedSends{started: make(chan struct{}, 4), returned: make(chan error, 4)},
	}
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	server, _, err := grpcserver.New(ctx, service, logger, tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider())
	if err != nil {
		t.Fatal(err)
	}

	var listen net.ListenConfig
	listener, err := listen.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})

	const window = 64*1024 - 1
	conn, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStaticConnWindowSize(window), grpc.WithStaticStreamWindowSize(window))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return watchFixture{ctx: ctx, registry: registry, get: lookup, client: tripv1.NewTripServiceClient(conn), service: service}
}

func (f watchFixture) open(t *testing.T, ctx context.Context, id uuid.UUID) tripv1.TripService_WatchTripPositionsClient {
	t.Helper()
	stream, err := f.client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Header(); err != nil {
		t.Fatal(err)
	}

	return stream
}

func awaitWatch[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()

	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatal(ctx.Err())

		var zero T

		return zero
	}
}

type observedWatchService struct {
	*tripgrpc.Service
	finished chan error
	sends    *observedSends
}

func (s *observedWatchService) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer) error {
	if len(metadata.ValueFromIncomingContext(stream.Context(), slowWatchKey)) != 0 {
		stream = &slowWatchStream{TripService_WatchTripPositionsServer: stream, sends: s.sends}
	}
	err := s.Service.WatchTripPositions(req, stream)
	s.finished <- err

	return err
}

type observedSends struct {
	started  chan struct{}
	returned chan error
}

type slowWatchStream struct {
	tripv1.TripService_WatchTripPositionsServer
	sends *observedSends
}

func (s *slowWatchStream) Send(position *tripv1.Position) error {
	// One message exhausts the fixed HTTP/2 window and grpc-go write quota.
	padding := protowire.AppendBytes(protowire.AppendTag(nil, 100, protowire.BytesType), make([]byte, 256*1024))
	position.ProtoReflect().SetUnknown(padding)
	s.sends.started <- struct{}{}
	err := s.TripService_WatchTripPositionsServer.Send(position)
	s.sends.returned <- err

	return err
}
