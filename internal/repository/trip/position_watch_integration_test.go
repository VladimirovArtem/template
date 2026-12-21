//go:build integration

package trip_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	grpcserver "github.com/VladimirovArtem/template/internal/grpc"
	tripgrpc "github.com/VladimirovArtem/template/internal/grpc/trip"
	"github.com/VladimirovArtem/template/internal/grpc/trip/addposition"
	"github.com/VladimirovArtem/template/internal/grpc/trip/convert"
	grpcfinish "github.com/VladimirovArtem/template/internal/grpc/trip/finish"
	"github.com/VladimirovArtem/template/internal/grpc/trip/watchpositions"
	"github.com/VladimirovArtem/template/internal/infra/postgres/transaction"
	"github.com/VladimirovArtem/template/internal/model"
	"github.com/VladimirovArtem/template/internal/positionstream"
	positioncreate "github.com/VladimirovArtem/template/internal/usecase/position/create"
	"github.com/VladimirovArtem/template/internal/usecase/trip/finish"
	"github.com/VladimirovArtem/template/internal/usecase/trip/get"
)

func TestWatchPositionsAcrossReplicas(t *testing.T) {
	ctx := testContext(t)
	repo, tx, created := positionFixture(t)
	local, remote := positionstream.NewShared(repo), positionstream.NewShared(repo)
	defer local.Close()
	defer remote.Close()
	effects := noopPositionEffects{}
	write := func(registry *positionstream.Registry, at time.Time) int64 {
		t.Helper()
		point, err := positioncreate.New(repo, tx, time.Now, effects, effects, registry).Execute(ctx,
			model.CreatePositionInput{TripID: created.ID, RecordedAt: at})
		if err != nil {
			t.Fatal(err)
		}
		return point.ID
	}
	client := startTripWatchClient(t, &tripgrpc.Service{Watch: watchpositions.New(get.New(repo), local)})
	watch := func() tripv1.TripService_WatchTripPositionsClient {
		t.Helper()
		stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: created.ID.String()})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Header(); err != nil {
			t.Fatal(err)
		}
		return stream
	}
	now := time.Now()
	write(remote, now.Add(-time.Hour))
	first := watch()
	a := write(remote, now)
	second := watch()
	b := write(local, now.Add(-time.Minute))
	c := write(remote, now.Add(-time.Second))
	// Force one read to see multiple commits and different subscriber cursors.
	stop := local.Start(ctx, slog.New(slog.DiscardHandler))
	defer stop()
	check := func(stream tripv1.TripService_WatchTripPositionsClient, ids ...int64) {
		t.Helper()
		for _, id := range ids {
			if point, err := stream.Recv(); err != nil || point.GetId() != id {
				t.Fatalf("received %v, %v, want position %d", point, err, id)
			}
		}
	}
	check(first, a, b, c)
	check(second, b, c)
	last := write(remote, now)
	if _, err := finish.New(repo, tx, time.Now, testEvents, testOutbox, remote, nil).Execute(ctx, created.ID); err != nil {
		t.Fatal(err)
	}
	for _, stream := range []tripv1.TripService_WatchTripPositionsClient{first, second} {
		check(stream, last)
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("expected EOF after remote completion, got %v", err)
		}
	}
}

func TestWatchPositionsConcurrentFinish(t *testing.T) {
	for _, name := range []string{"add first", "finish first"} {
		t.Run(name, func(t *testing.T) {
			ctx := testContext(t)
			repo, tx, created := positionFixture(t)
			ordering := &positionCommitPause{
				Manager: tx, Registry: positionstream.New(),
				committed: make(chan struct{}), resume: make(chan struct{}), competing: make(chan struct{}, 1),
			}
			resume := sync.OnceFunc(func() { close(ordering.resume) })
			defer resume()
			effects := noopPositionEffects{}
			saver := positioncreate.New(repo, ordering, time.Now, effects, effects, ordering)
			finisher := finish.New(repo, ordering, time.Now, testEvents, testOutbox, ordering, nil)
			client := startTripWatchClient(t, &tripgrpc.Service{
				Add: addposition.New(saver), Finish: grpcfinish.New(finisher),
				Watch: watchpositions.New(get.New(repo), ordering.Registry),
			})
			id := created.ID.String()
			stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := stream.Header(); err != nil {
				t.Fatal(err)
			}
			add := func() error {
				_, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{
					TripId: id, RecordedAt: timestamppb.Now(),
					Coordinates: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3},
				})
				return err
			}
			complete := func() error {
				_, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id})
				return err
			}
			first, second := add, complete
			wantPoints, wantCode := 1, codes.OK
			if name == "finish first" {
				first, second = complete, add
				wantPoints, wantCode = 0, codes.FailedPrecondition
			}
			firstDone, secondDone := make(chan error, 1), make(chan error, 1)
			go func() { firstDone <- first() }()
			awaitPositionRace(t, ctx, ordering.committed, firstDone)
			// The database exposes the committed route while the buffer update is paused.
			route, err := repo.ListPositions(ctx, created.ID)
			if err != nil || len(route) != wantPoints {
				t.Fatalf("route just after commit: %v, %v, want %d points", route, err, wantPoints)
			}
			go func() { secondDone <- second() }()
			awaitPositionRace(t, ctx, ordering.competing, secondDone)
			resume()
			if err := receivePositionRace(t, ctx, firstDone); err != nil {
				t.Fatalf("first RPC: %v", err)
			}
			if err := receivePositionRace(t, ctx, secondDone); status.Code(err) != wantCode {
				t.Fatalf("second RPC: %v, want %s", err, wantCode)
			}
			for _, point := range route {
				got, err := stream.Recv()
				if want := convert.PositionToProto(point); err != nil || !proto.Equal(got, want) {
					t.Fatalf("received point = %v, %v, want %v", got, err, want)
				}
			}
			if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
				t.Fatalf("finished stream: %v, want EOF", err)
			}
		})
	}
}

type positionCommitPause struct {
	*transaction.Manager
	*positionstream.Registry
	committed chan struct{}
	resume    chan struct{}
	competing chan struct{}
}

func (p *positionCommitPause) Do(ctx context.Context, write func(context.Context) error) error {
	if err := p.Manager.Do(ctx, write); err != nil {
		return err
	}
	select {
	case <-p.committed:
		return nil
	default:
		close(p.committed)
	}
	select {
	case <-p.resume:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *positionCommitPause) LockTrip(ctx context.Context, id uuid.UUID) (func(), error) {
	select {
	case <-p.committed:
		ctx = lockAttemptContext{Context: ctx, attempted: p.competing}
	default:
	}
	return p.Registry.LockTrip(ctx, id)
}

type lockAttemptContext struct {
	context.Context
	attempted chan<- struct{}
}

func (c lockAttemptContext) Done() <-chan struct{} {
	// LockTrip evaluates Done as it reaches the select that waits for the trip lock.
	select {
	case c.attempted <- struct{}{}:
	default:
	}
	return c.Context.Done()
}

func awaitPositionRace(t *testing.T, ctx context.Context, ready <-chan struct{}, done <-chan error) {
	t.Helper()
	select {
	case <-ready:
	case err := <-done:
		t.Fatalf("RPC returned before reaching the synchronization point: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

type noopPositionEffects struct{}

func (noopPositionEffects) Cancel(context.Context, uuid.UUID) bool { return false }
func (noopPositionEffects) Saved(context.Context)                  {}

func startTripWatchClient(t *testing.T, service *tripgrpc.Service) tripv1.TripServiceClient {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server, stopControlStreams, err := grpcserver.New(t.Context(), service, logger, tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider())
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		stopControlStreams()
		server.Stop()
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return tripv1.NewTripServiceClient(conn)
}
