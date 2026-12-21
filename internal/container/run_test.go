package container

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	reflectionv1alpha "google.golang.org/grpc/reflection/grpc_reflection_v1alpha"
	"google.golang.org/grpc/status"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	grpcserver "github.com/VladimirovArtem/template/internal/grpc"
	tripgrpc "github.com/VladimirovArtem/template/internal/grpc/trip"
	"github.com/VladimirovArtem/template/internal/grpc/trip/watchpositions"
	"github.com/VladimirovArtem/template/internal/infra/telemetry"
	"github.com/VladimirovArtem/template/internal/model"
	"github.com/VladimirovArtem/template/internal/positionstream"
	positioncreate "github.com/VladimirovArtem/template/internal/usecase/position/create"
	"github.com/VladimirovArtem/template/internal/usecase/trip/get"
	"github.com/VladimirovArtem/template/internal/worker/positions"
)

const containerTestBudget = 20 * time.Second

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type runtimeFixture struct {
	ctx            context.Context
	container      *Container
	pool           *positions.Pool
	worker         *positions.Worker
	scanner        *MockscanRepository
	gateway        *MockpositionGateway
	events         *telemetry.Positions
	sdk            *MocktelemetryShutdown
	push           *MockpushClient
	kafka          *MockkafkaClient
	database       *MockdatabasePool
	ticks          chan time.Time
	address        chan string
	scannerStopped chan struct{}
	signal         context.CancelFunc
}

func newRuntimeFixture(t *testing.T) *runtimeFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), containerTestBudget)
	t.Cleanup(cancel)
	f := &runtimeFixture{ctx: ctx, ticks: make(chan time.Time, 1), address: make(chan string, 1), scannerStopped: make(chan struct{})}
	ctrl := gomock.NewController(t)
	f.scanner, f.gateway = NewMockscanRepository(ctrl), NewMockpositionGateway(ctrl)
	f.sdk, f.push, f.database = NewMocktelemetryShutdown(ctrl), NewMockpushClient(ctrl), NewMockdatabasePool(ctrl)
	f.kafka = NewMockkafkaClient(ctrl)
	events, err := telemetry.NewPositions(metricnoop.NewMeterProvider())
	if err != nil {
		t.Fatal(err)
	}
	f.events = events
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	f.scanner.EXPECT().StillStale(gomock.Any(), gomock.Any()).Return(true, nil).AnyTimes()
	f.pool, err = positions.New(f.gateway, f.scanner, 1, 2, containerTestBudget, logger, events, tracenoop.NewTracerProvider().Tracer("test"))
	if err != nil {
		t.Fatal(err)
	}
	ticker := NewMockscanTicker(ctrl)
	ticker.EXPECT().Ticks().Return(f.ticks).Times(1)
	ticker.EXPECT().Stop().Do(func() { close(f.scannerStopped) }).Times(1)
	snapshot := func(ctx context.Context, read func(context.Context) error) error { return read(ctx) }
	f.worker, err = positions.NewWorker(f.scanner, snapshot, f.pool, positions.ScanConfig{Interval: time.Second, StaleAfter: time.Minute, BatchSize: 100},
		func(time.Duration) positions.Ticker { return ticker }, time.Now, events, tracenoop.NewTracerProvider().Tracer("test"), logger)
	if err != nil {
		t.Fatal(err)
	}
	f.container = &Container{
		grpcServer: grpc.NewServer(),
		grpcAddr:   "127.0.0.1:0",
		server: &http.Server{
			Addr: "127.0.0.1:0", ReadHeaderTimeout: time.Second,
			BaseContext: func(listener net.Listener) context.Context {
				f.address <- listener.Addr().String()
				return context.WithoutCancel(ctx)
			},
		},
		logger: logger, shutdownTimeout: containerTestBudget, positions: f.worker, telemetry: f.sdk, push: f.push, pool: f.database, kafka: f.kafka,
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), containerTestBudget)
		defer cancel()
		_ = f.container.shutdown(cleanup)
		select {
		case <-f.container.shutdownDone:
		case <-cleanup.Done():
			t.Error("runtime cleanup did not finish")
		}
	})
	return f
}

func awaitRuntime(t *testing.T, ctx context.Context, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func startRuntime(t *testing.T, f *runtimeFixture) (string, <-chan error) {
	t.Helper()
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(f.ctx)
	f.signal = cancel
	t.Cleanup(cancel)
	go func() { done <- f.container.Run(ctx) }()
	select {
	case addr := <-f.address:
		return "http://" + addr, done
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	return "", done
}

func expectResourceClose(t *testing.T, f *runtimeFixture) {
	t.Helper()
	first := f.sdk.EXPECT().Shutdown(gomock.Any()).DoAndReturn(func(context.Context) error {
		select {
		case <-f.worker.Done():
		default:
			t.Error("SDK stopped before background work")
		}
		pending, active := f.pool.Snapshot()
		if pending != 0 || active != 0 {
			t.Error("SDK observed unfinished background work")
		}
		return nil
	})
	leftGroup := f.kafka.EXPECT().LeaveGroupContext(gomock.Any()).Return(nil).After(first)
	brokerClosed := f.kafka.EXPECT().Close().After(leftGroup)
	second := f.push.EXPECT().Close().Return(nil).After(brokerClosed)
	f.database.EXPECT().Close().After(second)
}

func TestConsumerFailureStopsService(t *testing.T) {
	f := newRuntimeFixture(t)
	expectResourceClose(t, f)
	consumer := NewMockcommandConsumer(gomock.NewController(t))
	f.container.commands = consumer
	failures := make(chan error, 1)
	stopped := make(chan struct{})
	consumer.EXPECT().Start(gomock.Any()).Return(func(context.Context) { close(stopped) }, failures)
	_, done := startRuntime(t, f)
	cause := errors.New("poll failed")
	failures <- cause
	select {
	case err := <-done:
		if !errors.Is(err, cause) {
			t.Fatalf("Run returned %v, want consumer failure", err)
		}
	case <-f.ctx.Done():
		t.Fatal("service stayed up without a consumer")
	}
	awaitRuntime(t, f.ctx, stopped)
}

func TestShutdownWaitsForHTTPCommitAndCancel(t *testing.T) {
	f := newRuntimeFixture(t)
	expectResourceClose(t, f)
	ctrl := gomock.NewController(t)
	repo, tx := NewMockpositionRepository(ctrl), NewMocktxManager(ctrl)
	at := time.Now().UTC().Truncate(time.Microsecond)
	primer, target := uuid.New(), uuid.New()
	f.pool.Put(f.ctx, model.StaleTrip{ID: primer, DriverID: uuid.New(), ReferenceAt: at.Add(-time.Hour)})
	pushEntered, pushRelease := make(chan context.Context, 1), make(chan struct{})
	f.gateway.EXPECT().RequestPosition(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, input model.PositionRequest) error {
		if input.TripID != primer {
			t.Error("canceled trip was pushed")
		}
		pushEntered <- ctx
		select {
		case <-pushRelease:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	commitEntered, commitRelease, saved := make(chan struct{}), make(chan struct{}), make(chan struct{})
	repo.EXPECT().UpdateLastPositionAt(gomock.Any(), target, at).Return(nil)
	repo.EXPECT().InsertPosition(gomock.Any(), trip.Position{TripID: target, RecordedAt: at}).Return(trip.Position{ID: 1, TripID: target, RecordedAt: at}, nil)
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, callback func(context.Context) error) error {
		if err := callback(ctx); err != nil {
			return err
		}
		close(commitEntered)
		select {
		case <-commitRelease:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	saver := positioncreate.New(repo, tx, func() time.Time { return at }, f.pool, f.events, nil)
	f.container.server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := saver.Execute(r.Context(), model.CreatePositionInput{TripID: target, RecordedAt: at}); err != nil {
			t.Error(err)
			w.WriteHeader(500)
			return
		}
		close(saved)
		w.WriteHeader(http.StatusCreated)
	})
	url, runDone := startRuntime(t, f)
	var pushCtx context.Context
	select {
	case pushCtx = <-pushEntered:
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	f.pool.Put(f.ctx, model.StaleTrip{ID: target, DriverID: uuid.New(), ReferenceAt: at})
	client := &http.Client{Transport: &http.Transport{}, Timeout: containerTestBudget}
	t.Cleanup(client.CloseIdleConnections)
	response := make(chan error, 1)
	go func() {
		r, err := client.Get(url)
		if err == nil {
			_ = r.Body.Close()
			if r.StatusCode != http.StatusCreated {
				err = errors.New("position HTTP failed")
			}
		}
		response <- err
	}()
	awaitRuntime(t, f.ctx, commitEntered)
	shutdownStarted := make(chan struct{})
	f.container.server.RegisterOnShutdown(func() { close(shutdownStarted) })
	f.signal()
	awaitRuntime(t, f.ctx, shutdownStarted)
	queryEntered := make(chan struct{})
	f.scanner.EXPECT().ListStaleTrips(gomock.Any(), gomock.Any(), time.Minute, 100, nil).DoAndReturn(func(ctx context.Context, _ time.Time, _ time.Duration, _ int, _ *model.StaleTripCursor) ([]model.StaleTrip, error) {
		if ctx.Err() != nil {
			t.Error("scanner canceled while HTTP was active")
		}
		close(queryEntered)
		return nil, nil
	})
	f.ticks <- at
	awaitRuntime(t, f.ctx, queryEntered)
	close(commitRelease)
	awaitRuntime(t, f.ctx, saved)
	select {
	case err := <-response:
		if err != nil {
			t.Fatal(err)
		}
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	awaitRuntime(t, f.ctx, f.scannerStopped)
	if pushCtx.Err() != nil {
		t.Fatal("scanner stop canceled a draining Push")
	}
	if pending, _ := f.pool.Snapshot(); pending != 0 {
		t.Fatal("saved coordinate did not cancel waiting task")
	}
	close(pushRelease)
	for _, done := range []<-chan error{runDone} {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		}
	}
	if err := f.container.shutdown(f.ctx); err != nil {
		t.Fatal(err)
	}
	t.Log("HTTP commit and real queue Cancel finished before scanner stopped; Push drained before SDK/client/database close")
}

func TestShutdownBudgetCancelsScannerAndPushBeforeClosingDependencies(t *testing.T) {
	f := newRuntimeFixture(t)
	expectResourceClose(t, f)
	primer := uuid.New()
	f.pool.Put(f.ctx, model.StaleTrip{ID: primer, DriverID: uuid.New(), ReferenceAt: time.Now()})
	entered, canceled, finish := make(chan struct{}), make(chan struct{}), make(chan struct{})
	f.gateway.EXPECT().RequestPosition(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ model.PositionRequest) error {
		close(entered)
		<-ctx.Done()
		close(canceled)
		select {
		case <-finish:
		case <-f.ctx.Done():
		}
		return ctx.Err()
	})
	f.container.server.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	_, runDone := startRuntime(t, f)
	awaitRuntime(t, f.ctx, entered)
	queryEntered, queryCanceled := make(chan struct{}), make(chan struct{})
	f.scanner.EXPECT().ListStaleTrips(gomock.Any(), gomock.Any(), time.Minute, 100, nil).DoAndReturn(func(ctx context.Context, _ time.Time, _ time.Duration, _ int, _ *model.StaleTripCursor) ([]model.StaleTrip, error) {
		close(queryEntered)
		<-ctx.Done()
		close(queryCanceled)
		return nil, ctx.Err()
	})
	f.ticks <- time.Now()
	awaitRuntime(t, f.ctx, queryEntered)
	budget, cancel := context.WithTimeout(f.ctx, 20*time.Millisecond)
	defer cancel()
	if err := f.container.shutdown(budget); !errors.Is(err, ErrShutdownTimeout) {
		t.Fatalf("shutdown result: %v", err)
	}
	awaitRuntime(t, f.ctx, queryCanceled)
	awaitRuntime(t, f.ctx, canceled)
	select {
	case <-f.worker.Done():
		t.Fatal("worker exited before gateway returned")
	default:
	}
	close(finish)
	awaitRuntime(t, f.ctx, f.container.shutdownDone)
	select {
	case err := <-runDone:
		if !errors.Is(err, ErrShutdownTimeout) {
			t.Fatalf("Run result: %v", err)
		}
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	t.Log("common shutdown deadline signaled scanner and Push cancellation; dependencies closed after worker exit")
}

func TestOccupiedPortNeverStartsBackground(t *testing.T) {
	for _, occupied := range []string{"HTTP_ADDR", "GRPC_ADDR"} {
		t.Run(occupied, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = listener.Close() })
			free := freePort(t)
			httpAddr, grpcAddr := listener.Addr().String(), free
			if occupied == "GRPC_ADDR" {
				httpAddr, grpcAddr = grpcAddr, httpAddr
			}
			ctrl := gomock.NewController(t)
			background := NewMockpositionWorker(ctrl)
			done := make(chan struct{})
			close(done)
			sdk, push, pool, kafka := NewMocktelemetryShutdown(ctrl), NewMockpushClient(ctrl), NewMockdatabasePool(ctrl), NewMockkafkaClient(ctrl)
			gomock.InOrder(
				background.EXPECT().Shutdown(gomock.Any()).Return(nil),
				background.EXPECT().Done().Return((<-chan struct{})(done)),
				sdk.EXPECT().Shutdown(gomock.Any()).Return(nil),
				kafka.EXPECT().LeaveGroupContext(gomock.Any()).Return(nil),
				kafka.EXPECT().Close(),
				push.EXPECT().Close().Return(nil),
				pool.EXPECT().Close(),
			)
			c := &Container{
				server: &http.Server{Addr: httpAddr, ReadHeaderTimeout: time.Second}, grpcServer: grpc.NewServer(), grpcAddr: grpcAddr,
				positions: background, telemetry: sdk, push: push, pool: pool, kafka: kafka,
				logger: slog.New(slog.NewJSONHandler(io.Discard, nil)), shutdownTimeout: time.Second,
			}
			if err := c.Run(t.Context()); !errors.Is(err, syscall.EADDRINUSE) || !strings.Contains(err.Error(), occupied) {
				t.Fatalf("Run error = %v, want bind error for %s", err, occupied)
			}
			rebound, err := net.Listen("tcp", free)
			if err != nil {
				t.Fatalf("other port was not released: %v", err)
			}
			_ = rebound.Close()
		})
	}
}

func TestShutdownWithActiveRPC(t *testing.T) {
	for _, forced := range []bool{false, true} {
		name := "graceful"
		if forced {
			name = "deadline"
		}
		t.Run(name, func(t *testing.T) {
			f := newRuntimeFixture(t)
			expectResourceClose(t, f)
			if forced {
				f.container.shutdownTimeout = 50 * time.Millisecond
			}
			f.container.grpcAddr = freePort(t)
			entered := make(chan context.Context, 1)
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			t.Cleanup(unblock)
			healthv1.RegisterHealthServer(f.container.grpcServer, &blockingHealth{entered: entered, release: release})
			conn, err := grpc.NewClient("passthrough:///"+f.container.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			stopping := make(chan struct{})
			f.container.server.RegisterOnShutdown(func() { close(stopping) })
			_, runDone := startRuntime(t, f)
			response := make(chan error, 1)
			go func() {
				_, err := healthv1.NewHealthClient(conn).Check(f.ctx, &healthv1.HealthCheckRequest{})
				response <- err
			}()
			var rpcCtx context.Context
			select {
			case rpcCtx = <-entered:
			case err := <-response:
				t.Fatalf("RPC returned before shutdown: %v", err)
			case <-f.ctx.Done():
				t.Fatal(f.ctx.Err())
			}
			f.signal()
			awaitRuntime(t, f.ctx, stopping)
			if forced {
				bound, cancel := context.WithTimeout(f.ctx, 2*time.Second)
				defer cancel()
				if err := awaitResult(t, bound, runDone); !errors.Is(err, ErrShutdownTimeout) {
					t.Fatalf("Run error = %v, want shutdown timeout", err)
				}
				awaitRuntime(t, bound, rpcCtx.Done())
				if err := awaitResult(t, bound, response); err == nil {
					t.Fatal("RPC succeeded after forced shutdown")
				}
				unblock()
				awaitRuntime(t, f.ctx, f.container.shutdownDone)
				return
			}
			select {
			case <-rpcCtx.Done():
				t.Fatal("graceful shutdown canceled the active RPC")
			case <-f.scannerStopped:
				t.Fatal("scanner stopped before RPC finished")
			default:
			}
			unblock()
			if err := awaitResult(t, f.ctx, response); err != nil {
				t.Fatalf("graceful shutdown interrupted RPC: %v", err)
			}
			if err := awaitResult(t, f.ctx, runDone); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestShutdownClosesHealthAndReflection(t *testing.T) {
	f := newRuntimeFixture(t)
	expectResourceClose(t, f)
	c := f.container
	c.grpcAddr = freePort(t)
	c.shutdownTimeout = time.Second
	server, stopControlStreams, err := grpcserver.New(f.ctx, &tripgrpc.Service{}, c.logger, tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider())
	if err != nil {
		t.Fatal(err)
	}
	c.grpcServer, c.stopControlStreams = server, stopControlStreams
	_, runDone := startRuntime(t, f)
	conn, err := grpc.NewClient("passthrough:///"+c.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	stream, err := healthv1.NewHealthClient(conn).Watch(f.ctx, &healthv1.HealthCheckRequest{Service: tripv1.TripService_ServiceDesc.ServiceName})
	if err != nil {
		t.Fatal(err)
	}
	response, err := stream.Recv()
	if err != nil || response.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		t.Fatalf("initial health status = %v, %v, want SERVING", response, err)
	}
	// Both reflection versions use the same wire format for ListServices.
	methods := []string{reflectionv1.ServerReflection_ServerReflectionInfo_FullMethodName, reflectionv1alpha.ServerReflection_ServerReflectionInfo_FullMethodName}
	reflections := make([]grpc.ClientStream, 0, len(methods))
	for _, method := range methods {
		reflection, err := conn.NewStream(f.ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, method)
		if err != nil {
			t.Fatal(err)
		}
		if err := reflection.SendMsg(&reflectionv1.ServerReflectionRequest{MessageRequest: &reflectionv1.ServerReflectionRequest_ListServices{}}); err != nil {
			t.Fatal(err)
		}
		reply := &reflectionv1.ServerReflectionResponse{}
		if err := reflection.RecvMsg(reply); err != nil || len(reply.GetListServicesResponse().GetService()) == 0 {
			t.Fatalf("%s list services: %v, %v", method, reply, err)
		}
		reflections = append(reflections, reflection)
	}

	f.signal()
	if err := awaitResult(t, f.ctx, runDone); err != nil {
		t.Fatalf("Run with open control streams: %v", err)
	}
	response, err = stream.Recv()
	if err == nil && response.GetStatus() == healthv1.HealthCheckResponse_NOT_SERVING {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.Canceled {
		t.Fatalf("Health/Watch termination: %v, want Canceled", err)
	}
	for index, reflection := range reflections {
		if err := reflection.RecvMsg(&reflectionv1.ServerReflectionResponse{}); status.Code(err) != codes.Canceled {
			t.Fatalf("%s termination: %v, want Canceled", methods[index], err)
		}
	}
}

func TestShutdownClosesPositionWatch(t *testing.T) {
	f := newRuntimeFixture(t)
	expectResourceClose(t, f)
	c := f.container
	c.grpcAddr = freePort(t)
	c.shutdownTimeout = time.Second
	c.subscriptions = positionstream.New()
	id := uuid.New()
	repo := NewMockfinishRepository(gomock.NewController(t))
	repo.EXPECT().Get(gomock.Any(), id).Return(trip.Trip{ID: id, Status: trip.StatusActive}, nil)
	server, stopControlStreams, err := grpcserver.New(f.ctx, &tripgrpc.Service{Watch: watchpositions.New(get.New(repo), c.subscriptions)},
		c.logger, tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider())
	if err != nil {
		t.Fatal(err)
	}
	c.grpcServer, c.stopControlStreams = server, stopControlStreams
	_, runDone := startRuntime(t, f)
	conn, err := grpc.NewClient("passthrough:///"+c.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	stream, err := tripv1.NewTripServiceClient(conn).WatchTripPositions(f.ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Header(); err != nil {
		t.Fatal(err)
	}
	f.signal()
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("watch during shutdown: %v, want EOF", err)
	}
	if err := awaitResult(t, f.ctx, runDone); err != nil {
		t.Fatal(err)
	}
}

type blockingHealth struct {
	healthv1.UnimplementedHealthServer
	entered chan<- context.Context
	release <-chan struct{}
}

func (h *blockingHealth) Check(ctx context.Context, _ *healthv1.HealthCheckRequest) (*healthv1.HealthCheckResponse, error) {
	h.entered <- ctx
	<-h.release
	return &healthv1.HealthCheckResponse{Status: healthv1.HealthCheckResponse_SERVING}, ctx.Err()
}

func freePort(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func awaitResult(t *testing.T, ctx context.Context, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return nil
	}
}

func TestKafkaShutdownDuringRejoin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		broker := NewMockkafkaClient(gomock.NewController(t))
		clientCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
		defer stop()
		c := Container{kafka: broker, cancelKafka: cancel, logger: slog.New(slog.DiscardHandler)}
		broker.EXPECT().LeaveGroupContext(gomock.Any()).DoAndReturn(func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		})
		broker.EXPECT().Close().Do(func() {
			if clientCtx.Err() == nil {
				t.Error("Kafka join still active on close")
			}
		})
		if err := c.closeKafka(ctx); err != nil || ctx.Err() != nil {
			t.Fatalf("Kafka shutdown exceeded budget: %v", err)
		}
	})
}
