package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"

	"github.com/VladimirovArtem/template/internal/config"
	"github.com/VladimirovArtem/template/internal/consumer/tripcommands"
	"github.com/VladimirovArtem/template/internal/gateway/push"
	grpcserver "github.com/VladimirovArtem/template/internal/grpc"
	tripgrpc "github.com/VladimirovArtem/template/internal/grpc/trip"
	grpcaddposition "github.com/VladimirovArtem/template/internal/grpc/trip/addposition"
	grpccreate "github.com/VladimirovArtem/template/internal/grpc/trip/create"
	grpcfinish "github.com/VladimirovArtem/template/internal/grpc/trip/finish"
	grpcget "github.com/VladimirovArtem/template/internal/grpc/trip/get"
	grpclistpositions "github.com/VladimirovArtem/template/internal/grpc/trip/listpositions"
	"github.com/VladimirovArtem/template/internal/grpc/trip/watchpositions"
	transport "github.com/VladimirovArtem/template/internal/http"
	"github.com/VladimirovArtem/template/internal/http/health"
	"github.com/VladimirovArtem/template/internal/http/middleware"
	positioncreatehandler "github.com/VladimirovArtem/template/internal/http/position/create"
	positionlisthandler "github.com/VladimirovArtem/template/internal/http/position/list"
	"github.com/VladimirovArtem/template/internal/http/response"
	createhandler "github.com/VladimirovArtem/template/internal/http/trip/create"
	finishhandler "github.com/VladimirovArtem/template/internal/http/trip/finish"
	gethandler "github.com/VladimirovArtem/template/internal/http/trip/get"
	"github.com/VladimirovArtem/template/internal/infra/kafka"
	"github.com/VladimirovArtem/template/internal/infra/postgres/transaction"
	"github.com/VladimirovArtem/template/internal/infra/retry"
	"github.com/VladimirovArtem/template/internal/infra/telemetry"
	"github.com/VladimirovArtem/template/internal/logging"
	"github.com/VladimirovArtem/template/internal/positionstream"
	outboxrepo "github.com/VladimirovArtem/template/internal/repository/outbox"
	triprepo "github.com/VladimirovArtem/template/internal/repository/trip"
	positioncreate "github.com/VladimirovArtem/template/internal/usecase/position/create"
	positionlist "github.com/VladimirovArtem/template/internal/usecase/position/list"
	"github.com/VladimirovArtem/template/internal/usecase/trip/create"
	"github.com/VladimirovArtem/template/internal/usecase/trip/finish"
	"github.com/VladimirovArtem/template/internal/usecase/trip/get"
	"github.com/VladimirovArtem/template/internal/worker/outbox"
	"github.com/VladimirovArtem/template/internal/worker/positions"
)

type Container struct {
	server             *http.Server
	grpcServer         *grpc.Server
	grpcAddr           string
	stopControlStreams func()
	pool               databasePool
	logger             *slog.Logger
	shutdownTimeout    time.Duration
	telemetry          telemetryShutdown
	positions          positionWorker
	subscriptions      *positionstream.Registry
	stopSubscriptions  func()
	push               pushClient
	kafka              kafkaClient
	cancelKafka        context.CancelFunc
	commands           commandConsumer
	stopCommands       func(context.Context)
	outbox             *outbox.Worker
	stopOutbox         func()
	shutdownOnce       sync.Once
	shutdownDone       chan struct{}
	shutdownErr        error
	shutdownContext    context.Context
}

func New(ctx context.Context, cfg config.Config, logger *slog.Logger) (_ *Container, err error) {
	providers, err := telemetry.New(ctx, cfg.Telemetry)
	if err != nil {
		return nil, fmt.Errorf("initialize telemetry: %w", err)
	}
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		logger.LogAttrs(ctx, slog.LevelWarn, "telemetry export failed", logging.ErrorAttrs(err)...)
	}))
	c := &Container{
		grpcAddr:        cfg.GRPCAddr,
		logger:          logger,
		shutdownTimeout: cfg.ShutdownTimeout,
		telemetry:       providers,
		server: &http.Server{
			Addr:              cfg.HTTPAddr,
			ReadTimeout:       cfg.ReadTimeout,
			ReadHeaderTimeout: cfg.ReadHeaderTimeout,
			WriteTimeout:      cfg.WriteTimeout,
			IdleTimeout:       cfg.IdleTimeout,
			ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelError),
			BaseContext:       func(net.Listener) context.Context { return context.WithoutCancel(ctx) },
		},
	}
	defer func() {
		if err != nil {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.shutdownTimeout)
			defer cancel()
			err = errors.Join(err, c.shutdown(cleanupCtx))
		}
	}()
	dbTracer, err := telemetry.NewPostgresTracer(providers.Traces, providers.Metrics)
	if err != nil {
		return nil, err
	}
	poolConfig := cfg.Pool.Copy()
	poolConfig.ConnConfig.Tracer = dbTracer
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("create PostgreSQL pool: %w", databaseError{cause: err})
	}
	c.pool = pool
	repo := triprepo.New(pool, cfg.QueryTimeout)
	c.subscriptions = positionstream.NewShared(repo)
	tx := transaction.New(pool, cfg.QueryTimeout, logger)
	trips, err := telemetry.NewTrips(providers.Metrics, logger)
	if err != nil {
		return nil, err
	}
	if err := telemetry.RegisterActiveTrips(providers.Metrics, repo, cfg.QueryTimeout); err != nil {
		return nil, fmt.Errorf("register active trip gauge: %w", err)
	}
	positionEvents, err := telemetry.NewPositions(providers.Metrics)
	if err != nil {
		return nil, err
	}
	pushGateway, err := push.New(cfg.Positions.PushGRPCAddr, cfg.Positions.RequestTimeout, providers.Traces, providers.Metrics)
	if err != nil {
		return nil, fmt.Errorf("initialize push gateway: %w", err)
	}
	c.push = pushGateway
	retries, err := retry.New(cfg.Retry, logger, providers.Metrics)
	if err != nil {
		return nil, err
	}
	protected, err := push.Protect(pushGateway, cfg.PushLimits, retries, providers.Metrics, repo.StillStale)
	if err != nil {
		return nil, err
	}
	positionPool, err := positions.New(protected, repo, cfg.Positions.Workers, cfg.Positions.QueueSize, cfg.Positions.RequestTimeout,
		logger, positionEvents, providers.Traces.Tracer("tripgo/positions"))
	if err != nil {
		return nil, err
	}
	positionWorker, err := positions.NewWorker(repo, tx.ReadSnapshot, positionPool, positions.ScanConfig{
		Interval:   cfg.Positions.CheckInterval,
		StaleAfter: cfg.Positions.StaleAfter, BatchSize: cfg.Positions.ScanBatchSize,
	}, positions.NewTicker, time.Now,
		positionEvents, providers.Traces.Tracer("tripgo/positions"), logger)
	if err != nil {
		return nil, err
	}
	c.positions = positionWorker
	if err := telemetry.RegisterPositionState(providers.Metrics, positionPool); err != nil {
		return nil, err
	}
	kafkaCtx, cancelKafka := context.WithCancel(context.WithoutCancel(ctx))
	broker, err := kafka.NewClient(kafkaCtx, cfg.Kafka.Brokers, cfg.Kafka.ConsumerGroup, cfg.Kafka.CommandsTopic, cfg.Kafka.DLQTopic)
	if err != nil {
		cancelKafka()
		return nil, fmt.Errorf("initialize Kafka client: %w", err)
	}
	c.kafka = broker
	c.cancelKafka = cancelKafka
	if err := kafka.RegisterConsumerLag(providers.Metrics, broker, cfg.Kafka.ConsumerGroup, cfg.Kafka.CommandsTopic,
		cfg.Kafka.PublishTimeout, logger); err != nil {
		return nil, fmt.Errorf("register Kafka consumer lag: %w", err)
	}
	publisher, err := kafka.NewPublisher(broker, cfg.Kafka.EventsTopic, cfg.Kafka.PublishTimeout, providers.Traces, providers.Metrics)
	if err != nil {
		return nil, fmt.Errorf("initialize trip event publisher: %w", err)
	}
	writer := response.New(logger)
	instrumentation, err := middleware.New(logger, writer, providers.Traces, providers.Metrics)
	if err != nil {
		return nil, err
	}
	createTrip := create.New(repo, tx, uuid.New, time.Now, trips)
	c.commands, err = tripcommands.New(broker, create.NewCommands(createTrip, repo), cfg.Kafka.DLQTopic,
		cfg.Kafka.PublishTimeout, logger, providers.Traces, providers.Metrics, retries)
	if err != nil {
		return nil, err
	}
	getTrip := get.New(repo)
	events := outboxrepo.New(pool, cfg.QueryTimeout)
	deliveryTx := transaction.New(pool, cfg.QueryTimeout+cfg.Kafka.PublishTimeout, logger)
	c.outbox, err = outbox.New(events, deliveryTx, publisher, retries, cfg.Outbox, logger, providers.Metrics)
	if err != nil {
		return nil, fmt.Errorf("initialize outbox: %w", err)
	}
	finishTrip := finish.New(repo, tx, time.Now, trips, events, c.subscriptions, positionPool)
	addPosition := positioncreate.New(repo, tx, time.Now, positionPool, positionEvents, c.subscriptions)
	listPositions := positionlist.New(repo)
	c.server.Handler, err = transport.NewRouter(
		createhandler.New(createTrip, writer),
		gethandler.New(getTrip, writer),
		finishhandler.New(finishTrip, writer),
		positioncreatehandler.New(addPosition, writer),
		positionlisthandler.New(listPositions, writer),
		health.New(pool, cfg.QueryTimeout, writer), writer, instrumentation,
	)
	if err != nil {
		return nil, fmt.Errorf("initialize HTTP routes: %w", err)
	}
	c.grpcServer, c.stopControlStreams, err = grpcserver.New(ctx, &tripgrpc.Service{
		Create: grpccreate.New(createTrip),
		Get:    grpcget.New(getTrip),
		Finish: grpcfinish.New(finishTrip),
		Add:    grpcaddposition.New(addPosition),
		List:   grpclistpositions.New(listPositions),
		Watch:  watchpositions.New(getTrip, c.subscriptions),
	}, logger, providers.Traces, providers.Metrics)
	if err != nil {
		return nil, fmt.Errorf("initialize gRPC server: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, cfg.Pool.ConnConfig.ConnectTimeout)
	err = pool.Ping(pingCtx)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("PostgreSQL startup ping failed (check DATABASE_URL and availability): %w", databaseError{cause: err})
	}
	return c, nil
}
