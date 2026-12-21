package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"google.golang.org/grpc"

	"github.com/VladimirovArtem/template/internal/infra/kafka"
	"github.com/VladimirovArtem/template/internal/logging"
)

func (c *Container) Run(ctx context.Context) (result error) {
	defer func() {
		c.logger.Info("service stopping")
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.shutdownTimeout)
		defer cancel()
		if err := c.shutdown(shutdownCtx); err != nil {
			result = errors.Join(result, err)
		} else {
			c.logger.Info("service stopped")
		}
	}()
	var listen net.ListenConfig
	httpListener, err := listen.Listen(ctx, "tcp", c.server.Addr)
	if err != nil {
		return fmt.Errorf("listen on HTTP_ADDR: %w", err)
	}
	grpcListener, err := listen.Listen(ctx, "tcp", c.grpcAddr)
	if err != nil {
		_ = httpListener.Close()
		return fmt.Errorf("listen on GRPC_ADDR: %w", err)
	}
	if c.positions != nil {
		if err := c.positions.Start(context.WithoutCancel(ctx)); err != nil {
			_ = httpListener.Close()
			_ = grpcListener.Close()
			return fmt.Errorf("start position worker: %w", err)
		}
	}
	if c.outbox != nil {
		c.stopOutbox = c.outbox.Start(ctx)
	}
	if c.subscriptions != nil {
		c.stopSubscriptions = c.subscriptions.Start(ctx, c.logger)
	}
	var commandFailure <-chan error
	if c.commands != nil {
		c.stopCommands, commandFailure = c.commands.Start(ctx)
	}
	serveErr := make(chan error, 2)
	go func() {
		err := c.server.Serve(httpListener)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			err = fmt.Errorf("serve HTTP: %w", err)
		} else {
			err = nil
		}
		serveErr <- err
	}()
	go func() {
		err := c.grpcServer.Serve(grpcListener)
		if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			err = fmt.Errorf("serve gRPC: %w", err)
		} else {
			err = nil
		}
		serveErr <- err
	}()
	c.logger.InfoContext(ctx, "HTTP server started", "addr", httpListener.Addr().String())
	c.logger.InfoContext(ctx, "gRPC server started", "addr", grpcListener.Addr().String())
	select {
	case <-ctx.Done():
		return nil
	case err := <-serveErr:
		return err
	case err := <-commandFailure:
		return fmt.Errorf("trip commands consumer stopped: %w", err)
	}
}

func (c *Container) shutdown(ctx context.Context) error {
	c.shutdownOnce.Do(func() {
		c.shutdownDone = make(chan struct{})
		c.shutdownContext = ctx
		go func() {
			c.shutdownErr = c.stop(ctx)
			if ctx.Err() != nil {
				c.shutdownErr = errors.Join(c.shutdownErr, ctx.Err())
			}
			close(c.shutdownDone)
		}()
	})
	select {
	case <-c.shutdownDone:
		return c.shutdownResult()
	default:
	}
	select {
	case <-ctx.Done():
		if c.positions != nil {
			c.positions.Abort()
		}
		return ErrShutdownTimeout
	case <-c.shutdownContext.Done():
		if c.positions != nil {
			c.positions.Abort()
		}
		return ErrShutdownTimeout
	case <-c.shutdownDone:
		return c.shutdownResult()
	}
}

func (c *Container) shutdownResult() error {
	err := c.shutdownErr
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return ErrShutdownTimeout
	}
	if err != nil {
		return fmt.Errorf("shutdown service: %w", err)
	}
	return nil
}

func (c *Container) stop(ctx context.Context) error {
	if c.stopControlStreams != nil {
		c.stopControlStreams()
	}
	if c.subscriptions != nil {
		c.subscriptions.Close()
	}
	if c.stopSubscriptions != nil {
		c.stopSubscriptions()
	}
	var commandsStopped chan struct{}
	if c.stopCommands != nil {
		commandsStopped = make(chan struct{})
		go func() {
			defer close(commandsStopped)
			c.stopCommands(ctx)
		}()
	}
	grpcStopped := make(chan struct{})
	go func() {
		defer close(grpcStopped)
		if c.grpcServer != nil {
			force := context.AfterFunc(ctx, c.grpcServer.Stop)
			defer force()
			c.grpcServer.GracefulStop()
		}
	}()
	err := c.server.Shutdown(ctx)
	if err != nil {
		err = errors.Join(err, c.server.Close())
	}
	// shutdown can return on the deadline even if a handler ignores cancellation.
	<-grpcStopped
	if c.positions != nil {
		err = errors.Join(err, c.positions.Shutdown(ctx))
		if ctx.Err() != nil {
			c.positions.Abort()
		}
		<-c.positions.Done()
	}
	if commandsStopped != nil {
		<-commandsStopped
	}
	if c.stopOutbox != nil {
		c.stopOutbox()
	}
	if c.telemetry != nil {
		err = errors.Join(err, c.telemetry.Shutdown(ctx))
	}
	if c.kafka != nil {
		err = errors.Join(err, c.closeKafka(ctx))
	}
	if c.push != nil {
		if closeErr := c.push.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close push connection: %w", closeErr))
		}
	}
	if c.pool != nil {
		c.pool.Close()
	}
	return err
}

func (c *Container) closeKafka(ctx context.Context) error {
	leaveCtx := ctx
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		leaveCtx, cancel = context.WithTimeout(ctx, time.Until(deadline)/2)
		defer cancel()
	}
	err := kafka.LeaveGroup(leaveCtx, c.kafka.LeaveGroupContext)
	if c.cancelKafka != nil {
		c.cancelKafka()
	}
	c.kafka.Close()
	if err == nil {
		return nil
	}
	if ctx.Err() == nil && kafka.Temporary(err) {
		c.logger.LogAttrs(ctx, slog.LevelWarn, "Kafka group leave not confirmed", logging.ErrorAttrs(err)...)
		return nil
	}
	return fmt.Errorf("leave Kafka group: %w", err)
}
