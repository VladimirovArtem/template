package push

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/VladimirovArtem/template/internal/config"
	"github.com/VladimirovArtem/template/internal/infra/retry"
	"github.com/VladimirovArtem/template/internal/logging"
	"github.com/VladimirovArtem/template/internal/model"
)

type Client struct {
	gateway    *Gateway
	retries    *retry.Policy
	bucket     *bucket
	breaker    breaker
	decisions  metric.Int64Counter
	stillStale func(context.Context, model.StaleTrip) (bool, error)
}

func Protect(gateway *Gateway, limits config.PushLimits, retries *retry.Policy, meters metric.MeterProvider, stillStale func(context.Context, model.StaleTrip) (bool, error)) (*Client, error) {
	m := meters.Meter("tripgo/push")
	decisions, err := m.Int64Counter("tripgo.ratelimit.decisions", metric.WithUnit("{decision}"))
	if err != nil {
		return nil, fmt.Errorf("rate limit counter: %w", err)
	}
	transitions, err := m.Int64Counter("tripgo.circuit_breaker.transitions", metric.WithUnit("{transition}"))
	if err != nil {
		return nil, fmt.Errorf("circuit transition counter: %w", err)
	}
	return &Client{
		gateway: gateway, retries: retries, bucket: newBucket(limits.RPS, limits.Burst), stillStale: stillStale,
		breaker: breaker{limits: limits, state: closed, generation: make(chan struct{}), transitions: transitions}, decisions: decisions,
	}, nil
}

func (c *Client) CheckAvailable() error {
	c.breaker.mu.Lock()
	defer c.breaker.mu.Unlock()
	if c.breaker.blocked() {
		return logging.ErrPushOpen
	}
	return nil
}

func (c *Client) RequestPosition(ctx context.Context, input model.PositionRequest) error {
	ctx, cancel := context.WithTimeout(ctx, c.gateway.timeout)
	defer cancel()
	return c.retries.DoGuarded(ctx, retry.Push, func(err error) bool {
		return transient(err) && c.CheckAvailable() == nil
	}, func(ctx context.Context, attempt *retry.Attempt) error { return c.try(ctx, input, attempt) })
}

func (c *Client) try(ctx context.Context, input model.PositionRequest, attempt *retry.Attempt) error {
	generation, ok := c.breaker.admit(ctx)
	if !ok {
		return logging.ErrPushOpen
	}
	result := ignored
	defer func() { c.breaker.finish(ctx, generation, result) }()
	waited, err := c.takeToken(ctx, generation)
	if err != nil {
		return err
	}
	if (waited || attempt.IsRetry()) && c.stillStale != nil {
		current, err := c.stillStale(ctx, model.StaleTrip{ID: input.TripID, DriverID: input.DriverID, ReferenceAt: input.ReferenceAt})
		if err != nil {
			return fmt.Errorf("recheck trip before push: %w", err)
		}
		if !current {
			return model.ErrPositionRequestObsolete
		}
	}
	select {
	case <-generation:
		return logging.ErrPushOpen
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	c.recordDecision(ctx, "allowed")
	attempt.Interrupt, attempt.InterruptErr = generation, logging.ErrPushOpen
	attempt.Start()
	// If the RPC panics, finish the probe as failed before the worker recovers.
	result = failed
	err = c.gateway.RequestPosition(ctx, input)
	switch {
	case err == nil:
		result = succeeded
	case ctx.Err() == context.Canceled || !transient(err):
		result = ignored
	}
	return err
}

func (c *Client) takeToken(ctx context.Context, generation <-chan struct{}) (bool, error) {
	allowed, waited := c.bucket.acquire(ctx, generation)
	err := ctx.Err()
	if err == context.Canceled {
		return false, err
	}
	select {
	case <-generation:
		return false, logging.ErrPushOpen
	default:
	}
	if !allowed || err != nil {
		c.recordDecision(ctx, "throttled")
		if err == nil {
			err = logging.ErrPushLimited
		}
	}
	return waited, err
}

func (c *Client) recordDecision(ctx context.Context, decision string) {
	c.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", retry.Push), attribute.String("result", decision)))
}

func transient(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	default:
		return retry.Temporary(err)
	}
}
