package tripcommands

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	"github.com/VladimirovArtem/template/internal/infra/retry"
	"github.com/VladimirovArtem/template/internal/logging"
)

func (c *Consumer) consume(ctx context.Context, record *kgo.Record) (err error) {
	propagator := propagation.TraceContext{}
	carrier := propagation.MapCarrier{}

	for _, header := range record.Headers {
		if header.Key == "traceparent" || header.Key == "tracestate" {
			carrier.Set(header.Key, string(header.Value))
		}
	}
	ctx, span := c.tracer.Start(propagator.Extract(ctx, carrier), "consume", trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("messaging.system", "kafka"), attribute.String("messaging.destination.name", record.Topic)))
	defer span.End()
	defer func() {
		if recover() != nil {
			err = logging.ErrPanic

			const message = "trip command processing panicked"
			span.SetStatus(codes.Error, message)
			span.RecordError(logging.SafeError{Cause: err})
			attrs := append(recordErrorAttrs(record, err), slog.String("stack", string(debug.Stack())))
			c.logger.LogAttrs(ctx, slog.LevelError, message, attrs...)
		}
	}()
	result, commandErr := c.execute(ctx, record.Value)
	if ctx.Err() != nil {
		return ctx.Err()
	}

	var reason, operation string
	if commandErr != nil {
		var detail string
		reason, detail = dlqReason(commandErr)
		operation = "publish DLQ"
		err = c.sendDLQ(ctx, record, reason, detail)
		result = "dlq"
	}
	if err == nil {
		c.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
		operation = "commit offset"
		err = c.commit(ctx, record)
	}
	if commandErr != nil || err != nil {
		message, failure := "trip command sent to DLQ", commandErr
		if err != nil {
			message, failure = "trip command partition paused", err
		}
		span.SetStatus(codes.Error, message)
		span.RecordError(logging.SafeError{Cause: failure})
		attrs := recordErrorAttrs(record, failure)
		if reason != "" {
			attrs = append(attrs, slog.String("dlq.reason", reason))
		}
		if err != nil {
			attrs = append(attrs, slog.String("operation", operation))
		}
		c.logger.LogAttrs(ctx, slog.LevelError, message, attrs...)
	}

	return err
}

func recordErrorAttrs(record *kgo.Record, err error) []slog.Attr {
	return append(logging.ErrorAttrs(err), slog.String("topic", record.Topic),
		slog.Int("partition", int(record.Partition)), slog.Int64("offset", record.Offset))
}

func (c *Consumer) execute(ctx context.Context, data []byte) (result string, err error) {
	defer func() {
		if recover() != nil {
			result, err = "", logging.ErrPanic
		}
	}()
	id, input, err := decodeCommand(data)
	if err != nil {
		return "", err
	}

	var duplicate bool
	err = c.retries.Do(ctx, retry.Command, temporaryDatabaseError, func(ctx context.Context) error {
		var createErr error
		duplicate, createErr = c.creator.Execute(ctx, id, input)

		return createErr
	})
	if err != nil {
		return "", err
	}
	if duplicate {
		return "duplicate", nil
	}

	return "ok", nil
}

func temporaryDatabaseError(err error) bool {
	var postgres interface{ SQLState() string }
	if !errors.As(err, &postgres) {
		return retry.Temporary(err)
	}

	switch code := postgres.SQLState(); code {
	case "40001", "40P01", "55P03", "53300", "57P01", "57P02", "57P03":
		return true
	default:
		return strings.HasPrefix(code, "08")
	}
}

func (c *Consumer) commit(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	return c.client.CommitRecords(ctx, record)
}

func dlqReason(err error) (reason, detail string) {
	var validation *trip.ValidationError
	switch {
	case errors.As(err, &validation):
		return "invalid_command", validation.Error()
	case errors.Is(err, trip.ErrInvalidInput):
		return "invalid_command", trip.ErrInvalidInput.Error()
	case errors.Is(err, trip.ErrDriverBusy):
		return "driver_busy", trip.ErrDriverBusy.Error()
	default:
		return "processing_error", logging.SafeError{Cause: err}.Error()
	}
}
