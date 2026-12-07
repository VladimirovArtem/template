package grpcserver

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	"github.com/VladimirovArtem/template/internal/logging"
	"github.com/VladimirovArtem/template/internal/positionstream"
)

func toStatus(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, logging.ErrPanic) {
		return status.FromContextError(ctxErr).Err()
	}

	var validation *trip.ValidationError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &validation):
		return status.Error(codes.InvalidArgument, validation.Error())
	case errors.Is(err, trip.ErrInvalidInput):
		return status.Error(codes.InvalidArgument, "Request validation failed")
	case errors.Is(err, trip.ErrNotFound):
		return status.Error(codes.NotFound, "Trip was not found")
	case errors.Is(err, trip.ErrCompleted):
		return status.Error(codes.FailedPrecondition, "Operation is not allowed for a completed trip")
	case errors.Is(err, trip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, "Driver already has an active trip")
	case errors.Is(err, positionstream.ErrOverflow):
		return status.Error(codes.ResourceExhausted, positionstream.ErrOverflow.Error())
	case errors.Is(err, positionstream.ErrClosed):
		return status.Error(codes.Unavailable, positionstream.ErrClosed.Error())
	default:
		return status.Error(codes.Internal, "Internal server error")
	}
}
