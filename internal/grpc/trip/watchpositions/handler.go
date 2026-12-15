package watchpositions

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	"github.com/VladimirovArtem/template/internal/grpc/trip/contract"
	"github.com/VladimirovArtem/template/internal/grpc/trip/convert"
	"github.com/VladimirovArtem/template/internal/logging"
	"github.com/VladimirovArtem/template/internal/positionstream"
)

const finishDrainTimeout = 200 * time.Millisecond

type Handler struct {
	usecase       contract.TripByID
	subscriptions *positionstream.Registry
}

func New(usecase contract.TripByID, subscriptions *positionstream.Registry) *Handler {
	return &Handler{usecase: usecase, subscriptions: subscriptions}
}

func (h *Handler) Handle(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer) error {
	id, err := convert.ParseUUID(req.GetTripId(), "trip_id")
	if err != nil {
		return err
	}
	if id == uuid.Nil {
		return &trip.ValidationError{Field: "trip_id", Reason: "must be a non-zero UUID"}
	}
	sub := h.subscriptions.Subscribe(id)
	if sub == nil {
		return positionstream.ErrClosed
	}
	defer sub.Close()

	// A concurrent finish can close the subscription while the trip is read.
	ctx := stream.Context()
	found, err := h.usecase.Execute(ctx, id)
	if err != nil {
		return err
	}
	if found.Status == trip.StatusCompleted {
		return trip.ErrCompleted
	}
	if err := stream.SendHeader(nil); err != nil {
		return err
	}

	sent := make(chan error, 1)
	go func() { sent <- sendPositions(stream, sub) }()

	// Returning the RPC lets grpc-go write the status and cancel the
	// transport stream, releasing Send if it is waiting for HTTP/2 flow control.
	select {
	case <-sub.Done():
		if sub.Err() == nil {
			return drainPositions(ctx, sent)
		}
	case <-ctx.Done():
		return ctx.Err()
	case err = <-sent:
	}
	if sub.Err() == positionstream.ErrOverflow {
		return positionstream.ErrOverflow
	}

	return err
}

func drainPositions(ctx context.Context, sent <-chan error) error {
	timer := time.NewTimer(finishDrainTimeout)
	defer timer.Stop()

	select {
	case err := <-sent:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func sendPositions(stream tripv1.TripService_WatchTripPositionsServer, sub *positionstream.Subscription) (err error) {
	defer func() {
		if recover() != nil {
			err = logging.ErrPanic
		}
	}()
	ctx := stream.Context()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case position, ok := <-sub.Updates():
			if !ok || sub.Err() != nil {
				return nil
			}
			if err := stream.Send(convert.PositionToProto(position)); err != nil {
				return err
			}
		}
	}
}
