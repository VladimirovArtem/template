package create

import (
	"context"
	"fmt"
	"time"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	"github.com/VladimirovArtem/template/internal/model"
)

type Usecase struct {
	repo      positionRepository
	tx        txManager
	now       func() time.Time
	canceler  positionCanceler
	observer  positionObserver
	publisher positionPublisher
}

func New(repo positionRepository, tx txManager, now func() time.Time, canceler positionCanceler, observer positionObserver, publisher positionPublisher) *Usecase {
	return &Usecase{repo: repo, tx: tx, now: now, canceler: canceler, observer: observer, publisher: publisher}
}

func (u *Usecase) Execute(ctx context.Context, input model.CreatePositionInput) (trip.Position, error) {
	proposed := trip.Position{TripID: input.TripID, Coordinates: input.Coordinates, RecordedAt: input.RecordedAt.UTC()}
	if err := proposed.Validate(u.now()); err != nil {
		return trip.Position{}, fmt.Errorf("validate position: %w", err)
	}
	created, err := u.save(ctx, proposed)
	if err != nil {
		return trip.Position{}, fmt.Errorf("create position: %w", err)
	}
	u.canceler.Cancel(ctx, created.TripID)
	u.observer.Saved(ctx)
	return created, nil
}

func (u *Usecase) save(ctx context.Context, proposed trip.Position) (trip.Position, error) {
	if u.publisher != nil {
		unlock, err := u.publisher.LockTrip(ctx, proposed.TripID)
		if err != nil {
			return trip.Position{}, err
		}
		defer unlock()
	}
	var created trip.Position
	err := u.tx.Do(ctx, func(ctx context.Context) error {
		if err := u.repo.UpdateLastPositionAt(ctx, proposed.TripID, proposed.RecordedAt); err != nil {
			return fmt.Errorf("update trip for position: %w", err)
		}
		var err error
		created, err = u.repo.InsertPosition(ctx, proposed)
		if err != nil {
			return fmt.Errorf("save position: %w", err)
		}
		return nil
	})
	if err != nil {
		return trip.Position{}, err
	}
	if u.publisher != nil {
		u.publisher.Publish(created)
	}
	return created, nil
}
