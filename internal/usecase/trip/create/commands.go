package create

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	"github.com/VladimirovArtem/template/internal/model"
)

type Commands struct {
	create *Usecase
	repo   commandRepository
}

func NewCommands(create *Usecase, repo commandRepository) *Commands {
	return &Commands{create: create, repo: repo}
}

func (c *Commands) Execute(ctx context.Context, id uuid.UUID, input model.CreateTripInput) (duplicate bool, err error) {
	var created trip.Trip
	err = c.create.tx.Do(ctx, func(ctx context.Context) error {
		var err error
		duplicate, err = c.repo.LockCommand(ctx, id)
		if err != nil || duplicate {
			return err
		}
		proposed, err := c.create.prepare(input)
		if err != nil {
			return err
		}
		created, err = c.create.store(ctx, proposed)
		if err != nil {
			return err
		}
		return c.repo.SaveCommand(ctx, id, created.ID)
	})
	if err != nil {
		return false, fmt.Errorf("create trip from command: %w", err)
	}
	if !duplicate {
		c.create.observer.Created(ctx, created.ID)
	}
	return duplicate, nil
}
