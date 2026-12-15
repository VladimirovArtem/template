package create_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	"github.com/VladimirovArtem/template/internal/model"
	"github.com/VladimirovArtem/template/internal/usecase/trip/create"
)

func TestExecuteCommand(t *testing.T) {
	saveErr := errors.New("inbox insert failed")
	commitErr := errors.New("commit failed")
	for _, tt := range []struct {
		name        string
		duplicate   bool
		insertError error
		saveError   error
		commitError error
		wantErr     error
	}{
		{name: "created"},
		{name: "duplicate", duplicate: true},
		{name: "driver busy", insertError: trip.ErrDriverBusy, wantErr: trip.ErrDriverBusy},
		{name: "inbox write rollback", saveError: saveErr, wantErr: saveErr},
		{name: "commit rollback", commitError: commitErr, wantErr: commitErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo, tx := NewMocktripRepository(ctrl), NewMocktxManager(ctrl)
			inbox, observer := NewMockcommandRepository(ctrl), NewMocktripObserver(ctrl)
			ctx := t.Context()
			id, tripID := uuid.New(), uuid.New()
			input := model.CreateTripInput{UserID: uuid.New(), DriverID: uuid.New(), Price: 100}
			at := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
			prepared := trip.Trip{ID: tripID, UserID: input.UserID, DriverID: input.DriverID, Price: input.Price, Status: trip.StatusActive, StartedAt: at}
			stored := prepared
			stored.CreatedAt = at
			committed := false
			tx.EXPECT().Do(ctx, gomock.Any()).DoAndReturn(func(ctx context.Context, run func(context.Context) error) error {
				if err := run(ctx); err != nil {
					return err
				}
				committed = tt.commitError == nil
				return tt.commitError
			})
			lock := inbox.EXPECT().LockCommand(ctx, id).Return(tt.duplicate, nil)
			if !tt.duplicate {
				insert := repo.EXPECT().Insert(ctx, prepared).Return(stored, tt.insertError).After(lock)
				if tt.insertError == nil {
					history := repo.EXPECT().AddHistory(ctx, model.TripHistory{TripID: stored.ID, ToStatus: trip.StatusActive}).Return(nil).After(insert)
					inbox.EXPECT().SaveCommand(ctx, id, stored.ID).Return(tt.saveError).After(history)
				}
			}
			if tt.wantErr == nil && !tt.duplicate {
				observer.EXPECT().Created(ctx, stored.ID).Do(func(context.Context, uuid.UUID) {
					if !committed {
						t.Error("creation observed before the command transaction committed")
					}
				})
			}
			creator := create.New(repo, tx, func() uuid.UUID { return tripID }, func() time.Time { return at }, observer)
			duplicate, err := create.NewCommands(creator, inbox).Execute(ctx, id, input)
			if duplicate != tt.duplicate || !errors.Is(err, tt.wantErr) {
				t.Fatalf("duplicate=%v error=%v, want %v and %v", duplicate, err, tt.duplicate, tt.wantErr)
			}
		})
	}
}
