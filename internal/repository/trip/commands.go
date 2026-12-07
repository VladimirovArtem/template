package trip

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/VladimirovArtem/template/internal/infra/postgres/transaction"
)

var errCommandTransaction = errors.New("processed commands require a transaction")

func (r *Repository) LockCommand(ctx context.Context, id uuid.UUID) (bool, error) {
	tx, ok := transaction.FromContext(ctx)
	if !ok {
		return false, errCommandTransaction
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", id.String()); err != nil {
		return false, fmt.Errorf("lock command: %w", err)
	}
	// A separate statement sees a duplicate committed by the previous lock holder.
	var processed bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM processed_commands WHERE command_id = $1)", id).Scan(&processed); err != nil {
		return false, fmt.Errorf("check processed command: %w", err)
	}
	return processed, nil
}

func (r *Repository) SaveCommand(ctx context.Context, commandID, tripID uuid.UUID) error {
	tx, ok := transaction.FromContext(ctx)
	if !ok {
		return errCommandTransaction
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	if _, err := tx.Exec(ctx, "INSERT INTO processed_commands (command_id, trip_id) VALUES ($1, $2)", commandID, tripID); err != nil {
		return fmt.Errorf("insert processed command: %w", err)
	}
	return nil
}
