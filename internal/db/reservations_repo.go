package db

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ReservationsRepo records which orders hold a unit of stock, so stock is
// only put back for an order that actually deducted it, and only once.
type ReservationsRepo struct{}

func NewReservationsRepo() *ReservationsRepo {
	return &ReservationsRepo{}
}

// Reserve records that orderID is about to deduct stock. It returns false if
// the order was already released, meaning it was cancelled before it got
// here, and so must not deduct.
func (r *ReservationsRepo) Reserve(ctx context.Context, tx pgx.Tx, orderID uuid.UUID) (bool, error) {
	const q = `
		INSERT INTO stock_reservations (order_id, state)
		VALUES ($1, 'deducted')
		ON CONFLICT (order_id) DO NOTHING`

	tag, err := tx.Exec(ctx, q, orderID)
	if err != nil {
		return false, fmt.Errorf("reservations_repo: reserve: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// Forget removes the reservation of an order whose deduction failed, since
// no unit was taken.
func (r *ReservationsRepo) Forget(ctx context.Context, tx pgx.Tx, orderID uuid.UUID) error {
	if _, err := tx.Exec(ctx, `DELETE FROM stock_reservations WHERE order_id = $1`, orderID); err != nil {
		return fmt.Errorf("reservations_repo: forget: %w", err)
	}
	return nil
}

// Release marks orderID released and reports whether a unit was deducted
// and is now owed back. Each order reports true at most once. An order with
// no reservation is recorded as released, so a deduction that arrives later
// sees it and skips.
func (r *ReservationsRepo) Release(ctx context.Context, tx pgx.Tx, orderID uuid.UUID) (bool, error) {
	// Insert first: if a concurrent Reserve for this order is uncommitted,
	// this waits for it, so the update below sees its row.
	const insert = `
		INSERT INTO stock_reservations (order_id, state)
		VALUES ($1, 'released')
		ON CONFLICT (order_id) DO NOTHING`
	if _, err := tx.Exec(ctx, insert, orderID); err != nil {
		return false, fmt.Errorf("reservations_repo: release: %w", err)
	}

	const update = `
		UPDATE stock_reservations SET state = 'released'
		WHERE order_id = $1 AND state = 'deducted'`
	tag, err := tx.Exec(ctx, update, orderID)
	if err != nil {
		return false, fmt.Errorf("reservations_repo: release: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}
