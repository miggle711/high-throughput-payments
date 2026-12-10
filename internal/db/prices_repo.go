package db

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

var ErrProductNotFound = errors.New("product not found")

// PricesRepo reads Order Service's own price list, so the amount charged
// is set by the server, never by the client.
type PricesRepo struct{}

func NewPricesRepo() *PricesRepo {
	return &PricesRepo{}
}

// Get returns productID's price in cents, read within tx.
func (r *PricesRepo) Get(ctx context.Context, tx pgx.Tx, productID string) (int64, error) {
	var cents int64
	err := tx.QueryRow(ctx, `SELECT price_cents FROM prices WHERE product_id = $1`, productID).Scan(&cents)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrProductNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("prices_repo: get: %w", err)
	}
	return cents, nil
}
