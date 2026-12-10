package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mvar0010/high-throughput-payments/internal/db"
	"github.com/mvar0010/high-throughput-payments/internal/dbtest"
)

func newOrderHandler(t *testing.T) (*OrderHandler, *pgxpool.Pool) {
	t.Helper()
	pool := dbtest.NewPool(t)
	return NewOrderHandler(db.NewOrdersRepo(pool), db.NewOutboxRepo(pool), db.NewPricesRepo()), pool
}

func postOrder(t *testing.T, h *OrderHandler, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.CreateOrder(rec, httptest.NewRequest(http.MethodPost, "/orders", bytes.NewBufferString(body)))
	return rec
}

func count(t *testing.T, pool *pgxpool.Pool, q string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), q).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Regression test for #5: a client sending its own amount is charged the
// listed price, both on the order and in the order.created event.
func TestCreateOrder_ChargesTheListedPrice(t *testing.T) {
	h, pool := newOrderHandler(t)

	rec := postOrder(t, h, `{"user_id": 1, "product_id": "iphone", "amount": 1}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	var order struct {
		Amount int64 `json:"amount"`
	}
	json.Unmarshal(rec.Body.Bytes(), &order)
	if order.Amount != 99900 {
		t.Errorf("order amount = %d, want 99900", order.Amount)
	}

	var eventAmount int64
	q := `SELECT (payload->>'amount')::bigint FROM outbox_events WHERE event_type = 'order.created'`
	if err := pool.QueryRow(context.Background(), q).Scan(&eventAmount); err != nil {
		t.Fatal(err)
	}
	if eventAmount != 99900 {
		t.Errorf("order.created amount = %d, want 99900", eventAmount)
	}
}

func TestCreateOrder_UnknownProductIsRejected(t *testing.T) {
	h, pool := newOrderHandler(t)

	rec := postOrder(t, h, `{"user_id": 1, "product_id": "nope", "amount": 1000}`)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
	if n := count(t, pool, `SELECT count(*) FROM orders`); n != 0 {
		t.Errorf("orders = %d, want 0", n)
	}
	if n := count(t, pool, `SELECT count(*) FROM outbox_events`); n != 0 {
		t.Errorf("outbox events = %d, want 0", n)
	}
}
