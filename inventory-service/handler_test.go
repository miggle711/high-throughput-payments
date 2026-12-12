package main

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"

	"github.com/mvar0010/high-throughput-payments/internal/db"
	"github.com/mvar0010/high-throughput-payments/internal/dbtest"
)

type fixture struct {
	pool *pgxpool.Pool
	h    *InventoryHandler
}

// newFixture seeds "widget" with the given stock.
func newFixture(t *testing.T, stock int) *fixture {
	t.Helper()
	pool := dbtest.NewPool(t)
	if _, err := pool.Exec(context.Background(), `INSERT INTO products (id, stock) VALUES ('widget', $1)`, stock); err != nil {
		t.Fatal(err)
	}
	h := NewInventoryHandler(pool, db.NewProductsRepo(), db.NewReservationsRepo(), db.NewProcessedEventsRepo(), db.NewOutboxRepo(pool), "inventory-service")
	return &fixture{pool: pool, h: h}
}

func (f *fixture) stock(t *testing.T) int {
	t.Helper()
	var n int
	if err := f.pool.QueryRow(context.Background(), `SELECT stock FROM products WHERE id = 'widget'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (f *fixture) events(t *testing.T, eventType string) int {
	t.Helper()
	var n int
	if err := f.pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox_events WHERE event_type = $1`, eventType).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (f *fixture) orderCreated(t *testing.T, orderID uuid.UUID) {
	t.Helper()
	body, _ := json.Marshal(orderCreatedEvent{OrderID: orderID.String(), UserID: 1, ProductID: "widget", Amount: 1234})
	if err := f.h.HandleOrderCreated(context.Background(), kafka.Message{Value: body}); err != nil {
		t.Fatalf("handle order.created: %v", err)
	}
}

func (f *fixture) compensate(t *testing.T, topic string, orderID uuid.UUID) {
	t.Helper()
	body, _ := json.Marshal(compensationEvent{OrderID: orderID.String(), ProductID: "widget"})
	if err := f.h.HandleCompensation(topic)(context.Background(), kafka.Message{Value: body}); err != nil {
		t.Fatalf("handle %s: %v", topic, err)
	}
}

// Payment Service charges on inventory.deducted, so an order without stock
// must publish inventory.failed and never inventory.deducted.
func TestOutOfStock_PublishesFailedNotDeducted(t *testing.T) {
	f := newFixture(t, 0)

	f.orderCreated(t, uuid.New())

	if got := f.events(t, inventoryFailedType); got != 1 {
		t.Errorf("inventory.failed events = %d, want 1", got)
	}
	if got := f.events(t, inventoryDeductedType); got != 0 {
		t.Errorf("inventory.deducted events = %d, want 0", got)
	}
}

// Payment Service has no amount of its own, so the event must carry it.
func TestDeducted_CarriesAmount(t *testing.T) {
	f := newFixture(t, 1)

	f.orderCreated(t, uuid.New())

	var amount int64
	q := `SELECT (payload->>'amount')::bigint FROM outbox_events WHERE event_type = $1`
	if err := f.pool.QueryRow(context.Background(), q, inventoryDeductedType).Scan(&amount); err != nil {
		t.Fatal(err)
	}
	if amount != 1234 {
		t.Errorf("inventory.deducted amount = %d, want 1234", amount)
	}
}

// Issue #34: cancelling an order that never deducted stock added a unit.
func TestCancelOutOfStockOrder_DoesNotRestock(t *testing.T) {
	for _, topic := range []string{orderCancelledTopic, paymentFailedTopic} {
		t.Run(topic, func(t *testing.T) {
			f := newFixture(t, 0)
			orderID := uuid.New()
			f.orderCreated(t, orderID)

			f.compensate(t, topic, orderID)

			if got := f.stock(t); got != 0 {
				t.Errorf("stock = %d, want 0", got)
			}
			if got := f.events(t, inventoryRestockedType); got != 0 {
				t.Errorf("inventory.restocked events = %d, want 0", got)
			}
		})
	}
}

// A charge that fails after the order was cancelled sends both events.
// Only one unit was taken, so only one may come back.
func TestPaymentFailedAndCancelled_RestocksOnce(t *testing.T) {
	f := newFixture(t, 1)
	orderID := uuid.New()
	f.orderCreated(t, orderID)
	if got := f.stock(t); got != 0 {
		t.Fatalf("stock after deduction = %d, want 0", got)
	}

	f.compensate(t, paymentFailedTopic, orderID)
	f.compensate(t, orderCancelledTopic, orderID)

	if got := f.stock(t); got != 1 {
		t.Errorf("stock = %d, want 1", got)
	}
	if got := f.events(t, inventoryRestockedType); got != 1 {
		t.Errorf("inventory.restocked events = %d, want 1", got)
	}
}

// The cancel can overtake order.created, since they are different topics.
// The order must then deduct nothing and publish nothing, so it is not
// charged and its unit is never taken.
func TestCancelBeforeDeduct_DeductsNothing(t *testing.T) {
	f := newFixture(t, 1)
	orderID := uuid.New()

	f.compensate(t, orderCancelledTopic, orderID)
	f.orderCreated(t, orderID)

	if got := f.stock(t); got != 1 {
		t.Errorf("stock = %d, want 1", got)
	}
	if got := f.events(t, inventoryDeductedType); got != 0 {
		t.Errorf("inventory.deducted events = %d, want 0", got)
	}
}
