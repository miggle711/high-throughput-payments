package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"

	"github.com/mvar0010/high-throughput-payments/internal/db"
	"github.com/mvar0010/high-throughput-payments/internal/models"
)

type statusFixture struct {
	orders *OrderHandler
	status *StatusHandler
	pool   *pgxpool.Pool
}

func newStatusFixture(t *testing.T) *statusFixture {
	t.Helper()
	h, pool := newOrderHandler(t)
	return &statusFixture{orders: h, status: NewStatusHandler(db.NewOrdersRepo(pool)), pool: pool}
}

func (f *statusFixture) newOrder(t *testing.T) uuid.UUID {
	t.Helper()
	rec := postOrder(t, f.orders, `{"user_id": 1, "product_id": "iphone"}`)
	var o models.Order
	if err := json.Unmarshal(rec.Body.Bytes(), &o); err != nil {
		t.Fatal(err)
	}
	return o.ID
}

func (f *statusFixture) get(t *testing.T, id uuid.UUID) models.OrderStatus {
	t.Helper()
	var s models.OrderStatus
	if err := f.pool.QueryRow(context.Background(), `SELECT status FROM orders WHERE id = $1`, id).Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}

// deliver runs the handler a topic is subscribed with, as the consumer would.
func (f *statusFixture) deliver(t *testing.T, topic string, id uuid.UUID) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"order_id": id.String(), "product_id": "iphone"})
	for _, s := range statusSubscriptions(f.status) {
		if s.Topic == topic {
			if err := s.Handler(context.Background(), kafka.Message{Topic: topic, Value: body}); err != nil {
				t.Fatalf("handle %s: %v", topic, err)
			}
			return
		}
	}
	t.Fatalf("no subscription for %s", topic)
}

func (f *statusFixture) cancel(t *testing.T, id uuid.UUID) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/orders/"+id.String()+"/cancel", nil)
	req.SetPathValue("id", id.String())
	rec := httptest.NewRecorder()
	f.orders.CancelOrder(rec, req)
	return rec
}

// Issue #35: each payment outcome must show on the order.
func TestPaymentOutcomes_UpdateTheOrder(t *testing.T) {
	cases := []struct {
		name  string
		steps []string
		want  models.OrderStatus
	}{
		{"payment completed", []string{paymentCompletedTopic}, models.OrderStatusPaid},
		{"payment failed", []string{paymentFailedTopic}, models.OrderStatusFailed},
		{"out of stock", []string{inventoryFailedTopic}, models.OrderStatusFailed},
	}
	f := newStatusFixture(t)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			id := f.newOrder(t)
			for _, topic := range c.steps {
				f.deliver(t, topic, id)
			}
			if got := f.get(t, id); got != c.want {
				t.Errorf("status = %s, want %s", got, c.want)
			}
		})
	}
}

// Issue #35: a late or duplicate event must not move an order backwards.
func TestLateEvents_CannotMoveOrderBackwards(t *testing.T) {
	f := newStatusFixture(t)

	t.Run("completed after cancel stays cancelled", func(t *testing.T) {
		id := f.newOrder(t)
		f.cancel(t, id)
		f.deliver(t, paymentCompletedTopic, id)
		if got := f.get(t, id); got != models.OrderStatusCancelled {
			t.Errorf("status = %s, want cancelled", got)
		}
	})
	t.Run("failed after paid stays paid", func(t *testing.T) {
		id := f.newOrder(t)
		f.deliver(t, paymentCompletedTopic, id)
		f.deliver(t, paymentFailedTopic, id)
		if got := f.get(t, id); got != models.OrderStatusPaid {
			t.Errorf("status = %s, want paid", got)
		}
	})
	t.Run("completed after failed stays failed", func(t *testing.T) {
		id := f.newOrder(t)
		f.deliver(t, inventoryFailedTopic, id)
		f.deliver(t, paymentCompletedTopic, id)
		if got := f.get(t, id); got != models.OrderStatusFailed {
			t.Errorf("status = %s, want failed", got)
		}
	})
	t.Run("duplicate completed is harmless", func(t *testing.T) {
		id := f.newOrder(t)
		f.deliver(t, paymentCompletedTopic, id)
		f.deliver(t, paymentCompletedTopic, id)
		if got := f.get(t, id); got != models.OrderStatusPaid {
			t.Errorf("status = %s, want paid", got)
		}
	})
	t.Run("refunded needs a cancel first", func(t *testing.T) {
		id := f.newOrder(t)
		f.deliver(t, paymentCompletedTopic, id)
		f.deliver(t, paymentRefundedTopic, id)
		if got := f.get(t, id); got != models.OrderStatusPaid {
			t.Errorf("status = %s, want paid", got)
		}
	})
	t.Run("event for an unknown order is dropped", func(t *testing.T) {
		f.deliver(t, paymentCompletedTopic, uuid.New())
	})
}

// Decision on #35: a paid order can be cancelled, which makes Payment
// Service refund it, and the order ends refunded.
func TestCancelPaidOrder_IsAcceptedAndEndsRefunded(t *testing.T) {
	f := newStatusFixture(t)
	id := f.newOrder(t)
	f.deliver(t, paymentCompletedTopic, id)

	rec := f.cancel(t, id)
	if rec.Code != http.StatusOK {
		t.Fatalf("cancel status = %d, want 200, body %s", rec.Code, rec.Body.String())
	}
	if got := f.get(t, id); got != models.OrderStatusCancelled {
		t.Errorf("status after cancel = %s, want cancelled", got)
	}
	if n := count(t, f.pool, `SELECT count(*) FROM outbox_events WHERE event_type = 'order.cancelled'`); n != 1 {
		t.Errorf("order.cancelled events = %d, want 1", n)
	}

	f.deliver(t, paymentRefundedTopic, id)
	if got := f.get(t, id); got != models.OrderStatusRefunded {
		t.Errorf("status after refund = %s, want refunded", got)
	}
}

func TestCancel_RejectedOnceAnOrderIsFinal(t *testing.T) {
	f := newStatusFixture(t)
	for name, topic := range map[string]string{"failed": paymentFailedTopic} {
		t.Run(name, func(t *testing.T) {
			id := f.newOrder(t)
			f.deliver(t, topic, id)
			if rec := f.cancel(t, id); rec.Code != http.StatusConflict {
				t.Errorf("cancel status = %d, want 409", rec.Code)
			}
		})
	}
	t.Run("cancelled twice", func(t *testing.T) {
		id := f.newOrder(t)
		f.cancel(t, id)
		if rec := f.cancel(t, id); rec.Code != http.StatusConflict {
			t.Errorf("second cancel status = %d, want 409", rec.Code)
		}
	})
}
