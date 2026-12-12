package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"github.com/stripe/stripe-go/v83"

	appkafka "github.com/mvar0010/high-throughput-payments/internal/kafka"
)

type fakeCharger struct{ err error }

func (c *fakeCharger) CreateAndConfirmPaymentIntent(ctx context.Context, amountCents int64, orderID string) (*stripe.PaymentIntent, error) {
	if c.err != nil {
		return nil, c.err
	}
	return &stripe.PaymentIntent{ID: "pi_" + orderID}, nil
}

func inventoryDeducted(t *testing.T, orderID uuid.UUID) kafka.Message {
	t.Helper()
	body, _ := json.Marshal(inventoryDeductedEvent{OrderID: orderID.String(), ProductID: "iphone", Amount: 1000})
	return kafka.Message{Value: body}
}

func (f *fixture) paymentRows(t *testing.T, orderID uuid.UUID) int {
	t.Helper()
	var n int
	if err := f.pool.QueryRow(context.Background(), `SELECT count(*) FROM payments WHERE order_id = $1`, orderID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestCardDecline_PublishesPaymentFailed(t *testing.T) {
	f := newFixture(t)
	f.payment.stripe = &fakeCharger{err: &stripe.Error{Type: stripe.ErrorTypeCard, HTTPStatusCode: 402}}
	orderID := uuid.New()

	if err := f.payment.HandleInventoryDeducted(context.Background(), inventoryDeducted(t, orderID)); err != nil {
		t.Fatalf("handle inventory.deducted: %v", err)
	}
	if got := f.outboxCount(t, paymentFailedType); got != 1 {
		t.Errorf("payment.failed events = %d, want 1", got)
	}
}

// Anything that is not Stripe's final answer must publish nothing and leave
// the order to be retried, then charge normally once Stripe recovers.
func TestStripeUnavailable_RetriesInsteadOfFailing(t *testing.T) {
	cases := map[string]error{
		"network error": errors.New("connection reset by peer"),
		"stripe 500":    &stripe.Error{Type: stripe.ErrorTypeAPI, HTTPStatusCode: 500},
		"rate limited":  &stripe.Error{Type: stripe.ErrorTypeInvalidRequest, HTTPStatusCode: 429},
		"bad api key":   &stripe.Error{Type: stripe.ErrorTypeInvalidRequest, HTTPStatusCode: 401},
	}
	f := newFixture(t)
	for name, stripeErr := range cases {
		t.Run(name, func(t *testing.T) {
			orderID := uuid.New()
			charger := &fakeCharger{err: stripeErr}
			f.payment.stripe = charger

			if err := f.payment.HandleInventoryDeducted(context.Background(), inventoryDeducted(t, orderID)); err == nil {
				t.Fatal("want an error so the consumer retries, got nil")
			}
			if got := f.outboxCount(t, paymentFailedType); got != 0 {
				t.Errorf("payment.failed events = %d, want 0", got)
			}

			charger.err = nil // Stripe recovers, the consumer redelivers
			if err := f.payment.HandleInventoryDeducted(context.Background(), inventoryDeducted(t, orderID)); err != nil {
				t.Fatalf("retry: %v", err)
			}
			if got := f.paymentRows(t, orderID); got != 1 {
				t.Errorf("payment rows = %d, want 1", got)
			}
		})
	}
}

// Issue #34: an order without stock must never be charged. Payment Service
// only acts on inventory.deducted, so it must not subscribe to order.created,
// which arrives whether or not stock exists.
func TestSubscriptions_ChargeOnlyAfterInventoryDeducted(t *testing.T) {
	topics := map[string]bool{}
	for _, s := range subscriptions(&PaymentHandler{}) {
		topics[s.Topic] = true
	}
	if !topics["inventory.deducted"] {
		t.Error("not subscribed to inventory.deducted")
	}
	if topics["order.created"] {
		t.Error("subscribed to order.created, which would charge orders without stock")
	}
}

// The first start on the new topic replays its backlog. Orders the old
// handler charged or declined under order.created must not be charged again.
// stripe is nil in this fixture, so reaching the charge call would panic.
func TestReplayedLegacyOrder_IsNotChargedAgain(t *testing.T) {
	f := newFixture(t)
	orderID := uuid.New()
	ctx := context.Background()

	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.payment.processedEvents.MarkProcessed(ctx, tx, orderID, "order.created", "payment-service"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	if err := f.payment.HandleInventoryDeducted(ctx, inventoryDeducted(t, orderID)); err != nil {
		t.Fatalf("handle inventory.deducted: %v", err)
	}
	if got := f.paymentRows(t, orderID); got != 0 {
		t.Errorf("payment rows = %d, want 0", got)
	}
}

// Messages written before the event carried an amount must go to the dead
// letter topic, not charge Stripe zero.
func TestMissingAmount_IsPermanent(t *testing.T) {
	f := newFixture(t)
	body, _ := json.Marshal(map[string]string{"order_id": uuid.NewString(), "product_id": "iphone"})

	err := f.payment.HandleInventoryDeducted(context.Background(), kafka.Message{Value: body})
	if err == nil {
		t.Fatal("want an error, got nil")
	}
	if !appkafka.IsPermanent(err) {
		t.Errorf("error is not permanent, so the consumer would retry it forever: %v", err)
	}
}
