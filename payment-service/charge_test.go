package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"github.com/stripe/stripe-go/v83"
)

type fakeCharger struct{ err error }

func (c *fakeCharger) CreateAndConfirmPaymentIntent(ctx context.Context, amountCents int64, orderID string) (*stripe.PaymentIntent, error) {
	if c.err != nil {
		return nil, c.err
	}
	return &stripe.PaymentIntent{ID: "pi_" + orderID}, nil
}

func orderCreated(t *testing.T, orderID uuid.UUID) kafka.Message {
	t.Helper()
	body, _ := json.Marshal(orderCreatedEvent{OrderID: orderID.String(), UserID: 1, ProductID: "iphone", Amount: 1000})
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

	if err := f.payment.HandleOrderCreated(context.Background(), orderCreated(t, orderID)); err != nil {
		t.Fatalf("handle order.created: %v", err)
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

			if err := f.payment.HandleOrderCreated(context.Background(), orderCreated(t, orderID)); err == nil {
				t.Fatal("want an error so the consumer retries, got nil")
			}
			if got := f.outboxCount(t, paymentFailedType); got != 0 {
				t.Errorf("payment.failed events = %d, want 0", got)
			}

			charger.err = nil // Stripe recovers, the consumer redelivers
			if err := f.payment.HandleOrderCreated(context.Background(), orderCreated(t, orderID)); err != nil {
				t.Fatalf("retry: %v", err)
			}
			if got := f.paymentRows(t, orderID); got != 1 {
				t.Errorf("payment rows = %d, want 1", got)
			}
		})
	}
}
