package main

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/mvar0010/high-throughput-payments/internal/db"
)

func meta(orderID uuid.UUID) map[string]string {
	return map[string]string{"order_id": orderID.String()}
}

func (f *fixture) markCharged(t *testing.T, orderID uuid.UUID) {
	t.Helper()
	ctx := context.Background()
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.NewProcessedEventsRepo().MarkProcessed(ctx, tx, orderID, inventoryDeductedTopic, consumerGroupID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// Regression test for #36: the webhook arrives while the charge handler is
// still between its Stripe call and its commit. It must wait for the
// payment row, not acknowledge and drop the event.
func TestWebhookBeforePaymentCommit_WaitsForIt(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	orderID := uuid.New()

	// Stand in for HandleInventoryDeducted: lock held, Stripe called, not committed.
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := f.payments.LockOrder(ctx, tx, orderID); err != nil {
		t.Fatal(err)
	}

	done := make(chan int, 1)
	go func() { done <- f.postWebhook(t, "payment_intent.succeeded", "pi_early", meta(orderID)) }()
	select {
	case code := <-done:
		t.Fatalf("webhook returned %d before the payment row committed", code)
	case <-time.After(300 * time.Millisecond):
	}

	p := &db.Payment{OrderID: orderID, StripePaymentIntentID: "pi_early", ProductID: "iphone", Amount: 1000, Status: "pending"}
	if err := f.payments.Create(ctx, tx, p); err != nil {
		t.Fatal(err)
	}
	if _, err := db.NewProcessedEventsRepo().MarkProcessed(ctx, tx, orderID, inventoryDeductedTopic, consumerGroupID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	select {
	case code := <-done:
		if code != http.StatusOK {
			t.Fatalf("webhook status = %d, want 200", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("webhook still waiting after the payment row committed")
	}
	if got := f.status(t, orderID); got != "succeeded" {
		t.Errorf("payment status = %q, want succeeded", got)
	}
	if got := f.outboxCount(t, paymentCompletedType); got != 1 {
		t.Errorf("payment.completed events = %d, want 1", got)
	}
}

// The handler rolled back after Stripe accepted the charge, so no row
// exists yet. Stripe must be asked to retry, and the retry must succeed
// once the handler's own retry records the payment.
func TestWebhookForUnrecordedCharge_AsksStripeToRetry(t *testing.T) {
	f := newFixture(t)
	orderID := uuid.New()

	if code := f.postWebhook(t, "payment_intent.succeeded", "pi_late", meta(orderID)); code != http.StatusServiceUnavailable {
		t.Fatalf("webhook status = %d, want 503", code)
	}

	f.insertPayment(t, orderID, "pi_late", "pending")
	f.markCharged(t, orderID)

	if code := f.postWebhook(t, "payment_intent.succeeded", "pi_late", meta(orderID)); code != http.StatusOK {
		t.Fatalf("retried webhook status = %d, want 200", code)
	}
	if got := f.status(t, orderID); got != "succeeded" {
		t.Errorf("payment status = %q, want succeeded", got)
	}
}

// A decline is recorded as payment.failed with no payment row. Stripe's
// own payment_failed webhook for it must be acknowledged, not retried or
// published a second time.
func TestWebhookAfterDecline_IsIgnored(t *testing.T) {
	f := newFixture(t)
	orderID := uuid.New()
	f.markCharged(t, orderID)

	if code := f.postWebhook(t, "payment_intent.payment_failed", "pi_declined", meta(orderID)); code != http.StatusOK {
		t.Fatalf("webhook status = %d, want 200", code)
	}
	if got := f.outboxCount(t, paymentFailedType); got != 0 {
		t.Errorf("payment.failed events = %d, want 0", got)
	}
}
