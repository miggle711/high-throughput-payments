package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"github.com/stripe/stripe-go/v83"

	"github.com/google/uuid"

	"github.com/mvar0010/high-throughput-payments/internal/db"
	appkafka "github.com/mvar0010/high-throughput-payments/internal/kafka"
	"github.com/mvar0010/high-throughput-payments/internal/resilientstripe"
)

const (
	inventoryDeductedTopic = "inventory.deducted"
	orderCancelledTopic    = "order.cancelled"

	// legacyChargeTopic is what Payment Service charged on before it moved to
	// inventory.deducted. Orders it handled must not be charged again.
	legacyChargeTopic = "order.created"
)

// inventoryDeductedEvent is what Payment Service charges on: stock is
// already held, and the event carries the amount to charge.
type inventoryDeductedEvent struct {
	OrderID   string `json:"order_id"`
	ProductID string `json:"product_id"`
	Amount    int64  `json:"amount"`
}

// charger is the part of the resilient Stripe client used for charging.
type charger interface {
	CreateAndConfirmPaymentIntent(ctx context.Context, amountCents int64, orderID string) (*stripe.PaymentIntent, error)
}

type PaymentHandler struct {
	pool            *pgxpool.Pool
	payments        *db.PaymentsRepo
	processedEvents *db.ProcessedEventsRepo
	outbox          *db.OutboxRepo
	stripe          charger
	refunder        *refunder
	consumerGroupID string
}

func NewPaymentHandler(pool *pgxpool.Pool, payments *db.PaymentsRepo, processedEvents *db.ProcessedEventsRepo, outbox *db.OutboxRepo, stripe *resilientstripe.Client, consumerGroupID string) *PaymentHandler {
	return &PaymentHandler{pool: pool, payments: payments, processedEvents: processedEvents, outbox: outbox, stripe: stripe, refunder: &refunder{stripe: stripe, payments: payments, outbox: outbox}, consumerGroupID: consumerGroupID}
}

// HandleInventoryDeducted creates and confirms a Stripe PaymentIntent for
// the order, then records it locally as pending. It runs only once stock is
// held, so an order without stock is never charged. The actual outcome
// (succeeded or failed) is only known once Stripe calls the webhook, so no
// payment.completed event is published from here. Safe to call more than
// once for the same order since processedEvents.MarkProcessed skips any
// order already handled.
func (h *PaymentHandler) HandleInventoryDeducted(ctx context.Context, msg kafka.Message) error {
	var event inventoryDeductedEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return appkafka.Permanent(fmt.Errorf("payment_handler: unmarshal inventory.deducted: %w", err))
	}

	orderID, err := uuid.Parse(event.OrderID)
	if err != nil {
		return appkafka.Permanent(fmt.Errorf("payment_handler: invalid order_id: %w", err))
	}

	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("payment_handler: begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	isNew, err := h.processedEvents.MarkProcessed(ctx, tx, orderID, inventoryDeductedTopic, h.consumerGroupID)
	if err != nil {
		return fmt.Errorf("payment_handler: mark processed: %w", err)
	}
	if !isNew {
		log.Printf("payment: order %s already processed, skipping", event.OrderID)
		return nil
	}

	// Serialize against HandleOrderCancelled so a cancel cannot slip in
	// between this check and the payment row insert below.
	if err := h.payments.LockOrder(ctx, tx, orderID); err != nil {
		return fmt.Errorf("payment_handler: %w", err)
	}
	cancelled, err := h.payments.IsCancelled(ctx, tx, orderID)
	if err != nil {
		return fmt.Errorf("payment_handler: %w", err)
	}
	if cancelled {
		// Cancelled before we charged: skip the charge entirely. Committing
		// keeps the processed_events mark so redelivery stays a no-op.
		log.Printf("payment: order %s already cancelled, not charging", event.OrderID)
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("payment_handler: commit: %w", err)
		}
		return nil
	}

	// A consumer group that subscribes to a topic starts from its first
	// message, so the backlog of inventory.deducted replays orders the old
	// handler already charged or declined. Skip them.
	handled, err := h.processedEvents.IsProcessed(ctx, tx, orderID, legacyChargeTopic, h.consumerGroupID)
	if err != nil {
		return fmt.Errorf("payment_handler: %w", err)
	}
	if handled {
		log.Printf("payment: order %s was handled before the move to inventory.deducted, skipping", event.OrderID)
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("payment_handler: commit: %w", err)
		}
		return nil
	}

	// Messages already on inventory.deducted when this consumer started were
	// written before it carried an amount. Charging one would send Stripe a
	// zero amount, so send it to the dead letter topic instead.
	if event.Amount <= 0 {
		return appkafka.Permanent(fmt.Errorf("payment_handler: inventory.deducted for order %s has no amount", event.OrderID))
	}

	pi, stripeErr := h.stripe.CreateAndConfirmPaymentIntent(ctx, event.Amount, event.OrderID)
	if stripeErr != nil && !resilientstripe.IsFinal(stripeErr) {
		// Stripe's answer is unknown: an outage, a timeout, an open circuit,
		// or our own credentials being rejected. Failing the order would be
		// wrong, so return an error. The transaction (including
		// MarkProcessed above) rolls back and the consumer retries the same
		// message. The charge uses an idempotency key, so a retry after a
		// timeout cannot charge twice.
		if resilientstripe.IsOperatorError(stripeErr) {
			log.Printf("payment: ACTION NEEDED: Stripe rejected our credentials, check STRIPE_SECRET_KEY and its permissions. Order %s is waiting: %v", event.OrderID, stripeErr)
		}
		return fmt.Errorf("payment_handler: stripe unavailable for order %s, will retry: %w", event.OrderID, stripeErr)
	}
	if stripeErr != nil {
		// A card decline, or a request Stripe rejects as invalid for this
		// order. Retrying cannot change it, so record it and publish
		// payment.failed so the rest of the system reacts consistently.
		log.Printf("payment: stripe refused order %s: %v", event.OrderID, stripeErr)

		if err := h.outbox.Insert(ctx, tx, paymentFailedType, event.OrderID, paymentFailedType, paymentEvent{OrderID: event.OrderID, ProductID: event.ProductID}); err != nil {
			return fmt.Errorf("payment_handler: insert payment.failed outbox event: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("payment_handler: commit: %w", err)
		}
		return nil
	}

	payment := &db.Payment{
		OrderID:               orderID,
		StripePaymentIntentID: pi.ID,
		ProductID:             event.ProductID,
		Amount:                event.Amount,
		Status:                "pending",
	}
	if err := h.payments.Create(ctx, tx, payment); err != nil {
		return fmt.Errorf("payment_handler: record payment: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("payment_handler: commit: %w", err)
	}

	log.Printf("payment: created payment intent %s for order %s", pi.ID, event.OrderID)
	return nil
}

type orderCancelledEvent struct {
	OrderID string `json:"order_id"`
}

// HandleOrderCancelled records the cancel and refunds if the order was
// already charged. It covers the ordering where the charge succeeded before
// the cancel arrived. When the charge is still pending (webhook not yet
// received), recording the cancel is enough: the webhook handler checks it
// and refunds. When no payment exists yet, HandleInventoryDeducted sees the
// cancel and skips the charge. The advisory lock and payment row lock make
// these three cases mutually exclusive.
func (h *PaymentHandler) HandleOrderCancelled(ctx context.Context, msg kafka.Message) error {
	var event orderCancelledEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return appkafka.Permanent(fmt.Errorf("payment_handler: unmarshal order.cancelled: %w", err))
	}
	orderID, err := uuid.Parse(event.OrderID)
	if err != nil {
		return appkafka.Permanent(fmt.Errorf("payment_handler: invalid order_id: %w", err))
	}

	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("payment_handler: begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	isNew, err := h.processedEvents.MarkProcessed(ctx, tx, orderID, orderCancelledTopic, h.consumerGroupID)
	if err != nil {
		return fmt.Errorf("payment_handler: mark processed: %w", err)
	}
	if !isNew {
		return nil
	}

	if err := h.payments.LockOrder(ctx, tx, orderID); err != nil {
		return fmt.Errorf("payment_handler: %w", err)
	}
	if err := h.payments.MarkCancelled(ctx, tx, orderID); err != nil {
		return fmt.Errorf("payment_handler: %w", err)
	}

	payment, err := h.payments.GetByOrderIDForUpdate(ctx, tx, orderID)
	if err != nil && !errors.Is(err, db.ErrPaymentNotFound) {
		return fmt.Errorf("payment_handler: %w", err)
	}
	if err == nil && payment.Status == "succeeded" {
		if err := h.refunder.refund(ctx, tx, orderID, payment.ProductID, payment.StripePaymentIntentID); err != nil {
			return fmt.Errorf("payment_handler: %w", err)
		}
		log.Printf("payment: refunded order %s cancelled after charge", event.OrderID)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("payment_handler: commit: %w", err)
	}
	return nil
}
