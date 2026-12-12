package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"

	"github.com/mvar0010/high-throughput-payments/internal/db"
	appkafka "github.com/mvar0010/high-throughput-payments/internal/kafka"
	"github.com/mvar0010/high-throughput-payments/internal/models"
	"github.com/mvar0010/high-throughput-payments/internal/outbox"
)

const (
	consumerGroupID = "order-service"

	paymentCompletedTopic = "payment.completed"
	paymentFailedTopic    = "payment.failed"
	paymentRefundedTopic  = "payment.refunded"
	inventoryFailedTopic  = "inventory.failed"
)

// StatusHandler keeps an order's status in step with what the other
// services report. It does not use processed_events: every change is guarded
// by the order's current status (see OrdersRepo.Transition), so a duplicate
// or late event changes nothing.
type StatusHandler struct {
	repo *db.OrdersRepo
}

func NewStatusHandler(repo *db.OrdersRepo) *StatusHandler {
	return &StatusHandler{repo: repo}
}

// statusEvent is what every consumed topic carries that matters here.
type statusEvent struct {
	OrderID string `json:"order_id"`
}

// Handle returns a handler that moves an order to `to` if it is in one of
// `from`. An event for an order in any other state is dropped, so a late
// payment.completed cannot undo a cancel and a late payment.failed cannot
// undo a payment.
func (h *StatusHandler) Handle(to models.OrderStatus, from ...models.OrderStatus) appkafka.Handler {
	return func(ctx context.Context, msg kafka.Message) error {
		var event statusEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			return appkafka.Permanent(fmt.Errorf("order_status: unmarshal: %w", err))
		}
		id, err := uuid.Parse(event.OrderID)
		if err != nil {
			return appkafka.Permanent(fmt.Errorf("order_status: invalid order_id: %w", err))
		}

		tx, err := h.repo.BeginTx(ctx)
		if err != nil {
			return fmt.Errorf("order_status: begin tx: %w", err)
		}
		defer tx.Rollback(ctx)

		_, err = h.repo.Transition(ctx, tx, id, to, from...)
		if errors.Is(err, db.ErrTransitionRejected) {
			log.Printf("order-service: order %s not moved to %s, ignoring %s", id, to, msg.Topic)
			return nil
		}
		if err != nil {
			return fmt.Errorf("order_status: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("order_status: commit: %w", err)
		}
		log.Printf("order-service: order %s is now %s", id, to)
		return nil
	}
}

// statusSubscriptions lists the topics that change an order's status.
func statusSubscriptions(h *StatusHandler) []appkafka.Subscription {
	return []appkafka.Subscription{
		{Topic: paymentCompletedTopic, Partitions: outbox.DefaultPartitions, Handler: h.Handle(models.OrderStatusPaid, models.OrderStatusPending)},
		{Topic: paymentFailedTopic, Partitions: outbox.DefaultPartitions, Handler: h.Handle(models.OrderStatusFailed, models.OrderStatusPending)},
		{Topic: inventoryFailedTopic, Partitions: outbox.DefaultPartitions, Handler: h.Handle(models.OrderStatusFailed, models.OrderStatusPending)},
		{Topic: paymentRefundedTopic, Partitions: outbox.DefaultPartitions, Handler: h.Handle(models.OrderStatusRefunded, models.OrderStatusCancelled)},
	}
}
