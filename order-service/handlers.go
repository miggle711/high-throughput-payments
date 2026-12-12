package main

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/google/uuid"

	"github.com/mvar0010/high-throughput-payments/internal/db"
	"github.com/mvar0010/high-throughput-payments/internal/models"
)

const (
	orderCreatedTopic   = "order.created"
	orderCancelledTopic = "order.cancelled"
)

type OrderHandler struct {
	repo   *db.OrdersRepo
	outbox *db.OutboxRepo
	prices *db.PricesRepo
}

func NewOrderHandler(repo *db.OrdersRepo, outbox *db.OutboxRepo, prices *db.PricesRepo) *OrderHandler {
	return &OrderHandler{repo: repo, outbox: outbox, prices: prices}
}

// createOrderRequest has no amount: the price comes from the prices table.
// An amount sent by the client is ignored.
type createOrderRequest struct {
	UserID    int64  `json:"user_id"`
	ProductID string `json:"product_id"`
}

type orderCreatedEvent struct {
	OrderID   uuid.UUID `json:"order_id"`
	UserID    int64     `json:"user_id"`
	ProductID string    `json:"product_id"`
	Amount    int64     `json:"amount"`
}

type orderCancelledEvent struct {
	OrderID   uuid.UUID `json:"order_id"`
	ProductID string    `json:"product_id"`
}

func (h *OrderHandler) CreateOrder(w http.ResponseWriter, r *http.Request) {
	var req createOrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if req.UserID <= 0 || req.ProductID == "" {
		writeError(w, http.StatusBadRequest, "user_id and product_id are required")
		return
	}

	ctx := r.Context()

	tx, err := h.repo.BeginTx(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to create order")
		return
	}
	defer tx.Rollback(ctx) // does nothing if Commit already succeeded

	price, err := h.prices.Get(ctx, tx, req.ProductID)
	if errors.Is(err, db.ErrProductNotFound) {
		writeError(w, http.StatusNotFound, "product not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to create order")
		return
	}

	order := &models.Order{
		UserID:    req.UserID,
		ProductID: req.ProductID,
		Amount:    price,
		Status:    models.OrderStatusPending,
	}

	if err := h.repo.Create(ctx, tx, order); err != nil {
		writeError(w, http.StatusInternalServerError, "failed to create order")
		return
	}

	event := orderCreatedEvent{
		OrderID:   order.ID,
		UserID:    order.UserID,
		ProductID: order.ProductID,
		Amount:    order.Amount,
	}
	// partition key is order_id: keeps all events for one order ordered,
	// per the doc's Kafka partitioning guidance.
	if err := h.outbox.Insert(ctx, tx, orderCreatedTopic, order.ID.String(), orderCreatedTopic, event); err != nil {
		writeError(w, http.StatusInternalServerError, "failed to create order")
		return
	}

	if err := tx.Commit(ctx); err != nil {
		writeError(w, http.StatusInternalServerError, "failed to create order")
		return
	}

	writeJSON(w, http.StatusCreated, order)
}

func (h *OrderHandler) GetOrder(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid order id")
		return
	}

	order, err := h.repo.GetByID(r.Context(), id)
	if errors.Is(err, db.ErrOrderNotFound) {
		writeError(w, http.StatusNotFound, "order not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to fetch order")
		return
	}

	writeJSON(w, http.StatusOK, order)
}

func (h *OrderHandler) CancelOrder(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid order id")
		return
	}

	ctx := r.Context()

	existing, err := h.repo.GetByID(ctx, id)
	if errors.Is(err, db.ErrOrderNotFound) {
		writeError(w, http.StatusNotFound, "order not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to cancel order")
		return
	}
	if !cancellable(existing.Status) {
		writeError(w, http.StatusConflict, "order cannot be cancelled in status "+string(existing.Status))
		return
	}

	tx, err := h.repo.BeginTx(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to cancel order")
		return
	}
	defer tx.Rollback(ctx)

	order, err := h.repo.Transition(ctx, tx, id, models.OrderStatusCancelled, models.OrderStatusPending, models.OrderStatusPaid)
	if errors.Is(err, db.ErrTransitionRejected) {
		// Lost a race with another writer (e.g. a payment failure just
		// marked this order failed) between the check above and this update.
		writeError(w, http.StatusConflict, "order cannot be cancelled")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to cancel order")
		return
	}

	event := orderCancelledEvent{OrderID: order.ID, ProductID: order.ProductID}
	if err := h.outbox.Insert(ctx, tx, orderCancelledTopic, order.ID.String(), orderCancelledTopic, event); err != nil {
		writeError(w, http.StatusInternalServerError, "failed to cancel order")
		return
	}

	if err := tx.Commit(ctx); err != nil {
		writeError(w, http.StatusInternalServerError, "failed to cancel order")
		return
	}

	writeJSON(w, http.StatusOK, order)
}

// cancellable reports whether an order in status can still be cancelled. A
// paid order can: the cancel makes Payment Service refund it.
func cancellable(status models.OrderStatus) bool {
	return status == models.OrderStatusPending || status == models.OrderStatusPaid
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}
