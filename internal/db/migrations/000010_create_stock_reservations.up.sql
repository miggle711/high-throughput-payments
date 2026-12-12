-- Owned by Inventory Service. One row per order that reached inventory.
-- 'deducted' means a unit was taken and can be put back once. 'released'
-- means it was put back, or the order was cancelled before it deducted.
CREATE TABLE stock_reservations (
    order_id UUID PRIMARY KEY,
    state TEXT NOT NULL CHECK (state IN ('deducted', 'released'))
);
