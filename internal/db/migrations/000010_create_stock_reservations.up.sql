-- Owned by Inventory Service. One row per order that reached inventory.
-- 'deducted' means a unit was taken and can be put back once. 'released'
-- means it was put back, or the order was cancelled before it deducted.
CREATE TABLE stock_reservations (
    order_id UUID PRIMARY KEY,
    state TEXT NOT NULL CHECK (state IN ('deducted', 'released'))
);

-- Orders deducted before this table existed. Without these rows a later
-- cancel or failed payment would find nothing to restock.
INSERT INTO stock_reservations (order_id, state)
SELECT DISTINCT (payload->>'order_id')::uuid, 'deducted'
FROM outbox_events
WHERE event_type = 'inventory.deducted';

UPDATE stock_reservations SET state = 'released'
WHERE order_id IN (
    SELECT (payload->>'order_id')::uuid
    FROM outbox_events
    WHERE event_type = 'inventory.restocked');
