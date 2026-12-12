# Load Test Results

Two 60 second runs at 50 concurrent users (spawn rate 10/s) against Order Service, using the traffic mix in `loadtest/locustfile.py`: 70% order creation, 25% status checks, 5% cancellations.

## Baseline: Order Service only, nothing consuming its events

No Inventory Service or Payment Service running. Orders are accepted and written to Postgres, but never processed further; `order.created` events accumulate unconsumed in the outbox.

| Endpoint | Requests | Req/s | P50 | P95 | P99 |
|---|---|---|---|---|---|
| POST /orders | 3322 | 55.6 | 5ms | 320ms | 1200ms |
| GET /orders/{id} | 1142 | 19.1 | 3ms | 230ms | 730ms |
| POST /orders/{id}/cancel | 236 | 4.0 | 6ms | 730ms | 1600ms |
| **Aggregate** | 4700 | 78.7 | 5ms | 300ms | 1200ms |

Full report: `baseline.html`

## Full stack: Order Service, Inventory Service, and Payment Service all running

Same traffic mix and load, but Inventory Service is deducting stock and Payment Service is making real Stripe test mode API calls for every order.

| Endpoint | Requests | Req/s | P50 | P95 | P99 |
|---|---|---|---|---|---|
| POST /orders | 3433 | 57.4 | 4ms | 300ms | 520ms |
| GET /orders/{id} | 1212 | 20.3 | 2ms | 270ms | 620ms |
| POST /orders/{id}/cancel | 235 | 3.9 | 5ms | 440ms | 780ms |
| **Aggregate** | 4880 | 81.6 | 4ms | 300ms | 580ms |

Full report: `full-stack.html`

## What this shows

- Order Service's P50 latency was marginally better with the full stack running (4ms vs 5ms baseline), confirming its write path is fully decoupled from downstream processing.
- Aggregate throughput was comparable across both runs (81.6 vs 78.7 req/s), so adding Inventory/Payment Service consumers cost Order Service nothing.
- Inventory Service kept up with load entirely; consumer lag returned to zero within seconds of the run ending.
- Payment Service is the system's real throughput ceiling, sustaining roughly 58 payments/minute (about 1/second across 3 partitions) once new orders stopped arriving.
- At that rate, draining the 3433 orders created during the run would take close to an hour.
- Not a code bug: every payment makes a real, synchronous Stripe API call, and Stripe's round trip latency is the bottleneck, not our own logic.
- This is exactly the kind of dependency the circuit breaker and retry logic (PR #22) exist to protect against, and why Payment Service falling behind never blocks Order Service.
- Direct fix: scale Payment Service horizontally across more consumer instances, since `order.created` is already partitioned in Kafka for exactly this. Measured below.

## Scaling Payment Service (#25)

Queued 180 orders with no Payment Service running, then started K instances in the same consumer group and timed how long until every order had a payment. Real Stripe test mode calls, `order.created` on 12 partitions, script in `loadtest/drain.sh`.

| Instances | Time to drain 180 orders | Payments per minute |
|---|---|---|
| 1 | 175s | 66 |
| 3 | 63s | 180 |

Rerun after Payment Service moved to charging on `inventory.deducted` (#34), with Inventory Service running first and the backlog queued as `inventory.deducted` events on 12 partitions: 1 instance 154s (69 per minute), 3 instances 61s (174 per minute). Throughput is unchanged.

- 3 instances gave 2.7x, short of 3x because of the consumer group rebalance when instances start.
- All 180 orders got exactly one payment row, no duplicates.
- Each instance handles one message at a time, so throughput is roughly instances divided by Stripe latency.
- The ceiling is the partition count, since a partition has one consumer per group. Only 1 and 3 instances were measured, not 12.
- Charges now carry a Stripe idempotency key (`charge-<order id>`), so a redelivery after a rebalance returns the original PaymentIntent instead of charging twice.
- Run each instance with its own `PORT`. Webhooks can go to any instance since handling is stateless, and each instance has its own circuit breaker.
- `EnsureTopic` does not resize an existing topic. To raise partitions on one that exists (Payment Service now scales on `inventory.deducted`, so raise that one):

```
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:19092 --alter --topic inventory.deducted --partitions 12
```

### Same test on Kubernetes (kind)

Same 180 orders, but Payment Service runs as a Deployment and is scaled with `kubectl scale`, using `loadtest/drain-k8s.sh`.

| Replicas | Time to drain 180 orders | Payments per minute |
|---|---|---|
| 1 | 164s | 65 |
| 3 | 68s | 156 |

2.4x with 3 replicas and 180 distinct payments. Slightly below the local run because the clock includes pod startup.

## How to reproduce

```
docker compose up -d
# apply migrations, see internal/db/migrations

# baseline: only order-service running
go run ./order-service

# in another terminal
python3 -m locust -f loadtest/locustfile.py --host=http://localhost:8090 \
  --headless --users 50 --spawn-rate 10 --run-time 60s \
  --html loadtest/results/baseline.html --csv loadtest/results/baseline

# stop order-service, reset data (see below), then start all three services
go run ./order-service &
go run ./inventory-service &
go run ./payment-service &

python3 -m locust -f loadtest/locustfile.py --host=http://localhost:8090 \
  --headless --users 50 --spawn-rate 10 --run-time 60s \
  --html loadtest/results/full-stack.html --csv loadtest/results/full-stack
```

Reset test data between runs so results are comparable:

```sql
DELETE FROM outbox_events;
DELETE FROM processed_events;
DELETE FROM payments;
DELETE FROM orders;
UPDATE products SET stock = 100000;
```
