# OrderPipe

An async, idempotent order-fulfillment pipeline built on **RabbitMQ** and **PostgreSQL**. An Express API publishes "order placed" events; a separate consumer applies the side effect (stock decrement + fulfillment record) exactly once, no matter how many times RabbitMQ redelivers the message.

## The interesting design decision: idempotency key + guarded UPDATE, in one transaction

RabbitMQ, like every real message broker, gives you **at-least-once** delivery, not exactly-once. A consumer can crash after committing its work but before sending the ack; the broker will redeliver. A network blip can cause the same. An operator can manually replay a message. None of these are exotic edge cases — they're Tuesday.

The naive fix — "just check if the order is already fulfilled before processing" — has a race: check-then-act isn't atomic, so two near-simultaneous deliveries of the same message can both pass the check before either writes the result. You need the database to enforce the invariant, not application logic.

So the consumer does two things inside **one transaction**:

1. **Claim the idempotency key first.** `order_fulfillments.order_id` has a `UNIQUE` constraint (the order's own id doubles as the message's idempotency key — no separate `messageId` needed, since an order is fulfilled at most once by definition). The consumer inserts a claim row for `order_id` before doing anything else. If a row for this `order_id` already exists, Postgres raises `23505 unique_violation`, the whole transaction rolls back, and the consumer acks the message anyway — as a successfully-handled no-op duplicate.

2. **Only after the claim succeeds, apply the guarded stock decrement**, reusing the pattern from `quickcart-nextjs`'s checkout:
   ```sql
   UPDATE products SET stock = stock - $qty WHERE id = $productId AND stock >= $qty
   ```
   The `WHERE stock >= $qty` makes the decrement itself safe under concurrency — stock can never go negative, whether the concurrent write is a duplicate delivery of the *same* order or a genuinely different order racing for the same product.

Because both steps share a transaction, "claimed the idempotency key but never touched stock" is impossible: either both commit together, or neither does and it's safe to retry. That combination — **uniqueness for idempotency, a guarded UPDATE for the actual state mutation** — is what makes at-least-once delivery safe to process as if it were exactly-once, without needing a distributed transaction or an exactly-once broker feature that doesn't really exist.

Insufficient stock is handled by the exact same guarded UPDATE: if the `WHERE` clause matches zero rows, the order is cleanly rejected (`rejected_insufficient_stock`) rather than the consumer crashing or looping — and that rejection outcome is *also* protected by the same idempotency claim, so redelivering a rejected message is a no-op too.

## Retry + dead-letter queue, without relying on `x-death` parsing

Manual ack/nack discipline: the consumer only acks a message after its DB transaction has actually committed (fulfilled, rejected, or detected-duplicate all count as "committed"). If processing throws (a transient failure), the consumer doesn't just `nack(requeue: true)` and hope — RabbitMQ's native redelivery doesn't give you an easy attempt counter without parsing the `x-death` header array, which gets messy once a queue has multiple dead-letter hops.

Instead: the consumer nacks the original delivery (`requeue: false`) and **republishes a fresh copy to the main exchange with an `x-retry-count` header incremented by one**. That header is trivial to read on the next delivery. Once `x-retry-count` reaches `MAX_DELIVERY_ATTEMPTS` (default 3), the consumer publishes to a separate DLQ exchange/queue instead of retrying again, then nacks the original off the main queue. A permanently-failing message therefore gets exactly `MAX_DELIVERY_ATTEMPTS` attempts and then stops — it does not redeliver forever.

## Architecture

```
POST /api/orders  ──▶  orders table (status=pending)  ──▶  publish "order placed"
                                                                    │
                                                          orderpipe.exchange
                                                                    │
                                                         orders.process.queue
                                                                    │
                                                              [ consumer ]
                                                     ┌──────────────┼──────────────┐
                                                  success        failure       exhausted retries
                                                     │              │              │
                                          claim + guarded UPDATE   republish    orderpipe.dlq.exchange
                                          (one DB transaction)     w/ retry+1   ──▶ orders.dlq.queue
                                                     │
                                          orders.status = fulfilled | rejected
```

The consumer runs as a background task **inside the same process** as the API (`src/server.js`) — a deliberate scope choice so the whole system boots with one command for the smoke test below. `scripts/run-consumer.js` is the same consumer wired up as a fully standalone process, for anyone who wants producer and consumer independently deployable/scalable instead (the more typical production topology for a message-broker pipeline).

## Stack

- Node.js + Express (producer API)
- `amqplib` against a real RabbitMQ broker (WSL2 Ubuntu, not mocked)
- `pg` against a real PostgreSQL database (WSL2 Ubuntu, not mocked)
- Jest + real broker + real DB integration tests (no mocked queue, no mocked DB)

## Schema

- `products (id, name, stock)`
- `orders (id, product_id, quantity, status)` — `status`: `pending` → `fulfilled` | `rejected`
- `order_fulfillments (id, order_id UNIQUE, product_id, quantity, outcome, processed_at)` — the idempotency ledger

## Running it

Prerequisites: PostgreSQL and RabbitMQ reachable at `localhost:5432` / `localhost:5672` (this project was built and tested against both running in WSL2). Create the databases and role once:

```sql
CREATE USER orderpipe WITH PASSWORD 'orderpipe_dev_pw';
CREATE DATABASE orderpipe OWNER orderpipe;
CREATE DATABASE orderpipe_test OWNER orderpipe;
```

```bash
npm install
cp .env.example .env          # adjust if your DB/broker are elsewhere
npm run migrate                                                          # applies migrations/001_init.sql to DATABASE_URL
node scripts/migrate.js "postgresql://orderpipe:orderpipe_dev_pw@localhost:5432/orderpipe_test"  # and to the test DB

npm test                      # real RabbitMQ + real Postgres integration tests
npm start                     # boots the API + in-process consumer on :3000
```

## Smoke test (curl)

```bash
# 1. Seed a product
curl -s -X POST http://localhost:3000/api/products \
  -H "Content-Type: application/json" -d '{"name":"Widget","stock":20}'
# => {"id":"<productId>","name":"Widget","stock":20}

# 2. Place an order (returns immediately with status=pending; processing is async)
curl -s -X POST http://localhost:3000/api/orders \
  -H "Content-Type: application/json" -d '{"productId":"<productId>","quantity":5}'
# => {"id":"<orderId>", ..., "status":"pending"}

# 3. Poll for the async result
curl -s http://localhost:3000/api/orders/<orderId>
# => {"status":"fulfilled", "fulfillment":{"outcome":"fulfilled", ...}}

curl -s http://localhost:3000/api/products/<productId>
# => {"stock":15}   -- decremented once

# 4. Prove idempotency OUTSIDE the test suite: replay the exact same message
# straight through the RabbitMQ client, bypassing the API entirely.
node scripts/replay-message.js <orderId> <productId> 5
curl -s http://localhost:3000/api/products/<productId>
# => {"stock":15}   -- STILL 15, not 10. The duplicate was suppressed.
```

This was run for real during development; the server log showed:

```
[consumer] processed: order=e3c90048-... outcome=fulfilled
[consumer] duplicate suppressed: order=e3c90048-...
```

## Tests

`tests/pipeline.test.js` runs against the real broker and real database (`orderpipe_test`), no mocks:

1. **Single message** — stock decremented, exactly one fulfillment row.
2. **Duplicate delivery** — the exact same message published twice → stock decremented once, exactly one fulfillment row.
3. **Crash-recovery / lost ack** — calls the DB-transaction layer directly to simulate "committed, then redelivered as if the ack never arrived," and asserts the redelivery is a no-op.
4. **Transient failure then success** — a message that fails its first delivery is retried and succeeds on the next attempt, without duplicating the effect.
5. **Permanent failure → DLQ** — a message that always fails is retried up to `MAX_DELIVERY_ATTEMPTS`, ends up in `orders.dlq.queue`, and the test consumes it from the DLQ directly to confirm it's there and that it never applied its side effect.
6. **Insufficient stock** — a clean rejection (not a crash, not a duplicate-processing bug), and redelivering the same rejected message is still a no-op.

Last real run: **6 passed, 6 total** (`npm test`, `--runInBand`), ~14s wall time against WSL2 RabbitMQ + WSL2 PostgreSQL.

## What was simplified from a "real" production system

- The consumer runs in-process with the API by default (documented above) rather than as a mandatory separate deployable — `scripts/run-consumer.js` exists for the alternative topology but isn't what `npm start` boots.
- Retries are immediate (no backoff/TTL delay) so the test suite stays fast and deterministic; a production system would likely add exponential backoff via a delay exchange.
- No message signing/encryption, no multi-tenant auth on the API — out of scope for a project whose centerpiece is delivery-safety, not access control.
