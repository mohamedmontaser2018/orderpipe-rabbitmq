-- OrderPipe schema
--
-- Idempotency key choice: the order's own id IS the message's idempotency
-- key (no separate messageId is generated). Every AMQP message published
-- for an order carries { orderId, productId, quantity }, and orderId is
-- what order_fulfillments.order_id's UNIQUE constraint guards. This is the
-- "use the order's own ID as the natural idempotency key" option -- simpler
-- than minting a second UUID per message and just as correct, since each
-- order is fulfilled at most once by definition.
--
-- products: source of truth for stock, decremented via a guarded UPDATE
--           (UPDATE ... WHERE stock >= quantity) so concurrent/duplicate
--           decrements can never drive stock negative.
-- orders: the order as placed by the API (producer side). Starts "pending"
--         and is flipped to "fulfilled" or "rejected" by the consumer.
-- order_fulfillments: the idempotency ledger. order_id has a UNIQUE
--         constraint and is inserted in the SAME transaction as the stock
--         decrement. A duplicate delivery of the same message hits the
--         unique-violation, the whole transaction rolls back (stock decrement
--         included), and the message is acked as a no-op. This is what makes
--         at-least-once delivery safe to process exactly-once in effect.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS products (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  name TEXT NOT NULL,
  stock INTEGER NOT NULL CHECK (stock >= 0),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS orders (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  product_id UUID NOT NULL REFERENCES products(id),
  quantity INTEGER NOT NULL CHECK (quantity > 0),
  status TEXT NOT NULL DEFAULT 'pending'
    CHECK (status IN ('pending', 'fulfilled', 'rejected')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS order_fulfillments (
  id SERIAL PRIMARY KEY,
  order_id UUID NOT NULL UNIQUE REFERENCES orders(id),
  product_id UUID NOT NULL,
  quantity INTEGER NOT NULL,
  outcome TEXT NOT NULL CHECK (outcome IN ('fulfilled', 'rejected_insufficient_stock')),
  processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_orders_product_id ON orders(product_id);
