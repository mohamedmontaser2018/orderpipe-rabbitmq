// Central definition of the RabbitMQ topology so every part of the app
// (producer, consumer, DLQ replay tooling, tests) agrees on the same names.
//
// orderpipe.exchange (direct)
//   -> orders.process.queue  (routing key: order.placed)   -- main work queue
//
// orderpipe.dlq.exchange (direct)
//   -> orders.dlq.queue      (routing key: order.placed.dead) -- dead-letter queue
//
// Retries are NOT implemented via RabbitMQ's native x-dead-letter-exchange
// TTL-bounce trick. Instead the consumer manually republishes a failed
// message to the main exchange with an incremented `x-retry-count` header
// and nacks (requeue: false) the original delivery. This keeps the retry
// count trivially readable from message headers (no x-death array parsing)
// and keeps retries immediate rather than waiting out a TTL, which keeps
// the test suite fast and deterministic. Once x-retry-count reaches
// MAX_DELIVERY_ATTEMPTS, the consumer publishes to the DLQ exchange instead
// of retrying, then nacks the original off the main queue.

const EXCHANGE = 'orderpipe.exchange';
const QUEUE = 'orders.process.queue';
const ROUTING_KEY = 'order.placed';

const DLQ_EXCHANGE = 'orderpipe.dlq.exchange';
const DLQ_QUEUE = 'orders.dlq.queue';
const DLQ_ROUTING_KEY = 'order.placed.dead';

async function setupTopology(channel) {
  await channel.assertExchange(EXCHANGE, 'direct', { durable: true });
  await channel.assertQueue(QUEUE, { durable: true });
  await channel.bindQueue(QUEUE, EXCHANGE, ROUTING_KEY);

  await channel.assertExchange(DLQ_EXCHANGE, 'direct', { durable: true });
  await channel.assertQueue(DLQ_QUEUE, { durable: true });
  await channel.bindQueue(DLQ_QUEUE, DLQ_EXCHANGE, DLQ_ROUTING_KEY);
}

module.exports = {
  EXCHANGE,
  QUEUE,
  ROUTING_KEY,
  DLQ_EXCHANGE,
  DLQ_QUEUE,
  DLQ_ROUTING_KEY,
  setupTopology,
};
