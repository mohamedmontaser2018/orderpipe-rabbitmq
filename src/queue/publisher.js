const { EXCHANGE, ROUTING_KEY } = require('./topology');

/**
 * Publish an "order placed" message. orderId doubles as the idempotency
 * key downstream (see migrations/001_init.sql), so callers that want to
 * demonstrate at-least-once redelivery just call this twice with the same
 * orderId.
 */
function publishOrderPlaced(channel, order, options = {}) {
  const payload = {
    orderId: order.orderId,
    productId: order.productId,
    quantity: order.quantity,
  };
  if (order.simulateFailUntilAttempt !== undefined) {
    payload.simulateFailUntilAttempt = order.simulateFailUntilAttempt;
  }

  const headers = { 'x-retry-count': 0, ...(options.headers || {}) };

  return channel.publish(
    EXCHANGE,
    ROUTING_KEY,
    Buffer.from(JSON.stringify(payload)),
    { persistent: true, contentType: 'application/json', headers }
  );
}

module.exports = { publishOrderPlaced };
