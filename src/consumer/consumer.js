const { QUEUE, DLQ_EXCHANGE, DLQ_ROUTING_KEY, EXCHANGE, ROUTING_KEY } = require('../queue/topology');
const { processOrder } = require('./processOrder');

const MAX_DELIVERY_ATTEMPTS = parseInt(process.env.MAX_DELIVERY_ATTEMPTS || '3', 10);

/**
 * Wire up the consumer against an already-connected channel + pg pool.
 *
 * Manual ack/nack discipline:
 *   - The message is only ack'd after the DB transaction has committed
 *     (either a real fulfillment/rejection, or a detected duplicate).
 *   - If processOrder throws (simulated or real transient failure), the
 *     original delivery is nack'd (requeue: false) and a fresh copy is
 *     published back onto the main exchange with x-retry-count
 *     incremented. This keeps retry bookkeeping in a plain header instead
 *     of relying on RabbitMQ's x-death array.
 *   - Once x-retry-count reaches MAX_DELIVERY_ATTEMPTS, the message is
 *     published to the DLQ exchange instead of being retried again, then
 *     nack'd (requeue: false) off the main queue.
 */
function createConsumer(channel, pool, { onProcessed } = {}) {
  let consumerTag = null;

  async function handleDelivery(msg) {
    if (!msg) return;
    const headers = msg.properties.headers || {};
    const retryCount = headers['x-retry-count'] || 0;

    let payload;
    try {
      payload = JSON.parse(msg.content.toString());
    } catch (err) {
      // Malformed message can never succeed on retry -- straight to DLQ.
      channel.publish(DLQ_EXCHANGE, DLQ_ROUTING_KEY, msg.content, {
        persistent: true,
        headers: { ...headers, 'x-dlq-reason': 'malformed-json' },
      });
      channel.nack(msg, false, false);
      return;
    }

    try {
      if (
        payload.simulateFailUntilAttempt !== undefined &&
        retryCount < payload.simulateFailUntilAttempt
      ) {
        throw new Error(
          `Simulated transient failure (attempt ${retryCount}, needs >= ${payload.simulateFailUntilAttempt})`
        );
      }

      const result = await processOrder(pool, payload);
      channel.ack(msg);
      if (onProcessed) onProcessed({ payload, retryCount, ...result });
    } catch (err) {
      const nextRetryCount = retryCount + 1;
      if (nextRetryCount >= MAX_DELIVERY_ATTEMPTS) {
        channel.publish(DLQ_EXCHANGE, DLQ_ROUTING_KEY, msg.content, {
          persistent: true,
          headers: {
            ...headers,
            'x-retry-count': nextRetryCount,
            'x-dlq-reason': err.message,
          },
        });
        channel.nack(msg, false, false);
        if (onProcessed) {
          onProcessed({ payload, retryCount, deadLettered: true, error: err.message });
        }
      } else {
        channel.publish(EXCHANGE, ROUTING_KEY, msg.content, {
          persistent: true,
          headers: { ...headers, 'x-retry-count': nextRetryCount },
        });
        channel.nack(msg, false, false);
        if (onProcessed) {
          onProcessed({ payload, retryCount, retried: true, error: err.message });
        }
      }
    }
  }

  async function start() {
    const { consumerTag: tag } = await channel.consume(QUEUE, (msg) => {
      handleDelivery(msg).catch((err) => {
        // Should not happen (handleDelivery catches internally), but never
        // let an unhandled rejection silently stall the channel.
        console.error('Unhandled consumer error:', err);
      });
    });
    consumerTag = tag;
    return tag;
  }

  async function stop() {
    if (consumerTag) {
      await channel.cancel(consumerTag);
      consumerTag = null;
    }
  }

  return { start, stop, handleDelivery };
}

module.exports = { createConsumer, MAX_DELIVERY_ATTEMPTS };
