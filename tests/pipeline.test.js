// Integration tests against a REAL RabbitMQ broker and a REAL PostgreSQL
// database (orderpipe_test). No mocked broker, no mocked DB.
const fs = require('fs');
const path = require('path');
const { Pool } = require('pg');
const amqplib = require('amqplib');

const { setupTopology, QUEUE, DLQ_QUEUE, EXCHANGE, ROUTING_KEY } = require('../src/queue/topology');
const { publishOrderPlaced } = require('../src/queue/publisher');
const { createConsumer, MAX_DELIVERY_ATTEMPTS } = require('../src/consumer/consumer');
const { processOrder } = require('../src/consumer/processOrder');
const {
  createProduct,
  createOrder,
  getOrder,
  getProduct,
  getFulfillments,
  waitFor,
} = require('./testHelpers');

const TEST_DB_URL = process.env.DATABASE_URL_TEST;

let pool;
let connection;
let channel;
let consumer;

beforeAll(async () => {
  pool = new Pool({ connectionString: TEST_DB_URL });

  const sql = fs.readFileSync(path.join(__dirname, '..', 'migrations', '001_init.sql'), 'utf8');
  await pool.query(sql);

  connection = await amqplib.connect(process.env.RABBITMQ_URL);
  channel = await connection.createChannel();
  await channel.prefetch(1);
  await setupTopology(channel);

  await channel.purgeQueue(QUEUE);
  await channel.purgeQueue(DLQ_QUEUE);

  consumer = createConsumer(channel, pool);
  await consumer.start();
});

afterAll(async () => {
  await consumer.stop();
  await channel.purgeQueue(QUEUE);
  await channel.purgeQueue(DLQ_QUEUE);
  await channel.close();
  await connection.close();
  await pool.end();
});

describe('single message processing', () => {
  test('decrements stock and records exactly one fulfillment', async () => {
    const productId = await createProduct(pool, 10);
    const orderId = await createOrder(pool, productId, 3);

    publishOrderPlaced(channel, { orderId, productId, quantity: 3 });

    await waitFor(async () => {
      const order = await getOrder(pool, orderId);
      return order.status !== 'pending' && order;
    }, { description: `order ${orderId} to leave pending` });

    const order = await getOrder(pool, orderId);
    const product = await getProduct(pool, productId);
    const fulfillments = await getFulfillments(pool, orderId);

    expect(order.status).toBe('fulfilled');
    expect(product.stock).toBe(7);
    expect(fulfillments).toHaveLength(1);
    expect(fulfillments[0].outcome).toBe('fulfilled');
  });
});

describe('duplicate delivery (at-least-once safety)', () => {
  test('publishing the exact same message twice decrements stock only once', async () => {
    const productId = await createProduct(pool, 10);
    const orderId = await createOrder(pool, productId, 2);

    publishOrderPlaced(channel, { orderId, productId, quantity: 2 });
    publishOrderPlaced(channel, { orderId, productId, quantity: 2 });

    await waitFor(async () => {
      const order = await getOrder(pool, orderId);
      return order.status !== 'pending' && order;
    }, { description: `order ${orderId} to leave pending` });

    // Give the second (duplicate) delivery time to also be consumed and
    // suppressed, so we're not just checking a race we got lucky on.
    await new Promise((resolve) => setTimeout(resolve, 1500));

    const product = await getProduct(pool, productId);
    const fulfillments = await getFulfillments(pool, orderId);

    expect(product.stock).toBe(8); // decremented ONCE, not twice
    expect(fulfillments).toHaveLength(1);
  });
});

describe('crash-recovery: lost ack simulation (DB-layer)', () => {
  test('a redelivery after a committed-but-unacked message is a no-op', async () => {
    const productId = await createProduct(pool, 10);
    const orderId = await createOrder(pool, productId, 4);

    // First "delivery": commits successfully (simulates ack being lost
    // right after this, e.g. consumer crash or network blip).
    const first = await processOrder(pool, { orderId, productId, quantity: 4 });
    expect(first).toEqual({ duplicate: false, outcome: 'fulfilled' });

    // Broker redelivers the same message because it never saw the ack.
    const second = await processOrder(pool, { orderId, productId, quantity: 4 });
    expect(second).toEqual({ duplicate: true });

    const product = await getProduct(pool, productId);
    const fulfillments = await getFulfillments(pool, orderId);

    expect(product.stock).toBe(6); // decremented ONCE
    expect(fulfillments).toHaveLength(1);
  });
});

describe('transient failure then success', () => {
  test('a message that fails once is retried and succeeds without duplicating the effect', async () => {
    const productId = await createProduct(pool, 5);
    const orderId = await createOrder(pool, productId, 1);

    // Fails on attempt 0, succeeds on attempt 1 (one retry).
    publishOrderPlaced(channel, { orderId, productId, quantity: 1, simulateFailUntilAttempt: 1 });

    await waitFor(async () => {
      const order = await getOrder(pool, orderId);
      return order.status !== 'pending' && order;
    }, { description: `order ${orderId} to leave pending after retry` });

    const order = await getOrder(pool, orderId);
    const product = await getProduct(pool, productId);
    const fulfillments = await getFulfillments(pool, orderId);

    expect(order.status).toBe('fulfilled');
    expect(product.stock).toBe(4); // decremented ONCE despite the retry
    expect(fulfillments).toHaveLength(1);
  });
});

describe('permanent failure -> dead-letter queue', () => {
  test('a message that always fails ends up in the DLQ after exhausting retries, and never applies its side effect', async () => {
    const productId = await createProduct(pool, 5);
    const orderId = await createOrder(pool, productId, 1);

    // Always fails (simulateFailUntilAttempt higher than any real retry count).
    publishOrderPlaced(channel, { orderId, productId, quantity: 1, simulateFailUntilAttempt: 999 });

    const dlqMessage = await waitFor(async () => {
      const msg = await channel.get(DLQ_QUEUE, { noAck: false });
      return msg || false;
    }, { description: 'message to arrive in DLQ', timeoutMs: 10000 });

    const dlqPayload = JSON.parse(dlqMessage.content.toString());
    expect(dlqPayload.orderId).toBe(orderId);
    expect(dlqMessage.properties.headers['x-retry-count']).toBe(MAX_DELIVERY_ATTEMPTS);
    channel.ack(dlqMessage);

    // The message never succeeded, so the side effect must never have applied.
    const order = await getOrder(pool, orderId);
    const product = await getProduct(pool, productId);
    const fulfillments = await getFulfillments(pool, orderId);

    expect(order.status).toBe('pending');
    expect(product.stock).toBe(5);
    expect(fulfillments).toHaveLength(0);
  });
});

describe('insufficient stock', () => {
  test('is a clean rejection, not a crash or a duplicate-processing bug', async () => {
    const productId = await createProduct(pool, 1);
    const orderId = await createOrder(pool, productId, 5);

    publishOrderPlaced(channel, { orderId, productId, quantity: 5 });

    await waitFor(async () => {
      const order = await getOrder(pool, orderId);
      return order.status !== 'pending' && order;
    }, { description: `order ${orderId} to leave pending` });

    const order = await getOrder(pool, orderId);
    const product = await getProduct(pool, productId);
    const fulfillments = await getFulfillments(pool, orderId);

    expect(order.status).toBe('rejected');
    expect(product.stock).toBe(1); // untouched
    expect(fulfillments).toHaveLength(1);
    expect(fulfillments[0].outcome).toBe('rejected_insufficient_stock');

    // Redelivering the same rejected message must also be a no-op.
    publishOrderPlaced(channel, { orderId, productId, quantity: 5 });
    await new Promise((resolve) => setTimeout(resolve, 1500));
    const fulfillmentsAfter = await getFulfillments(pool, orderId);
    expect(fulfillmentsAfter).toHaveLength(1);
  });
});
