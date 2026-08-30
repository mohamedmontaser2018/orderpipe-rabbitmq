require('dotenv').config();
const { createPool } = require('./db/pool');
const { connect } = require('./queue/connection');
const { createApp } = require('./app');
const { createConsumer } = require('./consumer/consumer');

async function main() {
  const pool = createPool(process.env.DATABASE_URL);
  const { connection, channel } = await connect(process.env.RABBITMQ_URL);

  // Run the consumer as a background task inside the same process as the
  // API. This is a deliberate scope choice for a portfolio project: it
  // keeps the smoke test to a single `node src/server.js`, while
  // scripts/run-consumer.js still exists to run the consumer as a fully
  // separate process/deployable if you want that topology instead.
  const consumer = createConsumer(channel, pool, {
    onProcessed: (info) => {
      if (info.duplicate) {
        console.log(`[consumer] duplicate suppressed: order=${info.payload.orderId}`);
      } else if (info.deadLettered) {
        console.log(`[consumer] DEAD-LETTERED: order=${info.payload.orderId} reason="${info.error}"`);
      } else if (info.retried) {
        console.log(`[consumer] retrying: order=${info.payload.orderId} (attempt ${info.retryCount + 1}) reason="${info.error}"`);
      } else {
        console.log(`[consumer] processed: order=${info.payload.orderId} outcome=${info.outcome}`);
      }
    },
  });
  await consumer.start();
  console.log('[consumer] started, waiting for messages...');

  const app = createApp(pool, channel);
  const port = process.env.PORT || 3000;
  const server = app.listen(port, () => {
    console.log(`[api] listening on http://localhost:${port}`);
  });

  const shutdown = async () => {
    console.log('shutting down...');
    server.close();
    await consumer.stop();
    await channel.close();
    await connection.close();
    await pool.end();
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch((err) => {
  console.error('Fatal startup error:', err);
  process.exit(1);
});
