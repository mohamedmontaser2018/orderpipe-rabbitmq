// Standalone consumer process. Run alongside `node src/server.js` (or
// instead of the in-process consumer started by server.js) if you want the
// producer API and the consumer to be independently deployable/scalable
// processes -- the more typical production topology for a message-broker
// pipeline. Usage: `node scripts/run-consumer.js` or `npm run consumer`.
require('dotenv').config();
const { createPool } = require('../src/db/pool');
const { connect } = require('../src/queue/connection');
const { createConsumer } = require('../src/consumer/consumer');

async function main() {
  const pool = createPool(process.env.DATABASE_URL);
  const { connection, channel } = await connect(process.env.RABBITMQ_URL);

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
  console.log('[consumer] standalone consumer started, waiting for messages...');

  const shutdown = async () => {
    console.log('shutting down consumer...');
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
  console.error('Fatal consumer startup error:', err);
  process.exit(1);
});
