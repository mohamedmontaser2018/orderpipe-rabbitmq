// Manually re-publishes an "order placed" message straight through the
// RabbitMQ client, bypassing the HTTP API entirely. This is for step 6 of
// the smoke test: after placing a real order through the API and watching
// it get fulfilled, run this script with the SAME orderId/productId/quantity
// to prove that a raw redelivery -- exactly what RabbitMQ does on its own
// after a lost ack -- is absorbed as a no-op instead of double-decrementing
// stock.
//
// Usage: node scripts/replay-message.js <orderId> <productId> <quantity>
require('dotenv').config();
const amqplib = require('amqplib');
const { EXCHANGE, ROUTING_KEY, setupTopology } = require('../src/queue/topology');

async function main() {
  const [orderId, productId, quantity] = process.argv.slice(2);
  if (!orderId || !productId || !quantity) {
    console.error('Usage: node scripts/replay-message.js <orderId> <productId> <quantity>');
    process.exit(1);
  }

  const connection = await amqplib.connect(process.env.RABBITMQ_URL);
  const channel = await connection.createChannel();
  await setupTopology(channel);

  const payload = { orderId, productId, quantity: Number(quantity) };
  channel.publish(EXCHANGE, ROUTING_KEY, Buffer.from(JSON.stringify(payload)), {
    persistent: true,
    contentType: 'application/json',
    headers: { 'x-retry-count': 0 },
  });
  console.log('Replayed message:', payload);

  await channel.close();
  await connection.close();
}

main().catch((err) => {
  console.error('Replay failed:', err);
  process.exit(1);
});
