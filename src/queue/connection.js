const amqplib = require('amqplib');
const { setupTopology } = require('./topology');

async function connect(url) {
  const connection = await amqplib.connect(url || process.env.RABBITMQ_URL);
  const channel = await connection.createChannel();
  await channel.prefetch(1);
  await setupTopology(channel);
  return { connection, channel };
}

module.exports = { connect };
