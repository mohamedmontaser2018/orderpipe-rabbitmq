const express = require('express');
const { ordersRouter } = require('./routes/orders');
const { productsRouter } = require('./routes/products');

function createApp(pool, channel) {
  const app = express();
  app.use(express.json());

  app.get('/health', (req, res) => res.json({ status: 'ok' }));
  app.use('/api/orders', ordersRouter(pool, channel));
  app.use('/api/products', productsRouter(pool));

  // eslint-disable-next-line no-unused-vars
  app.use((err, req, res, next) => {
    console.error(err);
    res.status(500).json({ error: 'internal_error', message: err.message });
  });

  return app;
}

module.exports = { createApp };
