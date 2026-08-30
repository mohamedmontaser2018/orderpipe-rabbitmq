const express = require('express');
const { publishOrderPlaced } = require('../queue/publisher');

function ordersRouter(pool, channel) {
  const router = express.Router();

  // Producer side: create the order row (status=pending) then publish the
  // "order placed" event. Processing happens asynchronously in the
  // consumer -- this endpoint does NOT touch stock itself.
  router.post('/', async (req, res, next) => {
    try {
      const { productId, quantity } = req.body || {};
      if (!productId || typeof quantity !== 'number' || quantity <= 0) {
        return res.status(400).json({ error: 'productId (string) and quantity (positive number) are required' });
      }

      const result = await pool.query(
        `INSERT INTO orders (product_id, quantity, status) VALUES ($1, $2, 'pending')
         RETURNING id, product_id, quantity, status, created_at`,
        [productId, quantity]
      );
      const order = result.rows[0];

      publishOrderPlaced(channel, {
        orderId: order.id,
        productId: order.product_id,
        quantity: order.quantity,
      });

      res.status(202).json({
        id: order.id,
        productId: order.product_id,
        quantity: order.quantity,
        status: order.status,
        createdAt: order.created_at,
      });
    } catch (err) {
      next(err);
    }
  });

  // Poll this to observe the async pipeline converge: pending -> fulfilled/rejected.
  router.get('/:id', async (req, res, next) => {
    try {
      const orderResult = await pool.query(
        `SELECT id, product_id, quantity, status, created_at, updated_at FROM orders WHERE id = $1`,
        [req.params.id]
      );
      if (orderResult.rowCount === 0) return res.status(404).json({ error: 'not found' });
      const order = orderResult.rows[0];

      const fulfillmentResult = await pool.query(
        `SELECT outcome, processed_at FROM order_fulfillments WHERE order_id = $1`,
        [req.params.id]
      );

      res.json({
        id: order.id,
        productId: order.product_id,
        quantity: order.quantity,
        status: order.status,
        createdAt: order.created_at,
        updatedAt: order.updated_at,
        fulfillment: fulfillmentResult.rows[0] || null,
      });
    } catch (err) {
      next(err);
    }
  });

  return router;
}

module.exports = { ordersRouter };
