async function createProduct(pool, stock, name = 'Test Product') {
  const result = await pool.query(
    `INSERT INTO products (name, stock) VALUES ($1, $2) RETURNING id`,
    [name, stock]
  );
  return result.rows[0].id;
}

async function createOrder(pool, productId, quantity) {
  const result = await pool.query(
    `INSERT INTO orders (product_id, quantity, status) VALUES ($1, $2, 'pending') RETURNING id`,
    [productId, quantity]
  );
  return result.rows[0].id;
}

async function getOrder(pool, orderId) {
  const result = await pool.query(`SELECT * FROM orders WHERE id = $1`, [orderId]);
  return result.rows[0];
}

async function getProduct(pool, productId) {
  const result = await pool.query(`SELECT * FROM products WHERE id = $1`, [productId]);
  return result.rows[0];
}

async function getFulfillments(pool, orderId) {
  const result = await pool.query(`SELECT * FROM order_fulfillments WHERE order_id = $1`, [orderId]);
  return result.rows;
}

async function waitFor(predicateFn, { timeoutMs = 8000, intervalMs = 100, description = 'condition' } = {}) {
  const start = Date.now();
  let lastValue;
  while (Date.now() - start < timeoutMs) {
    lastValue = await predicateFn();
    if (lastValue) return lastValue;
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error(`Timed out waiting for: ${description}`);
}

module.exports = { createProduct, createOrder, getOrder, getProduct, getFulfillments, waitFor };
