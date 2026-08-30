const express = require('express');

function productsRouter(pool) {
  const router = express.Router();

  // Minimal endpoint to seed a product for smoke-testing the pipeline.
  router.post('/', async (req, res) => {
    const { name, stock } = req.body || {};
    if (!name || typeof stock !== 'number' || stock < 0) {
      return res.status(400).json({ error: 'name (string) and stock (non-negative number) are required' });
    }
    const result = await pool.query(
      `INSERT INTO products (name, stock) VALUES ($1, $2) RETURNING id, name, stock`,
      [name, stock]
    );
    res.status(201).json(result.rows[0]);
  });

  router.get('/:id', async (req, res) => {
    const result = await pool.query(`SELECT id, name, stock FROM products WHERE id = $1`, [req.params.id]);
    if (result.rowCount === 0) return res.status(404).json({ error: 'not found' });
    res.json(result.rows[0]);
  });

  return router;
}

module.exports = { productsRouter };
