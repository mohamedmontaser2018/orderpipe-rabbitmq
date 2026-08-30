/**
 * The centerpiece of this project.
 *
 * Applies the side effect of an "order placed" message exactly once, even
 * though the message may be delivered more than once (RabbitMQ is
 * at-least-once: consumer crash after commit but before ack, manual
 * nack+requeue, network blips, or an operator replaying a message all
 * cause redelivery of the SAME orderId).
 *
 * Correctness rests on doing two things in ONE database transaction:
 *
 *   1. Claim the idempotency key first: INSERT INTO order_fulfillments
 *      (order_id, ...) — order_id has a UNIQUE constraint. If a row for
 *      this order_id already exists, Postgres raises a unique_violation
 *      (23505) and we roll back the ENTIRE transaction and return
 *      { duplicate: true } without touching stock at all.
 *
 *   2. Only after the claim succeeds, apply the guarded stock decrement:
 *      UPDATE products SET stock = stock - $qty WHERE id = $productId
 *      AND stock >= $qty. This is the same "guarded UPDATE" pattern used
 *      in quickcart-nextjs's checkout: the WHERE clause makes the
 *      decrement itself safe under concurrency, so stock can never go
 *      negative even from concurrent orders on the same product.
 *
 * Because both steps share one transaction, "claimed the idempotency key
 * but never decremented stock" is impossible — either both happen and
 * commit together, or neither does and the caller retries safely.
 *
 * Returns one of:
 *   { duplicate: true }
 *   { duplicate: false, outcome: 'fulfilled' }
 *   { duplicate: false, outcome: 'rejected_insufficient_stock' }
 */
async function processOrder(pool, { orderId, productId, quantity }) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Step 1: claim the idempotency key. Insert a provisional row; if
    // order_id already exists this throws 23505 and we bail out below.
    try {
      await client.query(
        `INSERT INTO order_fulfillments (order_id, product_id, quantity, outcome)
         VALUES ($1, $2, $3, 'rejected_insufficient_stock')`,
        [orderId, productId, quantity]
      );
    } catch (err) {
      if (err.code === '23505') {
        await client.query('ROLLBACK');
        return { duplicate: true };
      }
      throw err;
    }

    // Step 2: guarded stock decrement. WHERE stock >= quantity means a
    // concurrent/duplicate decrement can never drive stock negative.
    const updateResult = await client.query(
      `UPDATE products SET stock = stock - $1
       WHERE id = $2 AND stock >= $1
       RETURNING stock`,
      [quantity, productId]
    );

    let outcome;
    if (updateResult.rowCount === 1) {
      outcome = 'fulfilled';
      await client.query(
        `UPDATE order_fulfillments SET outcome = 'fulfilled' WHERE order_id = $1`,
        [orderId]
      );
      await client.query(
        `UPDATE orders SET status = 'fulfilled', updated_at = now() WHERE id = $1`,
        [orderId]
      );
    } else {
      outcome = 'rejected_insufficient_stock';
      // order_fulfillments row already carries this outcome from the insert.
      await client.query(
        `UPDATE orders SET status = 'rejected', updated_at = now() WHERE id = $1`,
        [orderId]
      );
    }

    await client.query('COMMIT');
    return { duplicate: false, outcome };
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

module.exports = { processOrder };
