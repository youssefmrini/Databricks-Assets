CREATE OR REFRESH STREAMING TABLE orders_strict (
  CONSTRAINT has_customer EXPECT (customer_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT positive_amount EXPECT (amount > 0) ON VIOLATION FAIL UPDATE
)
COMMENT 'Strict order input; any violation rolls back this flow update'
AS SELECT order_id, customer_id, amount, order_date, source FROM STREAM(raw_orders);
