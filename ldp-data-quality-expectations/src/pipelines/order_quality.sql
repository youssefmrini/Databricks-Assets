CREATE OR REFRESH STREAMING TABLE orders_warn (
  CONSTRAINT has_customer EXPECT (customer_id IS NOT NULL),
  CONSTRAINT positive_amount EXPECT (amount > 0)
)
COMMENT 'All orders retained, with per-rule quality metrics'
AS SELECT order_id, customer_id, amount, order_date, source FROM STREAM(raw_orders);

CREATE OR REFRESH STREAMING TABLE orders_clean (
  CONSTRAINT has_customer EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT positive_amount EXPECT (amount > 0) ON VIOLATION DROP ROW
)
COMMENT 'Revenue input excluding orders that fail either rule'
AS SELECT order_id, customer_id, amount, order_date, source FROM STREAM(raw_orders);
