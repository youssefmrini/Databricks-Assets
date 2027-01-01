-- Deliberately unprotected, for comparison only. Do not publish a table like this.
CREATE OR REFRESH STREAMING TABLE orders_open
COMMENT 'Unprotected comparison: every region and original email value'
AS SELECT order_id, region, email, amount FROM STREAM(orders_raw);
