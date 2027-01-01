CREATE OR REFRESH STREAMING TABLE orders_governed (
  order_id BIGINT,
  region STRING,
  email STRING MASK mask_email,
  amount DECIMAL(12,2)
)
CLUSTER BY (region)
COMMENT 'Synthetic orders with regional access and email masking'
WITH ROW FILTER can_see_region ON (region)
AS SELECT order_id, region, email, amount FROM STREAM(orders_raw);
