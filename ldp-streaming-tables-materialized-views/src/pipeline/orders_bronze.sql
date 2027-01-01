CREATE OR REFRESH STREAMING TABLE orders_bronze
COMMENT 'Orders ingested once per source file between full refreshes; batch label comes from the source path'
AS SELECT order_id, product_id, quantity,
          regexp_extract(_metadata.file_path, 'batch_[0-9]+', 0) AS source_batch
FROM STREAM read_files(
  :landing_path,
  format => 'json',
  schema => 'order_id BIGINT, product_id BIGINT, quantity BIGINT'
);
