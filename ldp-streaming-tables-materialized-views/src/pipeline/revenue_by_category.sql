CREATE OR REFRESH MATERIALIZED VIEW revenue_by_category
COMMENT 'Revenue at refresh time using current product categories; COUNT includes NULL amounts, SUM ignores them'
AS SELECT products.category, COUNT(*) AS order_count, SUM(orders.quantity * products.price) AS revenue
FROM orders_bronze AS orders
INNER JOIN products ON orders.product_id = products.product_id
GROUP BY products.category;
