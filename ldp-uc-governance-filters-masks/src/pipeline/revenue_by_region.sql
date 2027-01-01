-- COUNT(DISTINCT email) keeps the email values in the view's backing files. Don't share that storage. https://docs.databricks.com/aws/en/ldp/unity-catalog
CREATE OR REFRESH MATERIALIZED VIEW revenue_by_region
COMMENT 'Unprotected aggregate demonstrating owner-context refresh and non-inheritance'
AS SELECT region, count(*) AS order_count, sum(amount) AS revenue,
  count(DISTINCT email) AS distinct_emails
FROM orders_governed
GROUP BY region;
