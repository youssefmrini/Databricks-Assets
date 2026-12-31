# Verified Lakeflow Spark Declarative Pipelines pytest suite (`tests/test_ldp_pipeline.py`)
# Run in CI/CD via:
#   databricks pipelines deploy --target ci
#   databricks pipelines test lakeflow_ldp_master_pipeline --target ci --timeout 45m --junit-xml test-results.xml
# Docs: https://docs.databricks.com/aws/en/ldp/unit-testing

import pytest
from pyspark.pipelines.testing import TestPipeline, test_spark


def test_orders_clean_and_quarantine(test_spark):
    test_spark.sql("""
        CREATE TABLE youssef_demo.lakeflow_ldp_getting_started.orders_bronze_st AS
        SELECT * FROM VALUES
          ('O-1', 'C-1', 'us', 420.0, '2026-12-01T10:00:00Z'),
          ('O-2', NULL,  'eu', 150.0, '2026-12-01T10:05:00Z'),
          ('O-3', 'C-3', 'us', -25.0, '2026-12-01T10:10:00Z')
        AS t(order_id, customer_id, region, amount_usd, order_ts)
    """)

    test_pipeline = TestPipeline.active()
    status = test_pipeline.run(
        test_spark,
        {
            "youssef_demo.lakeflow_ldp_getting_started.orders_silver_clean",
            "youssef_demo.lakeflow_ldp_getting_started.orders_silver_quarantine",
        },
    )
    assert status.is_success
    assert status.event_log is not None

    clean_count = test_spark.table("youssef_demo.lakeflow_ldp_getting_started.orders_silver_clean").count()
    quar_count = test_spark.table("youssef_demo.lakeflow_ldp_getting_started.orders_silver_quarantine").count()
    assert clean_count == 1
    assert quar_count == 2
