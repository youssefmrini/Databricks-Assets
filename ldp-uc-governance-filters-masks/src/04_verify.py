# Databricks notebook source
# MAGIC %md
# MAGIC # Verify: check governed orders
# MAGIC Reset data and pipeline state so this notebook reruns alone. Check complete values, NULL edges, unchanged-source refreshes, and manual policy drift. Restore the steward after each role simulation and before updates, except the intentional restricted-owner refresh.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %run ./pipeline_helper

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reset pipeline state and compare complete order values
# MAGIC A full outer join detects missing, extra, or changed orders. Null-safe comparisons distinguish a NULL email from a masked value. The ungoverned source is an independent expected result. Save it to prove later refreshes need no new rows.

# COMMAND ----------

act_as("*", True)
run_update(full_refresh=True)
source_rows = spark.table("orders_raw").orderBy("order_id").collect()

def order_mismatches(table_name, regional=False, masked=False):
    """Count differences from raw orders under the requested expected policy result."""
    if table_name not in {"orders_open", "orders_governed"}:
        raise ValueError("Only the demo's two order outputs can be compared")
    predicate = "WHERE region = 'EMEA'" if regional else ""
    email = "CASE WHEN email IS NULL THEN NULL ELSE '***@example.com' END" if masked else "email"
    return spark.sql(f"""
      WITH expected AS (
        SELECT order_id, region, {email} AS email, amount FROM orders_raw {predicate}
      )
      SELECT expected.order_id FROM expected FULL OUTER JOIN {table_name} AS actual
        ON expected.order_id = actual.order_id
      WHERE expected.order_id IS NULL OR actual.order_id IS NULL
        OR NOT (expected.region <=> actual.region)
        OR NOT (expected.email <=> actual.email)
        OR NOT (expected.amount <=> actual.amount)
    """).count()

assert order_mismatches("orders_governed") == 0, "Steward sees all original orders and emails"
assert spark.table("orders_governed").count() == 90, "Steward sees all 90 orders"
assert spark.table("orders_governed").filter("region IS NULL").count() == 1, "Steward sees the NULL-region row"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the fixture and default-namespace function resolution
# MAGIC Unqualified policy functions resolve in the configured default catalog and schema. Attachment metadata records their fully qualified names.

# COMMAND ----------

fixture = spark.sql("""
  SELECT count(*) AS orders, count(DISTINCT region) AS regions,
    count_if(region IS NULL) AS null_regions, count_if(email IS NULL) AS null_emails
  FROM orders_raw
""").first()
assert fixture.orders == 90, "Fixture has 90 deterministic orders"
assert fixture.regions == 3, "Fixture spans three named regions"
assert fixture.null_regions == 1, "Fixture includes exactly one NULL region"
assert fixture.null_emails == 1, "Fixture includes exactly one NULL email"
row_filters = policy_metadata("row_filters")
column_masks = policy_metadata("column_masks")
assert row_filters.columns == ["table_name", "filter_name", "target_columns"], "Row-filter metadata has the expected columns"
assert column_masks.columns == ["table_name", "column_name", "mask_name"], "Column-mask metadata has the expected columns"
filters = row_filters.filter("table_name = 'orders_governed'").collect()
masks = column_masks.filter("table_name = 'orders_governed'").collect()
assert len(filters) == 1 and filters[0].filter_name == f"{catalog}.{schema}.can_see_region", "Unqualified row filter resolves in the pipeline default namespace"
assert filters[0].target_columns == "region", "Row filter targets region"
assert len(masks) == 1 and masks[0].mask_name == f"{catalog}.{schema}.mask_email", "Unqualified mask resolves in the pipeline default namespace"
assert masks[0].column_name == "email", "Column mask targets email"
assert row_filters.filter("table_name IN ('orders_open', 'revenue_by_region')").count() == 0, "Open and downstream outputs have no row filter"
assert column_masks.filter("table_name IN ('orders_open', 'revenue_by_region')").count() == 0, "Open and downstream outputs have no mask"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Delta layout and the exact time-travel error
# MAGIC The table uses Delta format and region clustering. Time travel raises the specific unsupported-feature condition, not an unrelated error.

# COMMAND ----------

from pyspark.errors import AnalysisException

detail = spark.sql("DESCRIBE DETAIL orders_governed").select("format", "clusteringColumns").first()
assert detail.format == "delta", "Governed output uses Delta format"
assert detail.clusteringColumns == ["region"], "Governed output declares region liquid clustering"
try:
    spark.sql("SELECT * FROM orders_governed VERSION AS OF 0").collect()
except AnalysisException as error:
    assert error.getCondition() == "ROW_LEVEL_SECURITY_COLUMN_MASK_FEATURE_NOT_SUPPORTED.TIME_TRAVEL", "Time travel fails with the unsupported-feature condition"
else:
    raise AssertionError("Expected governed-table time travel to be rejected")
finally:
    act_as("*", True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check analyst filtering, masking, and unprotected outputs
# MAGIC The analyst sees every original row and address on `orders_open`, but only EMEA and masked non-NULL emails on `orders_governed`. The NULL region fails closed and the EMEA NULL email stays NULL. The downstream aggregate exposes every region because it has no policy of its own.

# COMMAND ----------

try:
    act_as("EMEA", False)
    assert order_mismatches("orders_open") == 0, "Open table exposes every original value to EMEA"
    assert spark.table("orders_open").count() == 90, "Open table exposes all 90 orders to EMEA"
    assert order_mismatches("orders_governed", regional=True, masked=True) == 0, "EMEA sees only its orders with ***@example.com masking"
    assert spark.table("orders_governed").count() == 30, "EMEA sees exactly 30 orders"
    assert spark.table("orders_governed").filter("region IS NULL").count() == 0, "NULL region is hidden from the analyst"
    assert spark.table("orders_governed").filter("order_id = 88 AND email IS NULL").count() == 1, "NULL email stays NULL"
    assert {row.region for row in spark.table("revenue_by_region").select("region").collect()} == {"EMEA", "AMER", "APAC", None}, "Unprotected aggregate exposes every region to EMEA"
    act_as("EMEA", True)
    assert order_mismatches("orders_governed", regional=True) == 0, "PII permission reveals email without broadening regions"
    act_as("*", False)
    assert order_mismatches("orders_governed", masked=True) == 0, "Wildcard grants regions without granting PII"
finally:
    act_as("*", True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check unknown regions and missing entitlements fail closed
# MAGIC Neither an unknown region nor an absent mapping grants access. Missing PII permission still masks a non-NULL input and preserves NULL. Restore steward rights even when an assertion fails.

# COMMAND ----------

try:
    act_as("UNKNOWN", False)
    assert spark.table("orders_governed").count() == 0, "Unknown region grants no governed rows"
    spark.sql("DELETE FROM entitlements WHERE principal = session_user()")
    assert spark.table("orders_governed").count() == 0, "Missing entitlement grants no governed rows"
    missing = spark.sql("SELECT mask_email('order@example.com') AS email, mask_email(NULL) AS null_email").first()
    assert missing.email == "***@example.com", "Missing PII permission cannot reveal email"
    assert missing.null_email is None, "Missing entitlements still preserve NULL email"
finally:
    act_as("*", True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the restricted-owner update completes without new rows
# MAGIC This is the one intentional update without steward rights. The helper raises on any non-completed update. The aggregate becomes EMEA-only and `COUNT(DISTINCT email)` becomes 1 because the refresh reads masked values. Restore steward rights and run another ordinary update, not a full refresh, to recover every region.

# COMMAND ----------

expected_emea = spark.sql("SELECT count(*) AS orders, sum(amount) AS revenue FROM orders_raw WHERE region = 'EMEA'").first()
try:
    act_as("EMEA", False)
    run_update()
    restricted = spark.table("revenue_by_region").collect()
    assert len(restricted) == 1 and restricted[0].region == "EMEA", "Restricted-owner refresh leaves only EMEA"
    assert restricted[0].order_count == expected_emea.orders, "Restricted aggregate counts every EMEA order"
    assert restricted[0].revenue == expected_emea.revenue, "Restricted aggregate retains source EMEA revenue"
    assert restricted[0].distinct_emails == 1, "Refresh reads masked emails, collapsing DISTINCT to one"
    assert spark.table("orders_raw").orderBy("order_id").collect() == source_rows, "Restricted update needs no new source rows"
finally:
    act_as("*", True)
    run_update()
assert spark.table("orders_raw").orderBy("order_id").collect() == source_rows, "Recovery update needs no new source rows"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check aggregate recovery and downstream non-inheritance
# MAGIC Compare all aggregate values with the raw source using a null-safe region join, including the NULL group and original distinct-email counts. Read as the analyst to show this is stored owner-context data, not a per-reader aggregate policy.

# COMMAND ----------

try:
    act_as("EMEA", False)
    assert spark.table("revenue_by_region").count() == 4, "Restored update recovers every region plus the NULL group"
    aggregate_mismatches = spark.sql("""
      WITH expected AS (
        SELECT region, count(*) AS order_count, sum(amount) AS revenue,
          count(DISTINCT email) AS distinct_emails FROM orders_raw GROUP BY region
      )
      SELECT expected.region FROM expected FULL OUTER JOIN revenue_by_region AS actual
        ON expected.region <=> actual.region
      WHERE expected.order_count IS NULL OR actual.order_count IS NULL
        OR NOT (expected.order_count <=> actual.order_count)
        OR NOT (expected.revenue <=> actual.revenue)
        OR NOT (expected.distinct_emails <=> actual.distinct_emails)
    """).count()
    assert aggregate_mismatches == 0, "Restored-owner aggregate recovers all raw-source values for the analyst"
    assert policy_metadata("row_filters").filter("table_name = 'revenue_by_region'").count() == 0, "Downstream MV does not inherit the filter"
finally:
    act_as("*", True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check a manually dropped filter returns on the next update
# MAGIC `ALTER STREAMING TABLE orders_governed DROP ROW FILTER` exposes all regions immediately. The mask remains in force. Each update reruns the SQL definition, undoing the manual change and restoring EMEA-only access. The table is exposed until that update.

# COMMAND ----------

try:
    spark.sql("ALTER STREAMING TABLE orders_governed DROP ROW FILTER")
    assert policy_metadata("row_filters").filter("table_name = 'orders_governed'").count() == 0, "Manual DROP ROW FILTER succeeds on the streaming table"
    act_as("EMEA", False)
    assert order_mismatches("orders_governed", masked=True) == 0, "Analyst sees every region after the drop, with emails still masked"
    assert spark.table("orders_governed").count() == 90, "Dropped filter exposes all 90 rows"
    assert spark.table("orders_governed").filter("region IS NULL").count() == 1, "Dropped filter also exposes the NULL-region row"
finally:
    act_as("*", True)
    run_update()
try:
    act_as("EMEA", False)
    assert policy_metadata("row_filters").filter("table_name = 'orders_governed'").count() == 1, "Next update reattaches the declared filter"
    assert policy_metadata("column_masks").filter("table_name = 'orders_governed' AND column_name = 'email'").count() == 1, "Email mask remains attached"
    assert order_mismatches("orders_governed", regional=True, masked=True) == 0, "Next update restores EMEA-only access and NULL-preserving masking"
finally:
    act_as("*", True)
assert order_mismatches("orders_governed") == 0, "Steward finishes with all original values"

assert spark.table("orders_raw").orderBy("order_id").collect() == source_rows, "All subsequent updates leave the source unchanged"
assert spark.sql("SELECT region = '*' AND sees_pii AS steward FROM entitlements WHERE principal = session_user()").first().steward, "Notebook ends with full steward entitlement"
print("All governance assertions passed")
