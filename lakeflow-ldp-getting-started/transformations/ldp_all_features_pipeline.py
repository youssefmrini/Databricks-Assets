# Lakeflow Spark Declarative Pipeline — All 5 Core LDP Features in One Modern `pyspark.pipelines` Pipeline
# Docs: https://docs.databricks.com/aws/en/ldp/developer/python-dev

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("bundle.catalog", "youssef_demo")
SCHEMA = spark.conf.get("bundle.schema", "lakeflow_ldp_getting_started")
BASE_VOL = f"/Volumes/{CATALOG}/{SCHEMA}/raw_landing"

# ==============================================================================
# MODULE 1: Streaming Tables, Temporary Views & Incrementally Refreshed MVs
# ==============================================================================
@dp.table(
    name="orders_bronze_st",
    comment="Incremental Auto Loader ingestion into a Streaming Table (Delta Lake default; supports format='iceberg')",
    cluster_by=["region"],
)
def orders_bronze_st():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{BASE_VOL}/orders")
    )


@dp.table(
    name="orders_staging_private",
    comment="Private intermediate staging table (not published to the metastore)",
    private=True,
)
def orders_staging_private():
    return (
        spark.readStream.table("orders_bronze_st")
        .withColumn("staged_at", F.current_timestamp())
    )


@dp.temporary_view(name="orders_enriched_tv")
def orders_enriched_tv():
    return (
        spark.read.table("orders_bronze_st")
        .withColumn("is_valid_order", (F.col("amount_usd") > 0) & F.col("customer_id").isNotNull())
    )


# ==============================================================================
# MODULE 3: Data Quality Expectations (WARN, DROP, FAIL) + Quarantine Pattern
# ==============================================================================
ORDER_RULES = {
    "valid_customer_id": "customer_id IS NOT NULL",
    "positive_amount": "amount_usd > 0",
}

@dp.table(
    name="orders_silver_clean",
    comment="Clean orders enforcing expect_all_or_drop rules",
)
@dp.expect_all_or_drop(ORDER_RULES)
def orders_silver_clean():
    return spark.readStream.table("orders_bronze_st")


@dp.table(
    name="orders_silver_quarantine",
    comment="Quarantine streaming table capturing invalid rows without halting production",
)
def orders_silver_quarantine():
    return (
        spark.readStream.table("orders_bronze_st")
        .filter("customer_id IS NULL OR amount_usd <= 0")
        .withColumn(
            "quarantine_reason",
            F.when(F.col("customer_id").isNull(), F.lit("missing_customer_id"))
             .otherwise(F.lit("non_positive_amount")),
        )
    )


@dp.materialized_view(
    name="orders_gold_by_region_mv",
    comment="Gold Materialized View refreshed incrementally on Serverless compute",
    cluster_by_auto=True,
    refresh_policy="incremental",
)
def orders_gold_by_region_mv():
    return (
        spark.read.table("orders_silver_clean")
        .groupBy("region")
        .agg(
            F.count("*").alias("order_count"),
            F.round(F.sum("amount_usd"), 2).alias("total_revenue_usd"),
        )
    )


# ==============================================================================
# MODULE 2: AUTO CDC (SCD Type 1 & SCD Type 2 with Out-of-Order Sequencing)
# ==============================================================================
@dp.table(name="customers_cdc_bronze")
def customers_cdc_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{BASE_VOL}/customers_cdc")
    )


dp.create_streaming_table(name="customers_scd1_current")
dp.create_auto_cdc_flow(
    target="customers_scd1_current",
    source="customers_cdc_bronze",
    keys=["customer_id"],
    sequence_by=F.col("sequence_num"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation", "sequence_num"],
    stored_as_scd_type="1",
)

dp.create_streaming_table(name="customers_scd2_history")
dp.create_auto_cdc_flow(
    target="customers_scd2_history",
    source="customers_cdc_bronze",
    keys=["customer_id"],
    sequence_by=F.col("sequence_num"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation", "sequence_num"],
    stored_as_scd_type="2",
)


# ==============================================================================
# MODULE 4: Multiple Append Flows, One-Time Historical Backfill & Delta Sink
# ==============================================================================
dp.create_streaming_table(
    name="telemetry_unified_st",
    comment="Unified multi-region telemetry fed by US stream, EU stream, and one-time historical backfill",
)

@dp.append_flow(target="telemetry_unified_st", name="us_telemetry_flow")
def us_telemetry_flow():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{BASE_VOL}/telemetry_us")
    )


@dp.append_flow(target="telemetry_unified_st", name="eu_telemetry_flow")
def eu_telemetry_flow():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{BASE_VOL}/telemetry_eu")
    )


@dp.append_flow(target="telemetry_unified_st", name="historical_backfill_flow", once=True)
def historical_backfill_flow():
    return (
        spark.read.format("json")
        .option("inferSchema", "true")
        .load(f"{BASE_VOL}/telemetry_backfill")
    )


dp.create_sink(
    "high_latency_delta_sink",
    "delta",
    {"tableName": f"{CATALOG}.{SCHEMA}.high_latency_alerts_sink"},
)

@dp.append_flow(target="high_latency_delta_sink", name="stream_high_latency_alerts")
def stream_high_latency_alerts():
    return (
        spark.readStream.table("telemetry_unified_st")
        .filter("latency_ms >= 150")
        .select("event_id", "region", "device_id", "latency_ms", "event_ts")
    )
