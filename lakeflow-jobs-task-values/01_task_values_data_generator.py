# Databricks notebook source
# DBTITLE 1,Synthetic commerce batch and large task-value producer
# MAGIC %md
# MAGIC # Generate a synthetic multi-region commerce batch
# MAGIC This notebook overwrites two demo Delta tables and publishes a roughly 1.8 MB
# MAGIC JSON manifest. All identifiers, orders, checksums, and logical paths are synthetic.
# MAGIC Run on Serverless Environment Version 6+ or Databricks Runtime 19+.

# COMMAND ----------
# DBTITLE 1,Validate configuration
import hashlib
import json
import re
from collections import defaultdict

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "lakeflow_jobs_task_values")
dbutils.widgets.text("batch_id", "batch-2026-12-30-01")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
BATCH_ID = dbutils.widgets.get("batch_id")
for identifier in (CATALOG, SCHEMA):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", identifier):
        raise ValueError(f"Invalid SQL identifier: {identifier!r}")
if not BATCH_ID.strip():
    raise ValueError("batch_id must not be empty")

NAMESPACE = f"`{CATALOG}`.`{SCHEMA}`"
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {NAMESPACE}")

# COMMAND ----------
# DBTITLE 1,Generate exactly 6000 orders across 60 skewed shards
# MAGIC %md
# MAGIC A deterministic 120-slot allocation puts half the orders on 12 hot shards.
# MAGIC Region-dependent ingestion delays create observable late-arrival and SLA patterns.
# MAGIC Integer cents and decimal dollars keep revenue reconciliation exact.

# COMMAND ----------
orders = (
    spark.range(6000)
    .withColumn("slot", F.col("id") % 120)
    .withColumn(
        "shard_number",
        F.when(F.col("slot") < 60, F.col("slot") % 12 + 1)
        .when(F.col("slot") < 96, (F.col("slot") - 60) % 24 + 13)
        .otherwise(F.col("slot") - 96 + 37),
    )
    .withColumn("shard_id", F.format_string("shard_%03d", F.col("shard_number")))
    .withColumn(
        "region",
        F.when(F.col("shard_number") <= 30, "us-east")
        .when(F.col("shard_number") <= 48, "eu-west")
        .otherwise("ap-south"),
    )
    .withColumn(
        "sla_tier",
        F.when(F.col("shard_number") % 10 <= 2, "platinum")
        .when(F.col("shard_number") % 10 <= 5, "gold")
        .otherwise("standard"),
    )
    .withColumn("batch_id", F.lit(BATCH_ID))
    .withColumn("order_id", F.format_string("synthetic-order-%06d", F.col("id") + 1))
    .withColumn(
        "amount_cents",
        (
            F.lit(1299)
            + (F.col("id") * 7919) % 25000
            + F.when(F.col("id") % 25 == 0, 150000).otherwise(0)
        ).cast("long"),
    )
    .withColumn("order_amount_usd", (F.col("amount_cents") / 100).cast("decimal(14,2)"))
    .withColumn(
        "is_late_arrival",
        (F.col("id") * 17 % 101)
        < F.when(F.col("region") == "us-east", 3)
        .when(F.col("region") == "eu-west", 9)
        .otherwise(15),
    )
    .withColumn(
        "event_time",
        F.from_unixtime(F.lit(1798588800) + (F.col("id") * 137) % 86400).cast("timestamp"),
    )
    .withColumn(
        "ingested_at",
        F.expr(
            "timestampadd(SECOND, CASE WHEN is_late_arrival THEN 10800 "
            "ELSE 30 + pmod(id * 19, 240) END, event_time)"
        ),
    )
    .withColumn("order_date", F.to_date("event_time"))
    .drop("id", "slot", "shard_number")
)
orders.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{NAMESPACE}.`raw_order_events`"
)
raw_orders = spark.table(f"{NAMESPACE}.`raw_order_events`")
shard_registry = (
    raw_orders.groupBy("shard_id", "region", "sla_tier")
    .agg(
        F.count("*").alias("expected_row_count"),
        F.sum("order_amount_usd").alias("expected_gross_usd"),
    )
    .withColumn(
        "partition_key",
        F.concat(
            F.lit("order_date=2026-12-30/region="),
            F.col("region"),
            F.lit("/shard_id="),
            F.col("shard_id"),
        ),
    )
    .withColumn("owner_team", F.concat(F.lit("synthetic-commerce-"), F.col("region")))
    .withColumn("target_table", F.lit(f"{CATALOG}.{SCHEMA}.manifest_shard_reconciliation"))
)
shard_registry.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable(f"{NAMESPACE}.`shard_catalog`")

# COMMAND ----------
# DBTITLE 1,Build a meaningful multi-megabyte JSON manifest from persisted tables
# MAGIC %md
# MAGIC Driver collection is deliberately bounded to 6,000 synthetic orders and 60 registry
# MAGIC rows. Profiles cover every order; checksum samples contain up to 80 orders per shard.
# MAGIC Routing directives describe hourly validation, reconciliation, and publication work.
# MAGIC Logical partition paths are metadata, not staging files or external storage URLs.

# COMMAND ----------
def canonical_json(payload_obj):
    return json.dumps(payload_obj, sort_keys=True, separators=(",", ":"))


orders_by_shard = defaultdict(list)
for order_row in raw_orders.orderBy("shard_id", "order_id").collect():
    orders_by_shard[order_row.shard_id].append(order_row.asDict())

batch_manifest = {
    "manifest_version": "1.0",
    "batch_id": BATCH_ID,
    "synthetic_only": True,
    "currency": "USD",
    "event_date": "2026-12-30",
    "source_table": f"{CATALOG}.{SCHEMA}.raw_order_events",
    "registry_table": f"{CATALOG}.{SCHEMA}.shard_catalog",
    "total_order_count": 6000,
    "priority_regions": ["us-east", "eu-west", "ap-south"],
    "shards": [],
}
for registry_row in spark.table(f"{NAMESPACE}.`shard_catalog`").orderBy("shard_id").collect():
    shard = registry_row.asDict()
    shard["expected_gross_usd"] = str(shard["expected_gross_usd"])
    shard_orders = orders_by_shard[shard["shard_id"]]
    cents = [order["amount_cents"] for order in shard_orders]
    hourly_counts = [0] * 24
    for order in shard_orders:
        hourly_counts[order["event_time"].hour] += 1
    shard["partition_paths"] = [
        f"{shard['partition_key']}/event_hour={hour:02d}" for hour in range(24)
    ]
    shard["column_profiles"] = {
        "order_amount_usd": {
            "null_count": 0,
            "minimum_cents": min(cents),
            "maximum_cents": max(cents),
            "histogram": [
                {"lower_cents": lower, "upper_cents_exclusive": upper,
                 "count": sum(lower <= amount < upper for amount in cents)}
                for lower, upper in [(0, 5000), (5000, 15000), (15000, 30000), (30000, 200000)]
            ],
        },
        "event_time": {
            "timezone": "UTC",
            "hourly_histogram": [
                {"hour": hour, "count": count} for hour, count in enumerate(hourly_counts)
            ],
        },
        "is_late_arrival": {
            "histogram": [
                {"value": flag, "count": sum(order["is_late_arrival"] == flag for order in shard_orders)}
                for flag in (False, True)
            ]
        },
    }
    shard["sample_order_checksums"] = []
    for order in shard_orders[:80]:
        checksum_input = {
            "batch_id": order["batch_id"],
            "order_id": order["order_id"],
            "shard_id": order["shard_id"],
            "amount_cents": order["amount_cents"],
            "event_time": order["event_time"].isoformat(timespec="seconds") + "Z",
        }
        shard["sample_order_checksums"].append({
            **checksum_input,
            "sha256": hashlib.sha256(canonical_json(checksum_input).encode("utf-8")).hexdigest(),
        })
    shard["routing_directives"] = []
    batch_manifest["shards"].append(shard)

estimated_bytes = len(canonical_json(batch_manifest).encode("utf-8"))
target_bytes = 1_800_000
for route_index in range(24 * 3 * len(batch_manifest["shards"])):
    if estimated_bytes >= target_bytes:
        break
    shard = batch_manifest["shards"][route_index % 60]
    window_index = route_index // 60
    directive = {
        "directive_id": f"{shard['shard_id']}-window-{window_index:02d}",
        "stage": ["validate", "reconcile", "publish"][window_index % 3],
        "partition_path": shard["partition_paths"][window_index // 3],
        "owner_team": shard["owner_team"],
        "target_table": shard["target_table"],
        "sla_tier": shard["sla_tier"],
        "on_missing_partition": "record_empty_partition",
        "on_checksum_mismatch": "fail_before_publish",
        "idempotency_key": f"{BATCH_ID}:{shard['shard_id']}:{window_index:02d}",
    }
    estimated_bytes += len(canonical_json(directive).encode("utf-8"))
    estimated_bytes += int(bool(shard["routing_directives"]))
    shard["routing_directives"].append(directive)

manifest_json = json.dumps(batch_manifest, sort_keys=True, separators=(",", ":"))
manifest_bytes = len(manifest_json.encode("utf-8"))
manifest_sha256 = hashlib.sha256(manifest_json.encode("utf-8")).hexdigest()

assert manifest_bytes == estimated_bytes
assert 1_500_000 <= manifest_bytes <= 2_200_000
assert 1_500_000 <= manifest_bytes < 8 * 1024 * 1024
assert len(json.dumps(batch_manifest).encode("utf-8")) <= 2_200_000
assert raw_orders.count() == 6000
assert spark.table(f"{NAMESPACE}.`shard_catalog`").count() == 60
assert len(batch_manifest["shards"]) == 60
assert manifest_sha256 and len(manifest_sha256) == 64

# COMMAND ----------
# DBTITLE 1,Publish the JSON dictionary and compact orchestration values
# MAGIC %md
# MAGIC Publish the dictionary itself, not a JSON string or artifact URI. Downstream tasks
# MAGIC retrieve the structured manifest with `taskValues.get()` and receive compact keys
# MAGIC through Dynamic Value References.

# COMMAND ----------
dbutils.jobs.taskValues.set(key="batch_manifest", value=batch_manifest)
dbutils.jobs.taskValues.set(key="batch_id", value=BATCH_ID)
dbutils.jobs.taskValues.set(key="manifest_bytes", value=manifest_bytes)
dbutils.jobs.taskValues.set(key="manifest_sha256", value=manifest_sha256)
dbutils.jobs.taskValues.set(key="shard_count", value=len(batch_manifest["shards"]))
dbutils.jobs.taskValues.set(key="priority_regions", value=["us-east", "eu-west", "ap-south"])
print(f"Published synthetic batch {BATCH_ID}: {manifest_bytes:,} canonical UTF-8 bytes, 60 shards")
print(f"Manifest SHA-256: {manifest_sha256}")
