# Databricks notebook source
# MAGIC %md
# MAGIC # Deep dive: repair historical plans without reopening deleted customers
# MAGIC Reset the data, then inspect [SCD2 validity intervals](https://docs.databricks.com/aws/en/ldp/cdc#type2-queries), late arrivals, untracked columns, replay stability, and flow metrics. Run after setup; the first update fully refreshes because the reset overwrites the source.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %run ./run_pipeline

# COMMAND ----------

# MAGIC %md
# MAGIC ## Each plan change is a version
# MAGIC Start with only on-time events. Customer 4 has Starter then Enterprise, customer 1 ends at the delete time, and customer 2 keeps one row despite a region change. Active rows have `__END_AT IS NULL`.

# COMMAND ----------

update_pipeline(full_refresh=True)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_id, plan, monthly_price, region, __START_AT, __END_AT
# MAGIC FROM customers_history WHERE customer_id IN (1, 2, 4)
# MAGIC ORDER BY customer_id, __START_AT;

# COMMAND ----------

# MAGIC %md
# MAGIC ## A late event repairs the past
# MAGIC Query half-open validity intervals on January 16, 2027, before and after the late batch: 200 Starter becomes 140 Starter and 60 Pro. Starter ends earlier, Pro fills the gap, and Enterprise still starts January 21. Deleted customers' late Pro versions close January 26; they do not reopen.

# COMMAND ----------

def plans_on(day):
    """Count the plans valid on a date using half-open SCD2 intervals."""
    return spark.sql("""
        SELECT plan, count(*) AS customers
        FROM customers_history
        WHERE __START_AT <= CAST(:day AS TIMESTAMP)
          AND (__END_AT > CAST(:day AS TIMESTAMP) OR __END_AT IS NULL)
        GROUP BY plan ORDER BY plan
    """, args={"day": day})

print("BEFORE late events: January 16, 2027")
display(plans_on("2027-01-16"))
spark.sql("INSERT INTO customer_events SELECT * FROM late_events")
update_pipeline()
print("AFTER late events: January 16, 2027")
display(plans_on("2027-01-16"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_id, plan, monthly_price, region, __START_AT, __END_AT
# MAGIC FROM customers_history WHERE customer_id IN (1, 4)
# MAGIC ORDER BY customer_id, __START_AT;

# COMMAND ----------

# MAGIC %md
# MAGIC ## A region change is not a new version
# MAGIC [`TRACK HISTORY ON * EXCEPT (region)`](https://docs.databricks.com/aws/en/ldp/cdc#type2-queries) updates region in place. The ten customers with `customer_id % 20 = 2` each have one row, region US, and the original January 1 start time. Region is not a historically tracked attribute here.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_id, count(*) AS versions, min(region) AS region,
# MAGIC        min(__START_AT) AS first_start, max(__END_AT) AS last_end
# MAGIC FROM customers_history WHERE customer_id % 20 = 2
# MAGIC GROUP BY customer_id ORDER BY customer_id;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Replaying events changes nothing
# MAGIC Append the same late events again. Compare row counts and `bit_xor(xxhash64(*))` fingerprints for both targets before and after. This is what we observed for exact copies; the docs still require one distinct event per key and sequence value.

# COMMAND ----------

def target_fingerprints():
    """Return small, order-independent row-count and content fingerprints for both CDC targets."""
    return {table: tuple(spark.sql("""
        SELECT count(*) AS rows, bit_xor(xxhash64(*)) AS fingerprint
        FROM IDENTIFIER(:table)
    """, args={"table": table}).first())
            for table in ("customers_current", "customers_history")}

before_replay = target_fingerprints()
spark.sql("INSERT INTO customer_events SELECT * FROM late_events")
update_pipeline()
after_replay = target_fingerprints()
assert before_replay == after_replay, "Replaying late events must leave both targets unchanged"
for table, fingerprint in after_replay.items():
    print(f"{table}: before={before_replay[table]}, after={fingerprint}; unchanged")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The event log shows what was applied and dropped
# MAGIC Inspect [CDC metrics](https://docs.databricks.com/aws/en/ldp/cdc-advanced), not just COMPLETED events: keep rows with non-NULL upsert counts. The late batch and replay each dropped two records per flow. History upserts count rewritten internal rows, so replay can report upserts even when the visible table is unchanged. Show only selected fields, not storage paths.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT timestamp, origin.update_id AS update_id,
# MAGIC        element_at(split(origin.flow_name, '[.]'), -1) AS flow,
# MAGIC        details:flow_progress.metrics.num_upserted_rows::BIGINT AS upserted_rows,
# MAGIC        details:flow_progress.metrics.num_deleted_rows::BIGINT AS deleted_rows,
# MAGIC        details:flow_progress.data_quality.dropped_records::BIGINT AS dropped_records
# MAGIC FROM event_log(TABLE(customers_current))
# MAGIC WHERE event_type = 'flow_progress'
# MAGIC   AND details:flow_progress.metrics.num_upserted_rows IS NOT NULL
# MAGIC ORDER BY timestamp DESC;
