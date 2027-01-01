# Databricks notebook source
# MAGIC %md
# MAGIC # Verify: current plans, repaired history, and stable replays
# MAGIC Run the full on-time, late, and replay cycle with assertions that name each behavioral claim. The first update fully refreshes because data generation overwrites the source. Run after setup; no earlier teaching notebook is required.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %run ./run_pipeline

# COMMAND ----------

# MAGIC %md
# MAGIC ## Establish on-time plans and history
# MAGIC Capture both targets before the late batch. Verify the deterministic inputs and January 16 baseline rather than relying on counts after processing alone.

# COMMAND ----------

from decimal import Decimal

def target_fingerprints():
    """Return row counts and order-independent content fingerprints for the two CDC targets."""
    return {table: tuple(spark.sql("""
        SELECT count(*) AS rows, bit_xor(xxhash64(*)) AS fingerprint
        FROM IDENTIFIER(:table)
    """, args={"table": table}).first())
            for table in ("customers_current", "customers_history")}

update_pipeline(full_refresh=True)
on_time = target_fingerprints()
assert on_time["customers_current"][0] == 190, "On-time SCD1 must have 190 customers"
assert on_time["customers_history"][0] == 250, "On-time plan changes must produce 250 history rows"

# COMMAND ----------

inputs = spark.sql("""
    SELECT count(*) AS rows, count(DISTINCT customer_id) AS customers,
           count_if(op = 'INSERT') AS inserts, count_if(op = 'DELETE') AS deletes,
           count_if(plan = 'Enterprise') AS upgrades, count_if(region = 'US') AS region_changes
    FROM customer_events
""").first()
assert tuple(inputs) == (270, 200, 200, 10, 50, 10), "Generate 200 customers and the specified on-time events"
late = spark.sql("""
    SELECT count(*) AS rows, count_if(customer_id IS NULL OR event_at IS NULL) AS malformed
    FROM late_events
""").first()
assert tuple(late) == (62, 2), "Late batch must contain 60 plan changes and two malformed records"
baseline = spark.sql("""
    SELECT count(*) AS customers, count_if(plan = 'Starter') AS starter
    FROM customers_history
    WHERE __START_AT <= TIMESTAMP '2027-01-16'
      AND (__END_AT > TIMESTAMP '2027-01-16' OR __END_AT IS NULL)
""").first()
assert tuple(baseline) == (200, 200), "Before late events January 16 must show 200 Starter customers"
print("PASS: deterministic inputs and on-time history")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reproduce the plain MERGE regression
# MAGIC Independently apply the two batches using the same batch-local deduplication pattern as the quickstart. Check the wrong plans and resurrected customers explicitly.

# COMMAND ----------

for source in ("customer_events", "late_events"):
    spark.sql("""
        MERGE INTO customers_merge AS target
        USING (
          SELECT customer_id, plan, monthly_price, region, op, event_at
          FROM IDENTIFIER(:source)
          WHERE customer_id IS NOT NULL AND event_at IS NOT NULL
          QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY event_at DESC) = 1
        ) AS source ON target.customer_id = source.customer_id
        WHEN MATCHED AND source.op = 'DELETE' THEN DELETE
        WHEN MATCHED THEN UPDATE SET
          target.plan = source.plan, target.monthly_price = source.monthly_price,
          target.region = source.region, target.event_at = source.event_at
        WHEN NOT MATCHED AND source.op <> 'DELETE' THEN
          INSERT (customer_id, plan, monthly_price, region, event_at)
          VALUES (source.customer_id, source.plan, source.monthly_price, source.region, source.event_at)
    """, args={"source": source})
merged = spark.sql("""
    SELECT count(*), count_if(plan = 'Pro'), count_if(plan = 'Enterprise'),
           count_if(plan = 'Starter'), count_if(customer_id % 20 = 1),
           count_if(customer_id % 4 = 0 AND plan = 'Pro')
    FROM customers_merge
""").first()
assert tuple(merged) == (200, 60, 0, 140, 10, 50), "Plain MERGE restores 50 old plans and 10 deleted customers"
print("PASS: plain MERGE regression reproduced")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Late events leave current plans intact and repair January 16
# MAGIC Enterprise remains current while Pro becomes part of the past. Check monthly revenue as well as plan counts. The historical Pro count is 60, including the ten customers deleted later.

# COMMAND ----------

spark.sql("INSERT INTO customer_events SELECT * FROM late_events")
late_update = update_pipeline()
after_late = target_fingerprints()
assert after_late["customers_current"] == on_time["customers_current"], "Late events must not change SCD1"
current = spark.sql("""
    SELECT count(*) AS customers, count_if(plan = 'Enterprise') AS enterprise,
           count_if(plan = 'Starter') AS starter, count_if(plan = 'Pro') AS pro,
           count_if(customer_id % 20 = 1) AS deleted_customers,
           sum(CASE WHEN plan = 'Enterprise' THEN monthly_price ELSE 0 END) AS enterprise_revenue,
           sum(CASE WHEN plan = 'Starter' THEN monthly_price ELSE 0 END) AS starter_revenue
    FROM customers_current
""").first()
assert current.customers == 190, "SCD1 must contain 190 customers after late events"
assert current.enterprise == 50 and current.pro == 0, "SCD1 must retain 50 Enterprise and zero Pro customers"
assert current.starter == 140, "SCD1 must retain 140 Starter customers"
assert current.deleted_customers == 0, "SCD1 must not resurrect the ten deleted customers"
assert current.enterprise_revenue == Decimal("25000.00"), "Enterprise monthly revenue must remain 25000.00"
assert current.starter_revenue == Decimal("2800.00"), "Starter monthly revenue must remain 2800.00"

# COMMAND ----------

past = spark.sql("""
    SELECT count(*) AS customers, count_if(plan = 'Pro') AS pro,
           count_if(plan = 'Starter') AS starter, count_if(plan = 'Enterprise') AS enterprise
    FROM customers_history
    WHERE __START_AT <= TIMESTAMP '2027-01-16'
      AND (__END_AT > TIMESTAMP '2027-01-16' OR __END_AT IS NULL)
""").first()
assert tuple(past) == (200, 60, 140, 0), "Repaired January 16 must show 60 Pro and 140 Starter customers"
assert after_late["customers_history"][0] == 310, "Late events must add 60 history versions"
print("PASS: SCD1 plans and revenue unchanged; January 16 history repaired")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check current values against each expected customer
# MAGIC Compare the entire SCD1 result with an independently generated expected set. Wrong-key assignments, missing customers, duplicates, and incorrect prices or regions must fail even when aggregate totals agree.

# COMMAND ----------

current_match = spark.sql("""
    WITH expected AS (
      SELECT id AS customer_id, CASE WHEN id % 4 = 0 THEN 'Enterprise' ELSE 'Starter' END AS plan,
             CASE WHEN id % 4 = 0 THEN 500 ELSE 20 END AS monthly_price,
             CASE WHEN id % 20 = 2 THEN 'US' ELSE 'EU' END AS region
      FROM range(1, 201) WHERE id % 20 <> 1
    )
    SELECT count(*) AS rows,
           count_if(NOT (actual.customer_id <=> expected.customer_id)
                    OR NOT (actual.plan <=> expected.plan)
                    OR NOT (actual.monthly_price <=> expected.monthly_price)
                    OR NOT (actual.region <=> expected.region)) AS mismatches
    FROM expected FULL OUTER JOIN customers_current AS actual
      ON expected.customer_id = actual.customer_id
""").first()
assert tuple(current_match) == (190, 0), "SCD1 must match every expected key, plan, price, and region exactly once"
print("PASS: exact SCD1 values and key completeness")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check exact history boundaries and closed deletes
# MAGIC Compare every SCD2 row with independent expected versions, including prices and regions. All 50 upgraded customers must have adjacent Starter → Pro → Enterprise intervals. All ten deleted customers must have two closed versions and end on January 26.

# COMMAND ----------

history_match = spark.sql("""
    WITH expected AS (
      SELECT id AS customer_id, 'Starter' AS plan, CAST(20 AS DECIMAL(10,2)) AS monthly_price,
             CASE WHEN id % 20 = 2 THEN 'US' ELSE 'EU' END AS region, TIMESTAMP '2027-01-01' AS __START_AT,
             CASE WHEN id % 4 = 0 THEN TIMESTAMP '2027-01-11'
                  WHEN id % 20 = 1 THEN TIMESTAMP '2027-01-13' ELSE CAST(NULL AS TIMESTAMP) END AS __END_AT
      FROM range(1, 201)
      UNION ALL
      SELECT id, 'Pro', CAST(100 AS DECIMAL(10,2)), 'EU', TIMESTAMP '2027-01-11', TIMESTAMP '2027-01-21'
      FROM range(1, 201) WHERE id % 4 = 0
      UNION ALL
      SELECT id, 'Pro', CAST(100 AS DECIMAL(10,2)), 'EU', TIMESTAMP '2027-01-13', TIMESTAMP '2027-01-26'
      FROM range(1, 201) WHERE id % 20 = 1
      UNION ALL
      SELECT id, 'Enterprise', CAST(500 AS DECIMAL(10,2)), 'EU', TIMESTAMP '2027-01-21', CAST(NULL AS TIMESTAMP)
      FROM range(1, 201) WHERE id % 4 = 0
    )
    SELECT count(*) AS rows,
           count_if(NOT (actual.customer_id <=> expected.customer_id)
                    OR NOT (actual.plan <=> expected.plan) OR NOT (actual.monthly_price <=> expected.monthly_price)
                    OR NOT (actual.region <=> expected.region) OR NOT (actual.__END_AT <=> expected.__END_AT)) AS mismatches
    FROM expected FULL OUTER JOIN customers_history AS actual
      ON expected.customer_id = actual.customer_id AND expected.__START_AT = actual.__START_AT
""").first()
assert tuple(history_match) == (310, 0), "Every customer's SCD2 versions must have exact plan, price, region, and boundaries"

# COMMAND ----------

deleted = spark.sql("""
    WITH per_customer AS (
      SELECT customer_id, count(*) AS versions, max(__END_AT) AS deleted_at,
             count_if(__END_AT IS NULL) AS active,
             count_if(plan = 'Starter' AND __START_AT = TIMESTAMP '2027-01-01'
                      AND __END_AT = TIMESTAMP '2027-01-13') AS starter,
             count_if(plan = 'Pro' AND __START_AT = TIMESTAMP '2027-01-13'
                      AND __END_AT = TIMESTAMP '2027-01-26') AS pro
      FROM customers_history WHERE customer_id % 20 = 1 GROUP BY customer_id
    )
    SELECT count(*), count_if(versions = 2 AND active = 0 AND starter = 1 AND pro = 1
                             AND deleted_at = TIMESTAMP '2027-01-26') FROM per_customer
""").first()
assert tuple(deleted) == (10, 10), "Every deleted customer's last version must close January 26; none active"
print("PASS: exact plan intervals and closed deletes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Exclude region-only versions and malformed events
# MAGIC Region changes update in place. The malformed update for customer 3 must not alter their valid Starter row; NULL keys or validity starts must never reach either target.

# COMMAND ----------

regions = spark.sql("""
    WITH per_customer AS (
      SELECT customer_id, count(*) AS versions,
             count_if(region = 'US' AND plan = 'Starter' AND __START_AT = TIMESTAMP '2027-01-01'
                      AND __END_AT IS NULL) AS unchanged_start
      FROM customers_history WHERE customer_id % 20 = 2 GROUP BY customer_id
    )
    SELECT count(*), count_if(versions = 1 AND unchanged_start = 1) FROM per_customer
""").first()
assert tuple(regions) == (10, 10), "Region change must leave one US version per customer starting January 1"
malformed = spark.sql("""
    WITH targets AS (
      SELECT customer_id, plan, monthly_price, region, false AS missing_sequence FROM customers_current
      UNION ALL
      SELECT customer_id, plan, monthly_price, region, __START_AT IS NULL FROM customers_history
    )
    SELECT count_if(customer_id IS NULL OR missing_sequence) AS invalid,
           count_if(customer_id = 3) AS customer_three,
           count_if(customer_id = 3 AND plan = 'Starter' AND monthly_price = 20 AND region = 'EU') AS valid_three
    FROM targets
""").first()
assert malformed.invalid == 0, "No malformed key or sequence may reach either target"
assert malformed.customer_three == malformed.valid_three == 2, "NULL-sequence update must not change customer 3"
print("PASS: region exclusion and malformed-event rejection")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Replay the late batch without changing either target
# MAGIC Compare row counts plus content fingerprints after another append and incremental update. This tests the same records arriving again, not a no-input update.

# COMMAND ----------

spark.sql("INSERT INTO customer_events SELECT * FROM late_events")
replay_update = update_pipeline()
after_replay = target_fingerprints()
assert after_replay["customers_current"] == after_late["customers_current"], "Replay must leave SCD1 unchanged"
assert after_replay["customers_history"] == after_late["customers_history"], "Replay must leave SCD2 unchanged"
print("PASS: replay leaves both targets' row counts and fingerprints unchanged")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Confirm two malformed records are dropped in each flow per batch
# MAGIC Use metric-bearing progress events for the late update and replay. Do not equate history upsert counts with changes to visible rows.

# COMMAND ----------

quality = spark.sql("""
    WITH per_flow AS (
      SELECT origin.update_id AS update_id,
             element_at(split(origin.flow_name, '[.]'), -1) AS flow,
             max(details:flow_progress.data_quality.dropped_records::BIGINT) AS dropped
      FROM event_log(TABLE(customers_current))
      WHERE event_type = 'flow_progress'
        AND origin.update_id IN (:late_update, :replay_update)
        AND details:flow_progress.metrics.num_upserted_rows IS NOT NULL
      GROUP BY origin.update_id, origin.flow_name
    )
    SELECT count(*) AS flows, count_if(dropped = 2) AS dropped_two
    FROM per_flow WHERE flow IN ('customers_current_flow', 'customers_history_flow')
""", args={"late_update": late_update, "replay_update": replay_update}).first()
assert tuple(quality) == (4, 4), "Late batch and replay must each drop two malformed events in both flows"
print("PASS: all AUTO CDC behavior, revenue, interval, replay, and event-log checks")
