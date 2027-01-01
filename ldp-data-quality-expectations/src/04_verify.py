# Databricks notebook source
# MAGIC %md
# MAGIC # Verify: quality behavior is an executable contract
# MAGIC Fresh source data and parallel full refreshes isolate verification from earlier walkthroughs. Assert every measured claim, then add repaired orders and a zero-amount boundary case to test incremental evaluation.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %run ./helpers

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fresh updates isolate the checks
# MAGIC Quality must complete; strict gating must fail specifically because of an expectation. Launch both before waiting so they execute in parallel.

# COMMAND ----------

quality_run = start(quality_name)
gate_run = start(gate_name)
assert finish(quality_run) == "COMPLETED", "Fresh quality update must complete"
gate_state = finish(gate_run)
assert gate_state == "FAILED", "Strict gate must finish FAILED"

# COMMAND ----------

# MAGIC %md
# MAGIC ## The source reproduces exactly the promised incident
# MAGIC Check distinct bad orders separately from failed checks, including overlapping NULLs. A successful SUM still hides missing amounts and includes negatives.

# COMMAND ----------

source = spark.sql("""
  SELECT count(*) AS rows, count(DISTINCT order_id) AS unique_orders,
    count_if(amount IS NULL) AS null_amounts, count_if(amount < 0) AS negatives,
    count_if(customer_id IS NULL) AS missing_customers,
    count_if(amount IS NULL AND customer_id IS NULL) AS overlapping_nulls,
    count_if(NOT coalesce(amount > 0 AND customer_id IS NOT NULL, false)) AS bad,
    count_if(source <> 'mobile' AND NOT coalesce(amount > 0 AND customer_id IS NOT NULL, false)) AS bad_web,
    sum(amount) AS revenue, sum(coalesce(amount, 0)) AS revenue_with_null_zero,
    sum(CASE WHEN amount > 0 THEN amount ELSE 0 END) AS positive_revenue
  FROM raw_orders
""").first()
assert source.rows == source.unique_orders == 1000, "Source must have 1,000 distinct orders"
assert source.null_amounts == 20, "Source must have 20 NULL amounts"
assert source.negatives == 15, "Source must have 15 negative amounts"
assert source.missing_customers == 10, "Source must have 10 missing customers"
assert source.overlapping_nulls == 5, "Five orders must break both rules"
assert source.bad == 40 and source.bad_web == 0, "Exactly 40 mobile-only orders must be bad"
assert source.revenue == source.revenue_with_null_zero, "SUM must ignore NULL amounts"
assert source.revenue == 52980, "Raw reported revenue must be 52,980 before repair"
assert source.revenue < source.positive_revenue, "Negative amounts must reduce reported revenue"
print("Source incident and silent revenue behavior verified")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Warn retains evidence while drop rejects every invalid row
# MAGIC Check contents, not just totals. Both policies must report 10 customer failures and 35 amount failures; those 45 failures correspond to 40 distinct dropped rows.

# COMMAND ----------

raw = spark.table("raw_orders")
warn = spark.table("orders_warn")
clean = spark.table("orders_clean")
assert warn.count() == 1000, "Warn must keep 1,000 rows"
assert raw.exceptAll(warn).count() == warn.exceptAll(raw).count() == 0, "Warn must retain unchanged source records"
assert clean.count() == 960, "Drop must publish exactly 960 rows"
assert clean.where("NOT coalesce(amount > 0 AND customer_id IS NOT NULL, false)").count() == 0, "Clean must contain no bad row"
assert clean.agg({"amount": "sum"}).first()[0] == 52890, "Clean revenue must be 52,890 before repair"
checks = metrics(quality_run[1]).where("dataset IN ('orders_warn', 'orders_clean')")
assert checks.count() == 4, "Both datasets must report both expectations"
assert checks.where("expectation = 'has_customer' AND failed = 10 AND passed = 990").count() == 2, "Both datasets must report 10 customer failures"
assert checks.where("expectation = 'positive_amount' AND failed = 35 AND passed = 965").count() == 2, "NULL and negative amounts must total 35 failures per dataset"
drop_counts = dropped(quality_run[1]).where("dataset = 'orders_clean'").first()
assert drop_counts and drop_counts.dropped_records == 40, "Drop counter must count 40 rows, not 45 failures"
print("Warn contents, clean rows, revenue, per-rule metrics, and dropped rows verified")

# COMMAND ----------

# MAGIC %md
# MAGIC ## NULL-safe quarantine is a complete, disjoint partition
# MAGIC The unsafe comparison-based flag becomes NULL on 15 orders. Safe routing must retain all NULL amounts and record both reasons when both rules fail. The shared expect_all rules must report both failure counts on orders_checked.

# COMMAND ----------

checked = metrics(quality_run[1]).where("dataset = 'orders_checked'")
assert checked.where("expectation = 'has_customer' AND failed = 10").count() == 1, "expect_all must report 10 customer failures"
assert checked.where("expectation = 'positive_amount' AND failed = 35").count() == 1, "expect_all must report 35 amount failures"
valid = spark.table("orders_valid")
quarantine = spark.table("orders_quarantine")
assert valid.count() == 960 and quarantine.count() == 40, "Quarantine must partition 960 valid and 40 invalid orders"
assert quarantine.where("amount IS NULL").count() == 20, "All 20 NULL-amount orders must be quarantined"
assert valid.where("amount IS NULL").count() == 0, "No NULL amount may reach valid orders"
assert valid.join(quarantine, "order_id", "inner").count() == 0, "Valid and quarantine must not overlap"
partitioned = valid.unionByName(quarantine.select(*raw.columns))
assert partitioned.count() == source.rows, "Valid plus quarantine must equal raw count"
assert raw.exceptAll(partitioned).count() == partitioned.exceptAll(raw).count() == 0, "Partition must preserve every source row unchanged"
unsafe = spark.sql("""
  SELECT count_if((NOT ((customer_id IS NOT NULL) AND (amount > 0))) IS NULL) AS lost
  FROM raw_orders
""").first()
assert unsafe.lost == 15, "The comparison-based docs flag must be NULL for 15 rows"
both = quarantine.where("order_id = 16").first()
assert both and sorted(both.failed_rules) == ["has_customer", "positive_amount"], "A doubly invalid row must retain both rule names"
assert quarantine.where("size(failed_rules) = 2").count() == 5, "Five quarantine rows must have both reasons"
assert quarantine.where("size(failed_rules) = 0").count() == 0, "Every quarantine row must carry a reason"
assert "is_quarantined" not in quarantine.columns, "Published quarantine must omit the routing flag"
assert "failed_rules" not in valid.columns and "is_quarantined" not in valid.columns, "Valid output must contain only source columns"
print("NULL routing, complete partition, and failure reasons verified")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The strict failure exposes its cause and commits zero rows
# MAGIC Look only at ERROR flow-progress events for this gate update. An unrelated permissions or syntax failure must not pass verification.

# COMMAND ----------

violation = spark.sql("""
  SELECT error.exceptions[0].message AS message FROM gate_events
  WHERE origin.update_id = :update_id AND event_type = 'flow_progress'
    AND level = 'ERROR' AND error.exceptions[0].message LIKE '%EXPECTATION_VIOLATION%'
  ORDER BY timestamp LIMIT 1
""", {"update_id": gate_run[1]}).first()
assert violation and "EXPECTATION_VIOLATION" in violation.message, "Gate failure must be EXPECTATION_VIOLATION"
assert "Violated expectations:" in violation.message, "Gate error must name the violated expectation"
assert any(name in violation.message for name in ("positive_amount", "has_customer")), "Gate error must identify a declared rule"
assert "Output record:" in violation.message and '"order_id"' in violation.message, "Gate error must expose the offending record"
assert spark.catalog.tableExists("orders_strict"), "Strict target must exist after failed update"
assert spark.table("orders_strict").count() == 0, "FAIL UPDATE must roll back the entire strict flow"
print(violation.message)
print("Strict flow rollback verified")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Incremental updates evaluate repairs and reject the zero boundary
# MAGIC Append 40 confirmed corrections from order_corrections plus order 1001 with amount zero. Never guess a financial value; anti joining raw_orders on corrected values prevents duplicate repairs before the update starts. This incremental update must inspect exactly 41 new rows per rule and dataset, not reread the original 1,000.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO raw_orders
# MAGIC SELECT quarantine.order_id, corrections.customer_id, corrections.amount,
# MAGIC   quarantine.order_date, quarantine.source
# MAGIC FROM orders_quarantine AS quarantine
# MAGIC JOIN order_corrections AS corrections ON corrections.order_id = quarantine.order_id
# MAGIC LEFT ANTI JOIN raw_orders AS repaired ON repaired.order_id = quarantine.order_id
# MAGIC   AND repaired.customer_id = corrections.customer_id AND repaired.amount = corrections.amount
# MAGIC UNION ALL
# MAGIC SELECT CAST(1001 AS BIGINT), CAST(11001 AS BIGINT), CAST(0 AS DECIMAL(10,2)),
# MAGIC   DATE '2026-01-01', 'mobile';

# COMMAND ----------

replay = spark.sql("""
  SELECT quarantine.order_id, corrections.customer_id, corrections.amount,
    quarantine.order_date, quarantine.source
  FROM orders_quarantine AS quarantine
  JOIN order_corrections AS corrections ON corrections.order_id = quarantine.order_id
  LEFT ANTI JOIN raw_orders AS repaired ON repaired.order_id = quarantine.order_id
    AND repaired.customer_id = corrections.customer_id AND repaired.amount = corrections.amount
""")
assert replay.count() == 0, "Replaying confirmed corrections before the update must return zero rows"
repair_run = start(quality_name, full_refresh=False)
assert finish(repair_run) == "COMPLETED", "Incremental repair update must complete"
incremental = metrics(repair_run[1]).where("dataset IN ('orders_warn', 'orders_clean')")
assert incremental.count() == 4, "Incremental update must report two rules on both datasets"
assert incremental.where("passed + failed = 41").count() == 4, "Exactly 41 new rows must be evaluated per dataset and rule"
assert incremental.where("expectation = 'has_customer' AND passed = 41 AND failed = 0").count() == 2, "All repairs and the boundary order must have customers"
assert incremental.where("expectation = 'positive_amount' AND passed = 40 AND failed = 1").count() == 2, "Only zero must fail among the 41 new amounts"
display(incremental)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Repaired orders reach revenue without erasing evidence
# MAGIC All original order keys now occur exactly once in valid output, with revenue of 54,110. Original invalid versions remain quarantined, alongside the new zero-amount order. The anti join already left no confirmed corrections to replay before this update started.

# COMMAND ----------

final_valid = spark.sql("""
  SELECT count(*) AS rows, count(DISTINCT order_id) AS distinct_orders,
    count_if(NOT coalesce(customer_id IS NOT NULL AND amount > 0, false)) AS invalid,
    sum(amount) AS revenue
  FROM orders_valid
""").first()
assert final_valid.rows == final_valid.distinct_orders == 1000, "Repaired valid output must have 1,000 distinct orders"
assert final_valid.invalid == 0, "All repaired valid orders must satisfy both rules"
assert final_valid.revenue == 54110, "Confirmed repairs must bring valid revenue to 54,110"

# COMMAND ----------

zero = spark.table("orders_quarantine").where("order_id = 1001").first()
assert zero and zero.amount == 0 and zero.failed_rules == ["positive_amount"], "Zero amount must be quarantined with the amount rule"
assert spark.table("orders_valid").where("order_id = 1001").count() == 0, "Zero amount must never reach valid output"
assert spark.table("orders_quarantine").count() == 41, "Quarantine must preserve original evidence plus zero"
assert spark.table("raw_orders").count() == 1041, "Append-only source must retain originals, repairs, and zero"
assert spark.table("orders_warn").count() == 1041, "Warn must retain all incremental rows"
assert spark.table("orders_clean").count() == 1000, "Clean output must contain the 40 repairs but not zero"
incremental_drop = dropped(repair_run[1]).where("dataset = 'orders_clean'").first()
assert incremental_drop and incremental_drop.dropped_records == 1, "Incremental drop count must include only the zero row"
print("All expectations, rollback, and incremental repair assertions passed")
