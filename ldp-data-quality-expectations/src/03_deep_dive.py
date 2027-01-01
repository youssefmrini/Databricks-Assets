# Databricks notebook source
# MAGIC %md
# MAGIC # Deep dive: preserve evidence and replay repairs
# MAGIC Explore overlapping failures, SQL NULL routing, strict rollback, and incremental evaluation. Reset the source and launch quality and gate together; the expected gate failure is inspected rather than hidden.

# COMMAND ----------

# MAGIC %run ./01_generate_data

# COMMAND ----------

# MAGIC %run ./helpers

# COMMAND ----------

# MAGIC %md
# MAGIC ## One order can break two rules
# MAGIC Rule failures count checks, not distinct orders. Read RUNNING micro-batch metrics for this update: 10 customer failures plus 35 amount failures, but only 40 dropped orders. [Metrics](https://docs.databricks.com/aws/en/ldp/monitor-event-logs#data-quality-metrics).

# COMMAND ----------

quality_run = start(quality_name)
gate_run = start(gate_name)
assert finish(quality_run) == "COMPLETED", "Quality pipeline must complete"
display(metrics(quality_run[1]).where("dataset = 'orders_clean'"))
display(dropped(quality_run[1]).where("dataset = 'orders_clean'"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## A NULL can fall between valid and quarantined
# MAGIC The [documented expression](https://docs.databricks.com/aws/en/ldp/expectation-patterns#quarantine-invalid-data) is fine for IS NOT NULL rules. A comparison such as `amount > 0` needs coalesce: 15 orders otherwise match neither output. Five overlapping failures already route correctly because NULL AND false is false.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH flags AS (
# MAGIC   SELECT NOT ((customer_id IS NOT NULL) AND (amount > 0)) AS docs_flag,
# MAGIC     NOT coalesce((customer_id IS NOT NULL) AND (amount > 0), false) AS safe_flag
# MAGIC   FROM raw_orders
# MAGIC )
# MAGIC SELECT docs_flag, safe_flag, count(*) AS orders
# MAGIC FROM flags GROUP BY docs_flag, safe_flag ORDER BY docs_flag, safe_flag;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quarantine keeps the row and the reason
# MAGIC [order_quarantine.py](./pipelines/order_quarantine.py) uses one RULES dictionary for expect_all, the safe routing flag, and failed_rules. Valid plus quarantined accounts for every source order. Quarantine retains all 20 NULL amounts, including the five orders breaking both rules.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT sort_array(failed_rules) AS failed_rules, count(*) AS orders,
# MAGIC   count_if(amount IS NULL) AS null_amounts
# MAGIC FROM orders_quarantine GROUP BY sort_array(failed_rules) ORDER BY failed_rules;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT (SELECT count(*) FROM orders_valid) AS valid_orders,
# MAGIC   (SELECT count(*) FROM orders_quarantine) AS quarantined_orders,
# MAGIC   (SELECT count(*) FROM raw_orders) AS source_orders;

# COMMAND ----------

# MAGIC %md
# MAGIC ## FAIL UPDATE commits nothing
# MAGIC The [strict flow](./pipelines/order_gate.sql) rejects the update, not merely a row. Its target exists with zero rows after rollback. In triggered mode, other flows are not gated; downstream orchestration needs [separate pipelines and a job dependency](https://docs.databricks.com/aws/en/ldp/expectation-patterns#validation-control-flow).

# COMMAND ----------

gate_state = finish(gate_run)
assert gate_state == "FAILED", "The strict pipeline must fail, not cancel or complete"
violation = spark.sql("""
  SELECT error.exceptions[0].message AS message FROM gate_events
  WHERE origin.update_id = :update_id AND event_type = 'flow_progress'
    AND level = 'ERROR' AND error.exceptions[0].message LIKE '%EXPECTATION_VIOLATION%'
  ORDER BY timestamp LIMIT 1
""", {"update_id": gate_run[1]}).first()
assert violation and "EXPECTATION_VIOLATION" in violation.message, "Failure must be an expectation violation"
condition = re.search(r"\[(EXPECTATION_VIOLATION[^\]]*)\]", violation.message)
assert condition, "Expectation error must expose its condition name"
print(condition.group(1))
print(violation.message)
strict_rows = spark.table("orders_strict").count()
assert strict_rows == 0, "Strict flow must roll back every output row"
print(f"orders_strict rows after rollback: {strict_rows}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Repair and replay only what was broken
# MAGIC Append 40 corrections from order_corrections; originals remain as evidence. Never guess a financial value; anti joining raw_orders on corrected values prevents duplicate repairs even before incremental evaluation. After evaluation, valid orders reach 1,000 and revenue reaches 54,110. Changed rules apply only to new rows until a full refresh.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO raw_orders
# MAGIC SELECT quarantine.order_id, corrections.customer_id, corrections.amount,
# MAGIC   quarantine.order_date, quarantine.source
# MAGIC FROM orders_quarantine AS quarantine
# MAGIC JOIN order_corrections AS corrections ON corrections.order_id = quarantine.order_id
# MAGIC LEFT ANTI JOIN raw_orders AS repaired ON repaired.order_id = quarantine.order_id
# MAGIC   AND repaired.customer_id = corrections.customer_id AND repaired.amount = corrections.amount;

# COMMAND ----------

repair_run = start(quality_name, full_refresh=False)
assert finish(repair_run) == "COMPLETED", "Incremental repair must complete"
display(metrics(repair_run[1]).where("dataset IN ('orders_warn', 'orders_clean')"))
display(spark.sql("""
  SELECT count(*) AS valid_rows, count(DISTINCT order_id) AS distinct_orders,
    sum(amount) AS revenue FROM orders_valid
"""))
