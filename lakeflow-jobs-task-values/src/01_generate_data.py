# Databricks notebook source
# MAGIC %md
# MAGIC # Generate data
# MAGIC Loads 1,200 deterministic synthetic shipments across 4 regions and clears prior audit rows. Rerun it to reset the demo.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "youssef_demo")
dbutils.widgets.text("schema", "lakeflow_jobs_task_values")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
assert all(re.fullmatch(r"\w+", x) for x in (catalog, schema)), "use plain catalog and schema names"
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load 1,200 synthetic shipments
# MAGIC Uses `range()` with deterministic expressions and fixed-length route padding so manifest byte counts are reproducible.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT OVERWRITE shipment_batches
# MAGIC SELECT
# MAGIC   concat('SHP-', lpad(cast(id + 1 AS STRING), 6, '0')) AS shipment_id,
# MAGIC   element_at(array('NA-WEST', 'NA-EAST', 'EU-CENTRAL', 'APAC-NORTH'), cast(id % 4 AS INT) + 1) AS region,
# MAGIC   element_at(array('FreightLine', 'NordicAir', 'PacificRail', 'MetroVan'), cast(floor(id / 4) % 4 AS INT) + 1) AS carrier,
# MAGIC   cast((id * 17) % 95 AS INT) AS delay_minutes,
# MAGIC   ((id * 17) % 95) > 30 AS sla_breached,
# MAGIC   concat('hub=H', cast((id % 12) + 1 AS STRING), ';lane=L', cast((id % 25) + 1 AS STRING), ';priority=', CASE WHEN (id % 5) = 0 THEN 'HIGH' ELSE 'STD' END, ';checkpoint=', repeat('x', 80)) AS route_notes
# MAGIC FROM range(1200)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reset audit table for a clean run
# MAGIC Clears prior `manifest_audit` rows so every job run starts clean.

# COMMAND ----------

# MAGIC %sql
# MAGIC TRUNCATE TABLE manifest_audit
