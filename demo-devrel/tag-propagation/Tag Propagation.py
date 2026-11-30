# Databricks notebook source
# DBTITLE 1,Getting started with tag propagation
# MAGIC %md
# MAGIC ## Getting started with tag propagation
# MAGIC Tag once at the source, and the tag and its ABAC protection follow the data downstream.
# MAGIC
# MAGIC 1. Create a source table
# MAGIC 2. Create a governed tag and turn on propagation
# MAGIC 3. Create an ABAC column mask tied to the tag
# MAGIC 4. Assign the tag to the sensitive column
# MAGIC 5. Create a new table derived from the original (CTAS), with no tagging
# MAGIC 6. Insert data into the new table and see it masked
# MAGIC
# MAGIC Requires serverless or DBR 19+, and the Tag propagation preview enabled by a workspace admin.

# COMMAND ----------

# DBTITLE 1,1. Create a source table
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS demo_tag_propagation.quickstart;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE demo_tag_propagation.quickstart.customers (
# MAGIC   customer_id   INT,
# MAGIC   full_name     STRING,
# MAGIC   email         STRING,
# MAGIC   ssn           STRING,
# MAGIC   phone         STRING,
# MAGIC   date_of_birth DATE,
# MAGIC   city          STRING,
# MAGIC   country       STRING,
# MAGIC   segment       STRING,
# MAGIC   signup_date   DATE,
# MAGIC   lifetime_value DECIMAL(10,2)
# MAGIC );
# MAGIC
# MAGIC INSERT INTO demo_tag_propagation.quickstart.customers VALUES
# MAGIC   (1, 'Alice Martin', 'alice@acme.com', '123-45-6789', '+1-415-555-0101', DATE'1988-03-14', 'San Francisco', 'USA',     'Enterprise', DATE'2021-06-01', 48250.00),
# MAGIC   (2, 'Bob Chen',     'bob@acme.com',   '234-56-7890', '+1-212-555-0102', DATE'1992-07-22', 'New York',      'USA',     'SMB',        DATE'2022-01-15', 12890.50),
# MAGIC   (3, 'Carla Diaz',   'carla@acme.com', '345-67-8901', '+34-91-555-0103', DATE'1985-11-02', 'Madrid',        'Spain',   'Mid-Market', DATE'2020-09-30', 27640.75),
# MAGIC   (4, 'David Kim',    'david@acme.com', '456-78-9012', '+82-2-555-0104',  DATE'1990-01-19', 'Seoul',         'Korea',   'Enterprise', DATE'2023-03-12', 61300.00),
# MAGIC   (5, 'Eva Novak',    'eva@acme.com',   '567-89-0123', '+420-2-555-0105', DATE'1995-05-08', 'Prague',        'Czechia', 'SMB',        DATE'2024-02-20',  5420.25),
# MAGIC   (6, 'Farid Haddad', 'farid@acme.com', '678-90-1234', '+212-5-555-0106', DATE'1983-09-27', 'Casablanca',    'Morocco', 'Mid-Market', DATE'2021-11-05', 33175.00);
# MAGIC
# MAGIC SELECT * FROM demo_tag_propagation.quickstart.customers;

# COMMAND ----------

# DBTITLE 1,2a. Create a governed tag
# MAGIC %sql
# MAGIC CREATE GOVERNED TAG pii_quickstart
# MAGIC   DESCRIPTION 'PII classification for the tag propagation quickstart'
# MAGIC   VALUES ('ssn', 'email');

# COMMAND ----------

# DBTITLE 1,2b. Turn on tag propagation

# Same as UI: Catalog > Govern > Governed Tags > pii_quickstart > Configure > Tag propagation ON > Save
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
resp = w.api_client.do(
    "PATCH",
    "/api/2.1/tag-policies/pii_quickstart",
    query={"update_mask": "propagation_config"},
    body={
        "tag_key": "pii_quickstart",
        "propagation_config": {
            "enabled": True,
            "conflict_resolution": {"default_value_override": {"default_value": "ssn"}},
        },
    },
)
print(resp["propagation_config"])

# COMMAND ----------

# DBTITLE 1,3. Create ABAC column masks
# MAGIC %sql
# MAGIC -- Masking function: keep only the last 4 characters
# MAGIC CREATE OR REPLACE FUNCTION demo_tag_propagation.quickstart.mask_ssn(val STRING)
# MAGIC   RETURNS STRING
# MAGIC   RETURN CONCAT('***-**-', RIGHT(val, 4));
# MAGIC
# MAGIC -- ABAC policy: mask every column tagged pii_quickstart = 'ssn' anywhere in this schema
# MAGIC CREATE OR REPLACE POLICY mask_ssn_quickstart
# MAGIC ON SCHEMA demo_tag_propagation.quickstart
# MAGIC COMMENT 'Mask columns tagged pii_quickstart=ssn'
# MAGIC COLUMN MASK demo_tag_propagation.quickstart.mask_ssn
# MAGIC TO `account users`
# MAGIC FOR TABLES
# MAGIC MATCH COLUMNS has_tag_value('pii_quickstart', 'ssn') AS ssn_col
# MAGIC ON COLUMN ssn_col;
# MAGIC
# MAGIC -- Email masking function: hide the local part, keep the domain
# MAGIC CREATE OR REPLACE FUNCTION demo_tag_propagation.quickstart.mask_email(val STRING)
# MAGIC   RETURNS STRING
# MAGIC   RETURN CONCAT('****@', SPLIT_PART(val, '@', 2));
# MAGIC
# MAGIC -- ABAC policy: mask every column tagged pii_quickstart = 'email' anywhere in this schema
# MAGIC CREATE OR REPLACE POLICY mask_email_quickstart
# MAGIC ON SCHEMA demo_tag_propagation.quickstart
# MAGIC COMMENT 'Mask columns tagged pii_quickstart=email'
# MAGIC COLUMN MASK demo_tag_propagation.quickstart.mask_email
# MAGIC TO `account users`
# MAGIC FOR TABLES
# MAGIC MATCH COLUMNS has_tag_value('pii_quickstart', 'email') AS email_col
# MAGIC ON COLUMN email_col;

# COMMAND ----------

# DBTITLE 1,4. Assign the tag to the source columns
# MAGIC %sql
# MAGIC ALTER TABLE demo_tag_propagation.quickstart.customers
# MAGIC   ALTER COLUMN ssn SET TAGS ('pii_quickstart' = 'ssn');
# MAGIC
# MAGIC ALTER TABLE demo_tag_propagation.quickstart.customers
# MAGIC   ALTER COLUMN email SET TAGS ('pii_quickstart' = 'email');
# MAGIC
# MAGIC -- The source columns are now masked
# MAGIC SELECT * FROM demo_tag_propagation.quickstart.customers;

# COMMAND ----------

# DBTITLE 1,5. Create a derived table (no tagging)
# MAGIC %sql
# MAGIC -- Drop + CTAS (not CREATE OR REPLACE) so the new table is freshly derived and tags propagate on every rerun
# MAGIC DROP TABLE IF EXISTS demo_tag_propagation.quickstart.customers_copy;
# MAGIC
# MAGIC CREATE TABLE demo_tag_propagation.quickstart.customers_copy AS
# MAGIC SELECT * FROM demo_tag_propagation.quickstart.customers;
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,6. Insert into the new table and see masking
# MAGIC %sql
# MAGIC -- A brand-new, unmasked SSN written directly into the derived table
# MAGIC INSERT INTO demo_tag_propagation.quickstart.customers_copy VALUES
# MAGIC   (7, 'New Customer', 'new@acme.com', '999-88-7777', '+1-650-555-0199', DATE'1999-12-31', 'Austin', 'USA', 'SMB', CURRENT_DATE(), 0.00);
# MAGIC
# MAGIC -- It comes back masked: the policy follows the propagated tag
# MAGIC SELECT * FROM demo_tag_propagation.quickstart.customers_copy ORDER BY customer_id;

# COMMAND ----------

# DBTITLE 1,Reset
# MAGIC %md
# MAGIC ### Reset (run before the next take)
# MAGIC Uncomment and run the cell below to remove everything this demo created.

# COMMAND ----------

# DBTITLE 1,Cleanup
# MAGIC %sql
# MAGIC DROP SCHEMA IF EXISTS demo_tag_propagation.quickstart CASCADE;
# MAGIC DROP GOVERNED TAG pii_quickstart;