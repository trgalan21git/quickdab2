# Databricks notebook source
# setup_ref_sources.py  -- Task 1 of job ref_load
# Plays the role of Epic Clarity and writes the control table.
 
dbutils.widgets.text("catalog", "quickdab2_dev")   # job overrides this value
catalog = dbutils.widgets.get("catalog")
print(f"Target catalog: {catalog}")
 
# 1. Schemas: source stand-in, control, bronze, silver
for s in ["src_clarity", "ctl", "bronze", "silver"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{s}")
 
# COMMAND ----------
 
# 2. Simulated Clarity reference (ZC_) tables
spark.sql(f"""CREATE OR REPLACE TABLE {catalog}.src_clarity.zc_sex AS
  SELECT * FROM VALUES (1,'Female'),(2,'Male'),(3,'Unknown')
  AS t(sex_c, name)""")
 
spark.sql(f"""CREATE OR REPLACE TABLE {catalog}.src_clarity.zc_patient_status AS
  SELECT * FROM VALUES (1,'Alive'),(2,'Deceased')
  AS t(patient_status_c, name)""")
 
spark.sql(f"""CREATE OR REPLACE TABLE {catalog}.src_clarity.zc_fin_class AS
  SELECT * FROM VALUES (1,'Commercial'),(2,'Medicare'),(3,'Medicaid'),(4,'Self-pay')
  AS t(fin_class_c, name)""")
 
# COMMAND ----------
 
# 3. Control table -- this VALUES list (in Git) is the source of truth
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.ctl.ingest_config AS
SELECT * FROM VALUES
  ('src_clarity.zc_sex',            'zc_sex',
       'full', 'clarity_ref', true,  'sex_c <> 3'),
  ('src_clarity.zc_patient_status', 'zc_patient_status',
       'full', 'clarity_ref', true,  NULL),
  ('src_clarity.zc_fin_class',      'zc_fin_class',
       'full', 'clarity_ref', false, NULL)
AS t(source_table, target_table, load_type, load_group, is_active, filter_expr)
""")
 
display(spark.table(f"{catalog}.ctl.ingest_config"))

