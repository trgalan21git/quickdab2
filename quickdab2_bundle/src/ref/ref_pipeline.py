# ref_pipeline.py  -- control-table-driven Lakeflow pipeline
from pyspark import pipelines as dp
from pyspark.sql import functions as F
 
# Values come from the pipeline YAML "configuration" block
catalog = spark.conf.get("ref_catalog")
group   = spark.conf.get("load_group")
 
# PHASE 1 (graph build): read the instructions once
rows = (spark.table(f"{catalog}.ctl.ingest_config")
        .where((F.col("load_group") == group) & F.col("is_active"))
        .collect())
 
print(f"{len(rows)} active rows for load_group={group}")
 
def make_tables(row):
    """Register one bronze and one silver materialized view for a control row."""
    bronze_name = f"{catalog}.bronze.{row.target_table}"
    silver_name = f"{catalog}.silver.{row.target_table}"
 
    # BRONZE: raw copy + audit columns, no business logic
    @dp.materialized_view(name=bronze_name,
                          comment=f"Raw full reload of {row.source_table}")
    def bronze_mv():
        return (spark.read.table(f"{catalog}.{row.source_table}")   # connect + extract
                .withColumn("_source_table", F.lit(row.source_table))
                .withColumn("_load_ts", F.current_timestamp()))
 
    # SILVER: row-specific filter from config + shared cleanup
    @dp.materialized_view(name=silver_name,
                          comment=f"Curated {row.target_table}")
    def silver_mv():
        df = spark.read.table(bronze_name)
        if row.filter_expr:                       # per-table rule (config)
            df = df.where(row.filter_expr)
        if "name" in df.columns:                  # shared rule (code)
            df = df.withColumn("name", F.upper(F.trim(F.col("name"))))
        return df
 
# The loop: same function, different row each pass
for row in rows:
    if row.load_type == "full":
        make_tables(row)
    else:
        raise ValueError(f"Unsupported load_type '{row.load_type}' for {row.target_table}")
