from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Landing folder is passed in from the pipeline's `configuration` block (resources/pl837.pipeline.yml)
LANDING_PATH = spark.conf.get("landing_path")

# Explicit schema: Auto Loader does no inference, so the table shape is fixed by this contract.
SUBSCRIBER_SCHEMA = """
    subscriber_id           STRING,
    payer_id                STRING,
    member_id               STRING,
    group_number            STRING,
    plan_name               STRING,
    relationship_code       STRING,
    last_name               STRING,
    first_name              STRING,
    middle_initial          STRING,
    birth_date              DATE,
    gender_code             STRING,
    address_line1           STRING,
    city                    STRING,
    state                   STRING,
    zip_code                STRING,
    coverage_effective_date DATE,
    coverage_end_date       DATE,
    cdc_ts                  TIMESTAMP
"""


@dp.table(
    name="bronze_subscriber",
    comment="Raw 837 subscriber records ingested from the landing volume with Auto Loader.",
    table_properties={"quality": "bronze"},
)
# Warn-only: keeps malformed rows in bronze but counts them in the pipeline's data quality metrics.
@dp.expect("no_rescued_data", "_rescued_data IS NULL")
def bronze_subscriber():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(SUBSCRIBER_SCHEMA)
        # Constraint 1: no schema evolution. New/unknown columns never change the table.
        .option("cloudFiles.schemaEvolutionMode", "none")
        # Constraint 2: anything that doesn't fit the schema (bad casts, extra columns) goes here as JSON.
        .option("rescuedDataColumn", "_rescued_data")
        .option("mode", "PERMISSIVE")
        .option("dateFormat", "yyyy-MM-dd")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .load(LANDING_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingest_ts", F.current_timestamp())
    )
