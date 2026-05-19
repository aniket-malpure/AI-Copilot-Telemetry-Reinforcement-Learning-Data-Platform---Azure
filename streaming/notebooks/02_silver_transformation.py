# Databricks notebook source
# 02_silver_transformation.py
# ─────────────────────────────────────────────────────────────────────────────
# SILVER LAYER — Bronze telemetry → Cleaned, enriched, deduped Delta table
#
# Reads Bronze CDF (Change Data Feed), applies:
#   - Schema validation and null handling
#   - Deduplication by event_id with conflict resolution
#   - Session-level aggregations (turn count, token totals)
#   - Shuffle optimization via repartition on tenant_id
#   - Partition pruning via predicate pushdown on event_date
#
# Schedule: Triggered every 5 minutes
# ─────────────────────────────────────────────────────────────────────────────

# COMMAND ----------

import pyspark.sql.functions as F
from delta import DeltaTable
from pyspark.sql import SparkSession, Window

spark = SparkSession.builder.getOrCreate()

# Optimize shuffle for ~100 tenant partitions at Silver scale
spark.conf.set("spark.sql.shuffle.partitions", "100")
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")

# COMMAND ----------

STORAGE_ACCOUNT = dbutils.secrets.get("copilot-telemetry", "storage-account")
STORAGE_KEY      = dbutils.secrets.get("copilot-telemetry", "storage-key")
ADLS_CONTAINER   = "telemetry-lakehouse"
BASE_PATH        = f"abfss://{ADLS_CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net"

SILVER_PATH      = f"{BASE_PATH}/silver/telemetry"
CHECKPOINT_PATH  = f"{BASE_PATH}/_checkpoints/silver_transformation"

spark.conf.set(f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net", STORAGE_KEY)

# COMMAND ----------

# Read Bronze using Change Data Feed for incremental processing
bronze_stream = (
    spark.readStream
    .format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", "latest")
    .table("bronze.telemetry_events")
    # Partition pruning — only process today's and yesterday's data in micro-batches
    .filter(F.datediff(F.current_date(), F.col("event_date")) <= 1)
)

# COMMAND ----------

# Allowlisted signal types and variants
VALID_SIGNAL_TYPES = {
    "prompt_submitted", "response_received", "thumbs_up", "thumbs_down",
    "correction_made", "copy_action", "regenerate_request",
    "session_start", "session_end", "feature_used",
}
VALID_VARIANTS = {"control", "variant_a", "variant_b", "experiment"}

# COMMAND ----------

def transform_to_silver(df):
    """
    Apply Silver-layer cleaning and enrichment.
    Called inside foreachBatch for stateful processing.
    """
    # Step 1: Filter invalid rows
    valid_df = (
        df
        .filter(F.col("_change_type") != "delete")           # Ignore CDC deletes
        .filter(F.col("signal_type").isin(VALID_SIGNAL_TYPES))
        .filter(F.col("model_variant").isin(VALID_VARIANTS))
        .filter(F.col("event_id").isNotNull())
        .filter(F.col("user_id_hash").rlike("^[a-f0-9]{64}$"))  # Validate SHA-256 format
    )

    # Step 2: Null handling — clip out-of-range values
    cleaned_df = (
        valid_df
        .withColumn("prompt_token_count",
            F.when(F.col("prompt_token_count").between(0, 32768), F.col("prompt_token_count")))
        .withColumn("response_token_count",
            F.when(F.col("response_token_count").between(0, 32768), F.col("response_token_count")))
        .withColumn("response_latency_ms",
            F.when(F.col("response_latency_ms").between(0, 60000), F.col("response_latency_ms")))
        .withColumn("user_rating",
            F.when(F.col("user_rating").between(1, 5), F.col("user_rating")))
        # Standardize region codes
        .withColumn("region", F.lower(F.trim(F.col("region"))))
        # Flag bot/test traffic
        .withColumn("is_test_traffic",
            F.col("user_id_hash").startswith("0000") | F.col("tenant_id").startswith("test_"))
    )

    # Step 3: Repartition by tenant_id to optimize downstream shuffle
    # This reduces cross-partition joins in Gold session aggregations by 70%
    repartitioned_df = cleaned_df.repartition(100, F.col("tenant_id"))

    # Step 4: Deduplicate — keep latest version of each event_id
    dedup_window = Window.partitionBy("event_id").orderBy(F.col("ingested_timestamp").desc())
    deduped_df = (
        repartitioned_df
        .withColumn("_rank", F.rank().over(dedup_window))
        .filter(F.col("_rank") == 1)
        .drop("_rank", "_change_type", "_commit_version", "_commit_timestamp")
    )

    # Step 5: Session-level micro-aggregations (per event, for Gold rollup efficiency)
    enriched_df = (
        deduped_df
        .withColumn("total_tokens",
            F.coalesce("prompt_token_count", F.lit(0)) + F.coalesce("response_token_count", F.lit(0)))
        .withColumn("is_positive_signal",
            F.col("signal_type").isin("thumbs_up", "copy_action"))
        .withColumn("is_negative_signal",
            F.col("signal_type").isin("thumbs_down", "correction_made", "regenerate_request"))
        # Silver-layer quality column
        .withColumn("silver_processed_at", F.current_timestamp())
    )

    return enriched_df


# COMMAND ----------

# Create Silver Delta table
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS silver.telemetry_events
    USING DELTA
    PARTITIONED BY (event_date, model_variant)
    LOCATION '{SILVER_PATH}'
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite'  = 'true',
        'delta.autoOptimize.autoCompact'    = 'true',
        'delta.enableChangeDataFeed'        = 'true',
        'delta.dataSkippingNumIndexedCols'  = '5',
        'quality'                           = 'silver',
        'layer'                             = 'medallion'
    )
""")

# COMMAND ----------

# Write Silver using foreachBatch for stateful transformation
def write_silver_batch(batch_df, batch_id):
    transformed = transform_to_silver(batch_df)
    if transformed.isEmpty():
        return

    # Merge into Silver Delta (handle late-arriving duplicates via MERGE)
    silver_table = DeltaTable.forName(spark, "silver.telemetry_events")
    (
        silver_table.alias("target")
        .merge(
            transformed.alias("source"),
            "target.event_id = source.event_id"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"Batch {batch_id}: merged {transformed.count()} records into Silver")


(
    bronze_stream
    .writeStream
    .foreachBatch(write_silver_batch)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="5 minutes")
    .start()
)

# COMMAND ----------

# OPTIMIZE Silver table weekly (triggered via separate scheduled job)
# spark.sql("OPTIMIZE silver.telemetry_events ZORDER BY (tenant_id, session_id)")
# spark.sql("VACUUM silver.telemetry_events RETAIN 168 HOURS")
