# Databricks notebook source
# 01_bronze_ingestion.py
# ─────────────────────────────────────────────────────────────────────────────
# BRONZE LAYER — Raw EventHubs telemetry → Delta Lake Bronze table
#
# Reads directly from Azure EventHubs using Databricks Structured Streaming
# with EventHubs connector. Writes raw events to Delta Lake with schema
# enforcement and late-data watermarking.
#
# Schedule: Always-on streaming job (Continuous trigger)
# ─────────────────────────────────────────────────────────────────────────────

# COMMAND ----------

# %pip install azure-eventhub azure-storage-blob

# COMMAND ----------

import json
from datetime import datetime

import pyspark.sql.functions as F
from delta import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions", "200")          # Tune for cluster size
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")

# COMMAND ----------

# Configuration — secrets fetched from Databricks Secret Scope
EVENTHUB_NAMESPACE = dbutils.secrets.get("copilot-telemetry", "eventhub-namespace")
EVENTHUB_NAME      = dbutils.secrets.get("copilot-telemetry", "eventhub-name")
EVENTHUB_CONN_STR  = dbutils.secrets.get("copilot-telemetry", "eventhub-connection-string")
STORAGE_ACCOUNT    = dbutils.secrets.get("copilot-telemetry", "storage-account")
STORAGE_KEY        = dbutils.secrets.get("copilot-telemetry", "storage-key")
ADLS_CONTAINER     = "telemetry-lakehouse"

BRONZE_PATH        = f"abfss://{ADLS_CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/bronze/telemetry"
CHECKPOINT_PATH    = f"abfss://{ADLS_CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/_checkpoints/bronze_ingestion"

spark.conf.set(f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net", STORAGE_KEY)

# COMMAND ----------

# EventHubs Structured Streaming source configuration
eventhub_conf = {
    "eventhubs.connectionString": sc._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt(
        EVENTHUB_CONN_STR
    ),
    "eventhubs.consumerGroup":    "databricks-streaming-cg",
    "eventhubs.startingPosition": json.dumps({"offset": "-1", "seqNo": -1, "enqueuedTime": None, "isInclusive": True}),
    "eventhubs.maxEventsPerTrigger": 50000,    # Up to 50k events per micro-batch
    "eventhubs.receiverTimeout":     "PT1M",
    "eventhubs.operationTimeout":    "PT3M",
}

# COMMAND ----------

# Raw schema — EventHubs message body is JSON, parsed below
raw_telemetry_schema = StructType([
    StructField("event_id",                StringType(),    False),
    StructField("session_id",              StringType(),    False),
    StructField("user_id_hash",            StringType(),    False),
    StructField("tenant_id",               StringType(),    False),
    StructField("signal_type",             StringType(),    False),
    StructField("timestamp_utc",           StringType(),    False),  # Parse to timestamp after
    StructField("model_variant",           StringType(),    True),
    StructField("prompt_category",         StringType(),    True),
    StructField("prompt_token_count",      IntegerType(),   True),
    StructField("response_token_count",    IntegerType(),   True),
    StructField("response_latency_ms",     DoubleType(),    True),
    StructField("context_window_pct_used", DoubleType(),    True),
    StructField("user_rating",             IntegerType(),   True),
    StructField("correction_edit_distance",IntegerType(),   True),
    StructField("time_to_first_action_ms", DoubleType(),    True),
    StructField("client_platform",         StringType(),    True),
    StructField("client_version",          StringType(),    True),
    StructField("region",                  StringType(),    True),
    StructField("schema_version",          StringType(),    True),
    # Consumer-side enrichment fields
    StructField("_consumer_ingested_at",   StringType(),    True),
    StructField("_eventhub_offset",        StringType(),    True),
    StructField("_eventhub_sequence_number", StringType(),  True),
    StructField("_partition_id",           StringType(),    True),
])

# COMMAND ----------

# Read from EventHubs
raw_stream = (
    spark.readStream
    .format("eventhubs")
    .options(**eventhub_conf)
    .load()
)

# COMMAND ----------

# Parse JSON body and cast types
parsed_stream = (
    raw_stream
    .select(
        F.from_json(F.col("body").cast("string"), raw_telemetry_schema).alias("data"),
        F.col("enqueuedTime").alias("_eventhub_enqueued_time"),
        F.col("partitionId").alias("_eventhub_partition"),
    )
    .select("data.*", "_eventhub_enqueued_time", "_eventhub_partition")
    # Parse ISO timestamp string → proper TimestampType
    .withColumn("event_timestamp",    F.to_timestamp("timestamp_utc"))
    .withColumn("ingested_timestamp", F.current_timestamp())
    # Partition columns for efficient downstream reads
    .withColumn("event_date",   F.to_date("event_timestamp"))
    .withColumn("event_hour",   F.hour("event_timestamp"))
    # Late-data watermarking: allow events up to 10 minutes late
    .withWatermark("event_timestamp", "10 minutes")
    # Drop exact duplicates (EventHubs at-least-once delivery)
    .dropDuplicates(["event_id"])
    # Reject obviously malformed rows
    .filter(F.col("event_id").isNotNull() & F.col("session_id").isNotNull())
)

# COMMAND ----------

# Create Bronze Delta table if it doesn't exist
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS bronze.telemetry_events
    USING DELTA
    PARTITIONED BY (event_date, event_hour)
    LOCATION '{BRONZE_PATH}'
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact'   = 'true',
        'delta.enableChangeDataFeed'       = 'true',
        'quality'                          = 'bronze',
        'layer'                            = 'medallion'
    )
""")

# COMMAND ----------

# Write stream to Delta Lake Bronze
(
    parsed_stream
    .writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .option("mergeSchema", "true")             # Allow schema evolution without manual DDL
    .partitionBy("event_date", "event_hour")
    .trigger(processingTime="30 seconds")      # Micro-batch every 30 seconds
    .toTable("bronze.telemetry_events")
)

# COMMAND ----------

print(f"[{datetime.utcnow().isoformat()}] Bronze ingestion stream started.")
print(f"Writing to: {BRONZE_PATH}")
print(f"Checkpoint: {CHECKPOINT_PATH}")
