# Databricks notebook source
# 03_gold_feature_store.py
# ─────────────────────────────────────────────────────────────────────────────
# GOLD LAYER — Silver events → Session-level features for RL training
#
# Computes session-grain features consumed by:
#   1. Feast Feature Store (online serving for inference)
#   2. RL training pipeline (reward signal + behavioral features)
#   3. Model evaluation framework (A/B test metrics)
#
# Schedule: Triggered every 15 minutes
# ─────────────────────────────────────────────────────────────────────────────

# COMMAND ----------

import pyspark.sql.functions as F
from delta import DeltaTable
from pyspark.sql import SparkSession, Window

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions", "50")

# COMMAND ----------

STORAGE_ACCOUNT = dbutils.secrets.get("copilot-telemetry", "storage-account")
STORAGE_KEY      = dbutils.secrets.get("copilot-telemetry", "storage-key")
ADLS_CONTAINER   = "telemetry-lakehouse"
BASE_PATH        = f"abfss://{ADLS_CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net"

GOLD_SESSION_PATH    = f"{BASE_PATH}/gold/session_features"
GOLD_VARIANT_PATH    = f"{BASE_PATH}/gold/variant_metrics"
CHECKPOINT_PATH      = f"{BASE_PATH}/_checkpoints/gold_feature_store"
FEAST_OFFLINE_PATH   = f"{BASE_PATH}/feature-store/session_features"

spark.conf.set(f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net", STORAGE_KEY)

# COMMAND ----------

silver_stream = (
    spark.readStream
    .format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", "latest")
    .table("silver.telemetry_events")
    .filter(~F.col("is_test_traffic"))        # Exclude bot/test sessions from ML features
)

# COMMAND ----------

def compute_gold_features(batch_df, batch_id):
    """
    Aggregate Silver events → session-grain Gold features.
    These features feed both the Feast Feature Store and RL training.
    """

    # ── Session-level feature aggregation ─────────────────────────────────
    session_features = (
        batch_df
        .groupBy("session_id", "user_id_hash", "tenant_id", "model_variant", "event_date")
        .agg(
            # Volume features
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("signal_type") == "prompt_submitted", 1).otherwise(0)).alias("prompt_count"),
            F.sum(F.coalesce("total_tokens", F.lit(0))).alias("total_tokens_consumed"),

            # Latency features
            F.avg("response_latency_ms").alias("avg_latency_ms"),
            F.percentile_approx("response_latency_ms", 0.95).alias("p95_latency_ms"),
            F.max("response_latency_ms").alias("max_latency_ms"),

            # Reward signal components
            F.sum(F.when(F.col("signal_type") == "thumbs_up", 1).otherwise(0)).alias("thumbs_up_count"),
            F.sum(F.when(F.col("signal_type") == "thumbs_down", 1).otherwise(0)).alias("thumbs_down_count"),
            F.sum(F.when(F.col("signal_type") == "copy_action", 1).otherwise(0)).alias("copy_action_count"),
            F.sum(F.when(F.col("signal_type") == "correction_made", 1).otherwise(0)).alias("correction_count"),
            F.sum(F.when(F.col("signal_type") == "regenerate_request", 1).otherwise(0)).alias("regenerate_count"),
            F.avg(F.coalesce("correction_edit_distance", F.lit(0))).alias("avg_correction_distance"),

            # Engagement features
            F.avg("context_window_pct_used").alias("avg_context_utilization"),
            F.countDistinct("prompt_category").alias("unique_categories_used"),

            # Session timing
            F.min("event_timestamp").alias("session_start_ts"),
            F.max("event_timestamp").alias("session_end_ts"),
        )
        # Compute session duration
        .withColumn("session_duration_sec",
            (F.unix_timestamp("session_end_ts") - F.unix_timestamp("session_start_ts")).cast("double"))

        # ── Reward score computation ─────────────────────────────────────
        # Normalized weighted reward: positive signals – negative signals
        .withColumn("raw_reward",
            (F.col("thumbs_up_count") * 0.4)
            + (F.col("copy_action_count") * 0.2)
            - (F.col("thumbs_down_count") * 0.3)
            - (F.least(F.col("correction_count"), F.lit(5)) * 0.02)
            - (F.col("regenerate_count") * 0.15)
        )
        .withColumn("reward_score",
            F.greatest(F.lit(0.0), F.least(F.lit(1.0), F.lit(0.5) + F.col("raw_reward"))))

        # ── Feature engineering for ML ───────────────────────────────────
        .withColumn("tokens_per_prompt",
            F.when(F.col("prompt_count") > 0,
                F.col("total_tokens_consumed") / F.col("prompt_count")).otherwise(F.lit(0.0)))
        .withColumn("positive_rate",
            F.when(F.col("total_events") > 0,
                (F.col("thumbs_up_count") + F.col("copy_action_count")) / F.col("total_events"))
            .otherwise(F.lit(0.0)))
        .withColumn("negative_rate",
            F.when(F.col("total_events") > 0,
                (F.col("thumbs_down_count") + F.col("correction_count")) / F.col("total_events"))
            .otherwise(F.lit(0.0)))
        .withColumn("feature_computed_at", F.current_timestamp())
    )

    # ── Write to Gold Delta table ──────────────────────────────────────────
    if session_features.isEmpty():
        return

    gold_table = DeltaTable.forName(spark, "gold.session_features")
    (
        gold_table.alias("target")
        .merge(
            session_features.alias("source"),
            "target.session_id = source.session_id AND target.model_variant = source.model_variant"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    # ── Write to Feast offline store (ADLS Parquet) ────────────────────────
    (
        session_features
        .write
        .mode("append")
        .partitionBy("event_date", "model_variant")
        .parquet(FEAST_OFFLINE_PATH)
    )

    # ── A/B Variant metrics aggregate ─────────────────────────────────────
    variant_metrics = (
        session_features
        .groupBy("model_variant", "event_date")
        .agg(
            F.count("session_id").alias("session_count"),
            F.avg("reward_score").alias("avg_reward_score"),
            F.avg("avg_latency_ms").alias("avg_latency_ms"),
            F.avg("prompt_count").alias("avg_prompts_per_session"),
            F.avg("positive_rate").alias("avg_positive_rate"),
            F.avg("negative_rate").alias("avg_negative_rate"),
        )
        .withColumn("metrics_computed_at", F.current_timestamp())
    )

    (
        variant_metrics.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .partitionBy("event_date")
        .save(GOLD_VARIANT_PATH)
    )

    print(f"Batch {batch_id}: wrote {session_features.count()} session features to Gold + Feast")


# COMMAND ----------

# Create Gold tables
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS gold.session_features
    USING DELTA
    PARTITIONED BY (event_date, model_variant)
    LOCATION '{GOLD_SESSION_PATH}'
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'quality'                          = 'gold',
        'layer'                            = 'medallion',
        'consumer'                         = 'feast,rl_training,model_eval'
    )
""")

# COMMAND ----------

(
    silver_stream
    .writeStream
    .foreachBatch(compute_gold_features)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="15 minutes")
    .start()
)
