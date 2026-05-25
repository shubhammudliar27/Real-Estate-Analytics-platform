# Databricks notebook source
# UAE Real Estate — Silver: fact_viewings
# Lakeflow Spark Declarative Pipelines (DLT)
#
# Source  : 01_bronze.property_viewings   (Streaming Table)
# Output  : 02_silver.fact_viewings       (Streaming Table)
#
# Transformations:
#   ✓ Data quality enforcement
#   ✓ Timestamp parsing + temporal dimensions
#   ✓ Viewing funnel position (first / middle / last)
#   ✓ Conversion flag (led_to_offer)
#   ✓ Interest level scoring (Hot=3, Warm=2, Cold=1) for aggregation
#   ✓ Duration bucketing

import dlt
from pyspark.sql import functions as F

# ══════════════════════════════════════════════════════════════════════════════
# DATA QUALITY CONSTRAINTS
# ══════════════════════════════════════════════════════════════════════════════

QUALITY_RULES = {
    "valid_viewing_id"       : "viewing_id IS NOT NULL AND viewing_id LIKE 'VIEW-%'",
    "valid_property_id"      : "property_id IS NOT NULL",
    "valid_client_id"        : "client_id IS NOT NULL",
    "valid_agent_id"         : "agent_id IS NOT NULL",
    "valid_viewing_date"     : "viewing_date IS NOT NULL",
    "valid_viewing_type"     : "viewing_type IN ('In-Person', 'Virtual Tour')",
    "valid_feedback_score"   : "feedback_score BETWEEN 1 AND 5",
    "valid_interest_level"   : "interest_level IN ('Hot', 'Warm', 'Cold')",
    "valid_duration"         : "duration_mins BETWEEN 5 AND 240",
}


# ══════════════════════════════════════════════════════════════════════════════
# SILVER STREAMING TABLE: fact_viewings
# ══════════════════════════════════════════════════════════════════════════════

@dlt.expect_all_or_drop(QUALITY_RULES)
@dlt.table(
    name="fact_viewings",
    comment="Silver: validated property viewing events with funnel position and interest scoring",
    table_properties={
        "quality"                        : "silver",
        "pipelines.autoOptimize.managed" : "true",
        "delta.enableChangeDataFeed"     : "true",
    },
    partition_cols=["emirate"],
)
def silver_fact_viewings():
    return (
        spark.read.table("ws_realestate.01_bronze.property_viewings")

        .drop("_rescued_data", "_commit_timestamp", "_change_type")

        # ── Timestamp parsing ─────────────────────────────────────────────────
        .withColumn("viewing_timestamp", F.to_timestamp("viewing_date"))
        .withColumn("viewing_date",      F.to_date("viewing_timestamp"))
        .withColumn("viewing_year",      F.year("viewing_timestamp"))
        .withColumn("viewing_month",     F.month("viewing_timestamp"))
        .withColumn("viewing_quarter",   F.concat(F.lit("Q"), F.ceil(F.month("viewing_timestamp") / 3).cast("string")))
        .withColumn("hour_of_day",       F.hour("viewing_timestamp"))
        .withColumn("day_of_week",       F.date_format("viewing_timestamp", "EEEE"))
        .withColumn("is_uae_weekend",    F.dayofweek("viewing_timestamp").isin([6, 7]))

        # ── Interest level numeric score ──────────────────────────────────────
        .withColumn(
            "interest_score",
            F.when(F.col("interest_level") == "Hot",  3)
             .when(F.col("interest_level") == "Warm", 2)
             .otherwise(1)
        )

        # ── Duration bucket ───────────────────────────────────────────────────
        .withColumn(
            "duration_bucket",
            F.when(F.col("duration_mins") <= 20,  "Quick (<20 min)")
             .when(F.col("duration_mins") <= 40,  "Standard (20-40 min)")
             .when(F.col("duration_mins") <= 60,  "Extended (40-60 min)")
             .otherwise("Deep Dive (>60 min)")
        )

        # ── Viewing type flags ────────────────────────────────────────────────
        .withColumn("is_virtual",   F.col("viewing_type") == "Virtual Tour")
        .withColumn("is_in_person", F.col("viewing_type") == "In-Person")

        # ── Peak time flags ───────────────────────────────────────────────────
        .withColumn(
            "is_peak_hour",
            F.col("hour_of_day").isin([10, 11, 12, 17, 18, 19, 20])
        )

        .select(
            "viewing_id", "transaction_id", "property_id", "client_id", "agent_id",
            "viewing_timestamp", "viewing_date", "viewing_year", "viewing_month",
            "viewing_quarter", "hour_of_day", "day_of_week", "is_uae_weekend", "is_peak_hour",
            "emirate", "area", "property_type",
            "viewing_type", "is_virtual", "is_in_person",
            "duration_mins", "duration_bucket",
            "interest_level", "interest_score",
            "feedback_score",
            "converted_to_offer", "follow_up_scheduled",
            F.col("feedback_notes").alias("notes"),
        )
    )


# ══════════════════════════════════════════════════════════════════════════════
# SILVER STREAMING TABLE: fact_inquiries
# Sourced from the real-time Event Hub stream (bronze.inquiries)
# ══════════════════════════════════════════════════════════════════════════════

INQUIRY_QUALITY_RULES = {
    "valid_inquiry_id"       : "inquiry_id IS NOT NULL",
    "valid_property_id"      : "property_id IS NOT NULL",
    "valid_inquiry_timestamp": "inquiry_timestamp IS NOT NULL",
    "valid_channel"          : "channel IN ('Property Finder','Bayut','WhatsApp','Website','Walk-in','Phone')",
    "valid_budget"           : "budget_stated_aed > 0",
    "valid_transaction_type" : "transaction_type IN ('sale', 'rent')",
}

@dlt.expect_all_or_drop(INQUIRY_QUALITY_RULES)
@dlt.table(
    name="fact_inquiries",
    comment="Silver: validated real-time property inquiry events from Event Hub — demand signal layer",
    table_properties={
        "quality"                        : "silver",
        "pipelines.autoOptimize.managed" : "true",
        "delta.enableChangeDataFeed"     : "true",
    },
    partition_cols=["emirate"],
)
def silver_fact_inquiries():
    return (
        spark.readStream.table("ws_realestate.01_bronze.inquiries")

        # ── Temporal dimensions ───────────────────────────────────────────────
        .withColumn("inquiry_date",    F.to_date("inquiry_timestamp"))
        .withColumn("inquiry_year",    F.year("inquiry_timestamp"))
        .withColumn("inquiry_month",   F.month("inquiry_timestamp"))
        .withColumn("inquiry_quarter", F.concat(F.lit("Q"), F.ceil(F.month("inquiry_timestamp") / 3).cast("string")))
        .withColumn("hour_of_day",     F.hour("inquiry_timestamp"))
        .withColumn("day_of_week",     F.date_format("inquiry_timestamp", "EEEE"))
        .withColumn("is_uae_weekend",  F.dayofweek("inquiry_timestamp").isin([6, 7]))

        # ── Channel category (portal vs direct) ───────────────────────────────
        .withColumn(
            "channel_type",
            F.when(F.col("channel").isin("Property Finder", "Bayut"), "Portal")
             .when(F.col("channel").isin("WhatsApp", "Phone"), "Direct")
             .when(F.col("channel") == "Website", "Owned")
             .otherwise("Walk-in")
        )

        # ── Budget tier ───────────────────────────────────────────────────────
        .withColumn(
            "budget_tier",
            F.when(
                (F.col("transaction_type") == "sale") & (F.col("budget_stated_aed") >= 5_000_000), "Luxury"
            ).when(
                (F.col("transaction_type") == "sale") & (F.col("budget_stated_aed") >= 2_000_000), "Premium"
            ).when(
                (F.col("transaction_type") == "sale") & (F.col("budget_stated_aed") >= 800_000), "Mid-Market"
            ).when(
                (F.col("transaction_type") == "rent") & (F.col("budget_stated_aed") >= 150_000), "Luxury"
            ).when(
                (F.col("transaction_type") == "rent") & (F.col("budget_stated_aed") >= 80_000), "Premium"
            ).otherwise("Affordable")
        )

        .select(
            "inquiry_id", "property_id", "client_id",
            "inquiry_timestamp", "inquiry_date", "inquiry_year", "inquiry_month",
            "inquiry_quarter", "hour_of_day", "day_of_week", "is_uae_weekend",
            "channel", "channel_type",
            "emirate", "area",
            "property_type", "transaction_type",
            "bedrooms_requested", "budget_stated_aed", "budget_tier",
            "nationality", "preferred_move_date",
            "message_text", "status", "is_first_inquiry",
            "kafka_ingest_timestamp",
        )
    )
