# Databricks notebook source
# UAE Real Estate — Gold: d_client_360
# Lakeflow Spark Declarative Pipelines (DLT)
#
# Sources : 02_silver.fact_transactions
#           02_silver.fact_viewings
#           02_silver.fact_inquiries
#           02_silver.fact_reviews
#           01_bronze.clients
# Output  : 03_gold.d_client_360  (Materialized View)
#
# Equivalent to d_customer_360 in the restaurant project.
#
# KPIs:
#   • Total inquiries, viewings, transactions, total spend
#   • Funnel conversion: inquiry → viewing → transaction
#   • Preferred area + property type (from most activity)
#   • Client segment (Investor / End-User Buyer / Expat Renter / Corporate)
#   • Lifetime value tier (Bronze / Silver / Gold / Platinum)
#   • Avg agent rating given (are they a demanding reviewer?)
#   • Days from first inquiry to first transaction (time-to-close)

import dlt
from pyspark.sql import functions as F
from pyspark.sql import Window

@dlt.table(
    name="d_client_360",
    comment="Gold: client 360 — full journey from first inquiry through transaction, segmentation, LTV tier, and funnel conversion",
    table_properties={
        "quality"                        : "gold",
        "pipelines.autoOptimize.managed" : "true",
    },
)
def gold_d_client_360():

    # ── Inquiry behaviour ─────────────────────────────────────────────────────
    inq_kpis = (
        spark.read.table("ws_realestate.02_silver.fact_inquiries")
        .groupBy("client_id")
        .agg(
            F.count("inquiry_id")                                   .alias("total_inquiries"),
            F.min("inquiry_timestamp")                              .alias("first_inquiry_date"),
            F.max("inquiry_timestamp")                              .alias("last_inquiry_date"),
            F.countDistinct("area")                                 .alias("distinct_areas_inquired"),
            F.countDistinct("property_type")                        .alias("distinct_property_types_inquired"),
            # Most-inquired area
            F.first(
                F.col("area"),
                ignorenulls=True
            )                                                       .alias("most_inquired_area"),
            # Preferred channel
            F.first(
                F.col("channel"),
                ignorenulls=True
            )                                                       .alias("preferred_channel"),
            F.avg("budget_stated_aed")                              .alias("avg_stated_budget_aed"),
            F.max("budget_stated_aed")                              .alias("max_stated_budget_aed"),
        )
    )

    # ── Viewing behaviour ─────────────────────────────────────────────────────
    view_kpis = (
        spark.read.table("ws_realestate.02_silver.fact_viewings")
        .groupBy("client_id")
        .agg(
            F.count("viewing_id")                                   .alias("total_viewings"),
            F.sum(F.col("converted_to_offer").cast("int"))          .alias("viewings_converted"),
            F.avg("feedback_score")                                 .alias("avg_feedback_given"),
            F.avg("interest_score")                                 .alias("avg_interest_shown"),
            F.sum(F.col("is_virtual").cast("int"))                  .alias("virtual_tours_taken"),
            F.avg("duration_mins")                                  .alias("avg_viewing_duration_mins"),
        )
    )

    # ── Transaction history ───────────────────────────────────────────────────
    txn_kpis = (
        spark.read.table("ws_realestate.02_silver.fact_transactions")
        .filter(F.col("status") == "Completed")
        .groupBy("client_id")
        .agg(
            F.count("transaction_id")                               .alias("total_transactions"),
            F.sum("agreed_price_aed")                               .alias("lifetime_spend_aed"),
            F.avg("agreed_price_aed")                               .alias("avg_deal_value_aed"),
            F.max("agreed_price_aed")                               .alias("largest_deal_aed"),
            F.min("transaction_date")                               .alias("first_transaction_date"),
            F.max("transaction_date")                               .alias("last_transaction_date"),
            F.sum(F.when(F.col("transaction_type") == "sale", 1).otherwise(0))
                                                                    .alias("total_purchases"),
            F.sum(F.when(F.col("transaction_type") == "rent", 1).otherwise(0))
                                                                    .alias("total_rentals"),
            F.countDistinct("area")                                 .alias("distinct_areas_transacted"),
            # Most-used payment method
            F.first("payment_method", ignorenulls=True)             .alias("preferred_payment_method"),
            # Most purchased property type
            F.first("property_type",  ignorenulls=True)             .alias("preferred_property_type"),
            F.avg("discount_pct")                                   .alias("avg_discount_obtained_pct"),
        )
    )

    # ── Review behaviour ──────────────────────────────────────────────────────
    review_kpis = (
        spark.read.table("ws_realestate.02_silver.fact_reviews")
        .groupBy("client_id")
        .agg(
            F.count("review_id")                                    .alias("total_reviews_written"),
            F.avg("rating")                                         .alias("avg_rating_given"),
            F.sum(F.when(F.col("ai_sentiment") == "negative", 1).otherwise(0))
                                                                    .alias("negative_reviews_written"),
        )
    )

    # ── Client dimension ──────────────────────────────────────────────────────
    clients_dim = (
        spark.read.table("ws_realestate.01_bronze.clients")
        .select(
            "client_id", "full_name", "email", "nationality",
            "current_emirate", "client_type",
            "budget_min_aed", "budget_max_aed",
            "registration_date", "source",
        )
    )

    # ── Assemble 360 view ─────────────────────────────────────────────────────
    c360 = (
        clients_dim
        .join(inq_kpis,    on="client_id", how="left")
        .join(view_kpis,   on="client_id", how="left")
        .join(txn_kpis,    on="client_id", how="left")
        .join(review_kpis, on="client_id", how="left")
    )

    # ── Derived metrics ───────────────────────────────────────────────────────
    c360 = (
        c360
        # Funnel conversion rates
        .withColumn(
            "inquiry_to_viewing_rate_pct",
            F.when(
                F.col("total_inquiries") > 0,
                F.round(F.col("total_viewings") / F.col("total_inquiries") * 100, 1)
            ).otherwise(F.lit(0.0))
        )
        .withColumn(
            "viewing_to_transaction_rate_pct",
            F.when(
                F.col("total_viewings") > 0,
                F.round(F.col("total_transactions") / F.col("total_viewings") * 100, 1)
            ).otherwise(F.lit(0.0))
        )
        .withColumn(
            "overall_conversion_rate_pct",
            F.when(
                F.col("total_inquiries") > 0,
                F.round(F.col("total_transactions") / F.col("total_inquiries") * 100, 1)
            ).otherwise(F.lit(0.0))
        )

        # Days from first inquiry to first transaction
        .withColumn(
            "days_from_inquiry_to_close",
            F.when(
                F.col("first_transaction_date").isNotNull() & F.col("first_inquiry_date").isNotNull(),
                F.datediff(F.col("first_transaction_date"), F.col("first_inquiry_date").cast("date"))
            ).otherwise(F.lit(None))
        )

        # Lifetime value tier
        .withColumn(
            "ltv_tier",
            F.when(F.col("lifetime_spend_aed") >= 10_000_000, "Platinum")
             .when(F.col("lifetime_spend_aed") >= 3_000_000,  "Gold")
             .when(F.col("lifetime_spend_aed") >= 800_000,    "Silver")
             .when(F.col("lifetime_spend_aed") > 0,           "Bronze")
             .otherwise("Prospect")
        )

        # Client behaviour segment (derived from transaction patterns)
        .withColumn(
            "derived_segment",
            F.when(F.col("total_purchases") >= 2, "Investor")
             .when(
                 (F.col("total_purchases") >= 1) & (F.col("total_rentals") == 0),
                 "End-User Buyer"
             )
             .when(F.col("total_rentals") >= 1, "Renter")
             .otherwise("Prospect")
        )

        # Engagement score (0–100, composite)
        .withColumn(
            "engagement_score",
            F.least(
                F.lit(100),
                F.round(
                    (F.coalesce(F.col("total_inquiries"),   F.lit(0)) * 5)  +
                    (F.coalesce(F.col("total_viewings"),    F.lit(0)) * 10) +
                    (F.coalesce(F.col("total_transactions"),F.lit(0)) * 30) +
                    (F.coalesce(F.col("total_reviews_written"), F.lit(0)) * 5),
                    0
                )
            )
        )
    )

    return c360
