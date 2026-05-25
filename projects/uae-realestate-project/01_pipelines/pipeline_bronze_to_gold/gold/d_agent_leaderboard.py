# Databricks notebook source
# UAE Real Estate — Gold: d_agent_leaderboard
# Lakeflow Spark Declarative Pipelines (DLT)
#
# Sources : 02_silver.fact_transactions
#           02_silver.fact_viewings
#           02_silver.fact_reviews      (AI-enriched)
#           01_bronze.agents
# Output  : 03_gold.d_agent_leaderboard (Materialized View)
#
# KPIs:
#   • Total listings handled, deals closed, conversion rate
#   • Total + avg commission earned
#   • Avg deal value, avg days-to-close
#   • Viewing-to-offer conversion rate
#   • Avg client rating + sentiment breakdown
#   • Issue flag counts (from AI review analysis)
#   • Rolling rank (window function) within agency

import dlt
from pyspark.sql import functions as F
from pyspark.sql import Window

@dlt.table(
    name="d_agent_leaderboard",
    comment="Gold: agent performance leaderboard — deals, commission, ratings, AI sentiment, ranked within agency",
    table_properties={
        "quality"                        : "gold",
        "pipelines.autoOptimize.managed" : "true",
    },
)
def gold_d_agent_leaderboard():

    # ── Transaction KPIs per agent ────────────────────────────────────────────
    txn_kpis = (
        spark.read.table("ws_realestate.02_silver.fact_transactions")
        .groupBy("agent_id", "agency_id")
        .agg(
            F.count("transaction_id")                          .alias("total_deals_handled"),
            F.sum(F.when(F.col("status") == "Completed", 1).otherwise(0))
                                                               .alias("total_deals_closed"),
            F.sum(F.when(F.col("status") == "Cancelled",  1).otherwise(0))
                                                               .alias("total_deals_cancelled"),
            F.sum("commission_aed")                            .alias("total_commission_aed"),
            F.avg("commission_aed")                            .alias("avg_commission_per_deal_aed"),
            F.avg("agreed_price_aed")                          .alias("avg_deal_value_aed"),
            F.max("agreed_price_aed")                          .alias("largest_deal_aed"),
            F.avg("days_on_market")                            .alias("avg_days_to_close"),
            F.min("days_on_market")                            .alias("fastest_close_days"),
            F.sum(F.when(F.col("transaction_type") == "sale",  1).otherwise(0))
                                                               .alias("sale_deals"),
            F.sum(F.when(F.col("transaction_type") == "rent",  1).otherwise(0))
                                                               .alias("rental_deals"),
            F.avg("discount_pct")                              .alias("avg_discount_negotiated_pct"),
            # Areas specialised in (collect set)
            F.collect_set("area")                              .alias("areas_worked"),
            F.collect_set("property_type")                     .alias("property_types_handled"),
        )
        .withColumn(
            "deal_closure_rate_pct",
            F.round(F.col("total_deals_closed") / F.col("total_deals_handled") * 100, 1)
        )
    )

    # ── Viewing KPIs per agent ────────────────────────────────────────────────
    viewing_kpis = (
        spark.read.table("ws_realestate.02_silver.fact_viewings")
        .groupBy("agent_id")
        .agg(
            F.count("viewing_id")                              .alias("total_viewings_conducted"),
            F.sum(F.col("converted_to_offer").cast("int"))     .alias("viewings_converted_to_offer"),
            F.avg("feedback_score")                            .alias("avg_viewing_feedback"),
            F.avg("interest_score")                            .alias("avg_client_interest_score"),
            F.sum(F.when((F.col("converted_to_offer") == True) & (F.col("interest_level") == "Hot"), 1).otherwise(0)).alias("fast_conversions"),
            F.sum(F.col("is_virtual").cast("int"))             .alias("virtual_tours_conducted"),
        )
        .withColumn(
            "viewing_to_offer_rate_pct",
            F.round(F.col("viewings_converted_to_offer") / F.col("total_viewings_conducted") * 100, 1)
        )
    )

    # ── Review + AI sentiment KPIs per agent ──────────────────────────────────
    review_kpis = (
        spark.read.table("ws_realestate.02_silver.fact_reviews")
        .groupBy("agent_id")
        .agg(
            F.count("review_id")                               .alias("total_reviews"),
            F.avg("rating")                                    .alias("avg_rating"),
            F.avg("communication_score")                       .alias("avg_communication_score"),
            F.avg("knowledge_score")                           .alias("avg_knowledge_score"),
            F.sum(F.col("would_recommend").cast("int"))        .alias("recommendations_count"),
            # AI sentiment breakdown
            F.sum(F.when(F.col("ai_sentiment") == "positive",  1).otherwise(0))
                                                               .alias("positive_reviews"),
            F.sum(F.when(F.col("ai_sentiment") == "neutral",   1).otherwise(0))
                                                               .alias("neutral_reviews"),
            F.sum(F.when(F.col("ai_sentiment") == "negative",  1).otherwise(0))
                                                               .alias("negative_reviews"),
            # AI issue flags
            F.sum(F.col("issue_slow_response").cast("int"))    .alias("flag_slow_response"),
            F.sum(F.col("issue_misrepresentation").cast("int")).alias("flag_misrepresentation"),
            F.sum(F.col("issue_overpriced").cast("int"))       .alias("flag_overpriced"),
            F.sum(F.col("issue_poor_communication").cast("int")).alias("flag_poor_communication"),
            F.sum(F.col("issue_paperwork_legal").cast("int"))  .alias("flag_paperwork_legal"),
        )
        .withColumn(
            "recommendation_rate_pct",
            F.round(F.col("recommendations_count") / F.col("total_reviews") * 100, 1)
        )
        .withColumn(
            "positive_sentiment_pct",
            F.round(F.col("positive_reviews") / F.col("total_reviews") * 100, 1)
        )
        .withColumn(
            # Risk score: higher = more complaints (weighted by severity)
            "ai_risk_score",
            F.round(
                (F.col("flag_misrepresentation") * 3) +
                (F.col("flag_overpriced") * 2) +
                (F.col("flag_slow_response") * 1) +
                (F.col("flag_poor_communication") * 1) +
                (F.col("flag_paperwork_legal") * 2), 0
            )
        )
    )

    # ── Agent dimension (name, agency, experience) ────────────────────────────
    agents_dim = (
        spark.read.table("ws_realestate.01_bronze.agents")
        .select(
            "agent_id", "agency_id", "full_name", "rera_permit",
            "languages", "specialization", "years_experience",
        )
    )

    # ── Join all KPI sources ──────────────────────────────────────────────────
    leaderboard = (
        txn_kpis
        .join(viewing_kpis, on="agent_id", how="left")
        .join(review_kpis,  on="agent_id", how="left")
        .join(agents_dim,   on=["agent_id", "agency_id"], how="left")
    )

    # ── Window ranking within agency (by total commission) ───────────────────
    agency_window = Window.partitionBy("agency_id").orderBy(F.desc("total_commission_aed"))
    global_window = Window.orderBy(F.desc("total_commission_aed"))

    leaderboard = (
        leaderboard
        .withColumn("rank_within_agency", F.rank().over(agency_window))
        .withColumn("rank_global",         F.rank().over(global_window))
        .withColumn(
            "performance_tier",
            F.when(F.col("rank_within_agency") == 1, "⭐ Top Performer")
             .when(F.col("rank_within_agency") <= 3, "High Performer")
             .when(F.col("deal_closure_rate_pct") >= 70, "Strong Performer")
             .otherwise("Standard")
        )
    )

    return leaderboard
