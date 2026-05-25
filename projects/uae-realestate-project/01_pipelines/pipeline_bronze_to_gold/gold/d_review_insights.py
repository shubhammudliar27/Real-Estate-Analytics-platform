# Databricks notebook source
# UAE Real Estate — Gold: d_review_insights
# Lakeflow Spark Declarative Pipelines (DLT)
#
# Source  : 02_silver.fact_reviews  (AI-enriched)
#           01_bronze.agents
#           01_bronze.agencies
# Output  : 03_gold.d_review_insights  (Materialized View)
#
# Equivalent to d_restaurant_reviews in the original project.
#
# KPIs:
#   • Review volume, avg rating, rating distribution
#   • AI sentiment breakdown: positive / neutral / negative counts + %
#   • Issue flag frequency: slow_response, misrepresentation, overpriced,
#                           poor_communication, paperwork_legal
#   • Would-recommend rate
#   • Trend: recent 30-day vs all-time avg rating (momentum signal)
#   • Agent and agency names joined for display

import dlt
from pyspark.sql import functions as F
from pyspark.sql import Window

@dlt.table(
    name="d_review_insights",
    comment="Gold: AI-powered agent review insights — sentiment trends, issue categories, and rating momentum by agent and agency",
    table_properties={
        "quality"                        : "gold",
        "pipelines.autoOptimize.managed" : "true",
    },
)
def gold_d_review_insights():

    reviews = spark.read.table("ws_realestate.02_silver.fact_reviews")

    # ── All-time KPIs per agent ───────────────────────────────────────────────
    all_time = (
        reviews
        .groupBy("agent_id", "agency_id", "emirate")
        .agg(
            F.count("review_id")                                        .alias("total_reviews"),
            F.avg("rating")                                             .alias("avg_rating"),
            F.avg("communication_score")                                .alias("avg_communication_score"),
            F.avg("knowledge_score")                                    .alias("avg_knowledge_score"),

            # Rating distribution
            F.sum(F.when(F.col("rating") == 5, 1).otherwise(0))        .alias("rating_5_count"),
            F.sum(F.when(F.col("rating") == 4, 1).otherwise(0))        .alias("rating_4_count"),
            F.sum(F.when(F.col("rating") == 3, 1).otherwise(0))        .alias("rating_3_count"),
            F.sum(F.when(F.col("rating") == 2, 1).otherwise(0))        .alias("rating_2_count"),
            F.sum(F.when(F.col("rating") == 1, 1).otherwise(0))        .alias("rating_1_count"),

            # Would recommend
            F.sum(F.col("would_recommend").cast("int"))                 .alias("would_recommend_count"),

            # AI sentiment counts
            F.sum(F.when(F.col("ai_sentiment") == "positive",  1).otherwise(0))
                                                                        .alias("positive_count"),
            F.sum(F.when(F.col("ai_sentiment") == "neutral",   1).otherwise(0))
                                                                        .alias("neutral_count"),
            F.sum(F.when(F.col("ai_sentiment") == "negative",  1).otherwise(0))
                                                                        .alias("negative_count"),

            # Issue flag totals
            F.sum(F.col("issue_slow_response").cast("int"))             .alias("issue_slow_response_count"),
            F.sum(F.col("issue_misrepresentation").cast("int"))         .alias("issue_misrepresentation_count"),
            F.sum(F.col("issue_overpriced").cast("int"))                .alias("issue_overpriced_count"),
            F.sum(F.col("issue_poor_communication").cast("int"))        .alias("issue_poor_communication_count"),
            F.sum(F.col("issue_paperwork_legal").cast("int"))           .alias("issue_paperwork_legal_count"),

            # Most recent review
            F.max("review_date")                                        .alias("last_review_date"),
            F.min("review_date")                                        .alias("first_review_date"),
        )
    )

    # ── Recent 30-day KPIs (momentum signal) ─────────────────────────────────
    recent = (
        reviews
        .filter(
            F.col("review_date") >= F.date_sub(F.current_date(), 30)
        )
        .groupBy("agent_id")
        .agg(
            F.count("review_id")            .alias("reviews_last_30d"),
            F.avg("rating")                 .alias("avg_rating_last_30d"),
            F.sum(F.when(F.col("ai_sentiment") == "positive",  1).otherwise(0))
                                            .alias("positive_last_30d"),
            F.sum(F.when(F.col("ai_sentiment") == "negative",  1).otherwise(0))
                                            .alias("negative_last_30d"),
        )
    )

    # ── Agent and agency names ────────────────────────────────────────────────
    agents_dim = (
        spark.read.table("ws_realestate.01_bronze.agents")
        .select("agent_id", "agency_id", "full_name", "specialization")
        .withColumnRenamed("full_name", "agent_name")
    )

    agencies_dim = (
        spark.read.table("ws_realestate.01_bronze.agencies")
        .select("agency_id", "agency_name", "emirate")
        .withColumnRenamed("emirate", "agency_emirate")
    )

    # ── Assemble ──────────────────────────────────────────────────────────────
    insights = (
        all_time
        .join(recent,       on="agent_id",                    how="left")
        .join(agents_dim,   on=["agent_id", "agency_id"],     how="left")
        .join(agencies_dim, on="agency_id",                   how="left")
    )

    # ── Derived KPIs ──────────────────────────────────────────────────────────
    insights = (
        insights

        # Sentiment percentages
        .withColumn(
            "positive_sentiment_pct",
            F.round(F.col("positive_count") / F.col("total_reviews") * 100, 1)
        )
        .withColumn(
            "negative_sentiment_pct",
            F.round(F.col("negative_count") / F.col("total_reviews") * 100, 1)
        )
        .withColumn(
            "would_recommend_pct",
            F.round(F.col("would_recommend_count") / F.col("total_reviews") * 100, 1)
        )

        # Issue rate percentages (per review)
        .withColumn(
            "slow_response_rate_pct",
            F.round(F.col("issue_slow_response_count") / F.col("total_reviews") * 100, 1)
        )
        .withColumn(
            "misrepresentation_rate_pct",
            F.round(F.col("issue_misrepresentation_count") / F.col("total_reviews") * 100, 1)
        )
        .withColumn(
            "overpriced_rate_pct",
            F.round(F.col("issue_overpriced_count") / F.col("total_reviews") * 100, 1)
        )

        # Rating momentum: recent 30d vs all-time
        .withColumn(
            "rating_momentum",
            F.when(
                F.col("avg_rating_last_30d").isNotNull(),
                F.round(F.col("avg_rating_last_30d") - F.col("avg_rating"), 2)
            ).otherwise(F.lit(0.0))
        )
        .withColumn(
            "rating_trend",
            F.when(F.col("rating_momentum") >  0.2, "⬆️ Improving")
             .when(F.col("rating_momentum") < -0.2, "⬇️ Declining")
             .otherwise("➡️ Stable")
        )

        # Overall reputation score (composite 0–100)
        .withColumn(
            "reputation_score",
            F.round(
                (F.col("avg_rating") / 5 * 60) +                   # 60% weight on avg rating
                (F.col("positive_sentiment_pct") / 100 * 25) +     # 25% weight on AI positive %
                (F.col("would_recommend_pct") / 100 * 15),         # 15% weight on recommend %
                1
            )
        )

        # Reputation tier
        .withColumn(
            "reputation_tier",
            F.when(F.col("reputation_score") >= 85, "⭐ Excellent")
             .when(F.col("reputation_score") >= 70, "Good")
             .when(F.col("reputation_score") >= 55, "Average")
             .otherwise("Needs Improvement")
        )

        # Flag agents with recent spike in negative reviews
        .withColumn(
            "negative_spike_alert",
            (F.col("reviews_last_30d") >= 3) &
            (F.col("negative_last_30d") / F.col("reviews_last_30d") >= 0.5)
        )
    )

    return insights
