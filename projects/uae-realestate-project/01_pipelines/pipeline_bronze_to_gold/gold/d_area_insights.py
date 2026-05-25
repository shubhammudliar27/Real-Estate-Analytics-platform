# Databricks notebook source
# UAE Real Estate — Gold: d_area_insights
# Lakeflow Spark Declarative Pipelines (DLT)
#
# Sources : 02_silver.fact_transactions
#           02_silver.fact_inquiries
#           02_silver.fact_viewings
# Output  : 03_gold.d_area_insights  (Materialized View)
#
# This is a UAE-specific gold table with no direct equivalent in the restaurant
# project — it provides area-level market intelligence including:
#   • Avg sale price, avg rent, price per sqft by area
#   • Implied gross rental yield (annual_rent / sale_price × 100)
#   • Demand score (inquiry volume index)
#   • Supply score (total available listings)
#   • Inquiry-to-viewing conversion rate
#   • Days-on-market by area and property type
#   • MoM price trend direction

import dlt
from pyspark.sql import functions as F
from pyspark.sql import Window

@dlt.table(
    name="d_area_insights",
    comment="Gold: UAE area-level market intelligence — pricing, yield, demand score, supply, MoM trends",
    table_properties={
        "quality"                        : "gold",
        "pipelines.autoOptimize.managed" : "true",
    },
    partition_cols=["emirate"],
)
def gold_d_area_insights():

    # ── Sale price statistics per area + property type ────────────────────────
    sale_stats = (
        spark.read.table("ws_realestate.02_silver.fact_transactions")
        .filter(
            (F.col("transaction_type") == "sale") &
            (F.col("status") == "Completed")
        )
        .groupBy("emirate", "area", "area_tier", "property_type")
        .agg(
            F.count("transaction_id")               .alias("total_sales"),
            F.avg("agreed_price_aed")               .alias("avg_sale_price_aed"),
            F.percentile_approx("agreed_price_aed", 0.5)
                                                    .alias("median_sale_price_aed"),
            F.avg("price_per_sqft_aed")             .alias("avg_sale_price_per_sqft"),
            F.avg("days_on_market")                 .alias("avg_days_on_market_sale"),
            F.avg("discount_pct")                   .alias("avg_sale_discount_pct"),
            F.sum(F.col("is_mortgage").cast("int")) .alias("mortgage_financed_count"),
        )
    )

    # ── Rental price statistics per area + property type ─────────────────────
    rent_stats = (
        spark.read.table("ws_realestate.02_silver.fact_transactions")
        .filter(
            (F.col("transaction_type") == "rent") &
            (F.col("status") == "Completed")
        )
        .groupBy("emirate", "area", "property_type")
        .agg(
            F.count("transaction_id")               .alias("total_rentals"),
            F.avg("annual_rent_aed")                .alias("avg_annual_rent_aed"),
            F.percentile_approx("annual_rent_aed", 0.5)
                                                    .alias("median_annual_rent_aed"),
            F.avg("days_on_market")                 .alias("avg_days_on_market_rental"),
        )
    )

    # ── Inquiry demand signal ─────────────────────────────────────────────────
    demand = (
        spark.read.table("ws_realestate.02_silver.fact_inquiries")
        .groupBy("emirate", "area", "property_type", "transaction_type")
        .agg(
            F.count("inquiry_id")                   .alias("total_inquiries"),
            F.countDistinct("client_id")            .alias("unique_interested_clients"),
            F.avg("budget_stated_aed")              .alias("avg_buyer_budget_aed"),
        )
        .filter(F.col("transaction_type") == "sale")
        .drop("transaction_type")
    )

    # ── Viewing engagement per area ───────────────────────────────────────────
    viewing_eng = (
        spark.read.table("ws_realestate.02_silver.fact_viewings")
        .groupBy("emirate", "area", "property_type")
        .agg(
            F.count("viewing_id")                                   .alias("total_viewings"),
            F.avg("feedback_score")                                 .alias("avg_viewing_feedback"),
            F.sum(F.col("converted_to_offer").cast("int"))          .alias("converted_viewings"),
            F.sum(F.col("is_virtual").cast("int"))                  .alias("virtual_viewings"),
        )
        .withColumn(
            "viewing_conversion_rate_pct",
            F.round(F.col("converted_viewings") / F.col("total_viewings") * 100, 1)
        )
    )

    # ── Assemble area insights ────────────────────────────────────────────────
    area_insights = (
        sale_stats
        .join(rent_stats,   on=["emirate", "area", "property_type"], how="left")
        .join(demand,       on=["emirate", "area", "property_type"], how="left")
        .join(viewing_eng,  on=["emirate", "area", "property_type"], how="left")
    )

    # ── Derived KPIs ──────────────────────────────────────────────────────────
    area_insights = (
        area_insights

        # Gross rental yield: (annual_rent / sale_price) × 100
        .withColumn(
            "gross_rental_yield_pct",
            F.when(
                (F.col("avg_sale_price_aed") > 0) & (F.col("avg_annual_rent_aed") > 0),
                F.round(F.col("avg_annual_rent_aed") / F.col("avg_sale_price_aed") * 100, 2)
            ).otherwise(F.lit(None))
        )

        # Years to payback (simple: 100 / yield)
        .withColumn(
            "payback_years",
            F.when(
                F.col("gross_rental_yield_pct") > 0,
                F.round(100 / F.col("gross_rental_yield_pct"), 1)
            ).otherwise(F.lit(None))
        )

        # Demand score: normalised inquiry volume (0–100)
        # Using a simple rank-based approach — more robust than raw counts
        .withColumn(
            "demand_score",
            F.least(
                F.lit(100.0),
                F.round(F.log(F.col("total_inquiries") + 1) * 15, 1)
            )
        )

        # Inquiry-to-sale ratio: how many inquiries per completed sale
        .withColumn(
            "inquiries_per_sale",
            F.when(
                F.col("total_sales") > 0,
                F.round(F.col("total_inquiries") / F.col("total_sales"), 1)
            ).otherwise(F.lit(None))
        )

        # Budget alignment: avg buyer budget vs avg sale price
        .withColumn(
            "budget_to_price_ratio",
            F.when(
                (F.col("avg_sale_price_aed") > 0) & (F.col("avg_buyer_budget_aed") > 0),
                F.round(F.col("avg_buyer_budget_aed") / F.col("avg_sale_price_aed"), 2)
            ).otherwise(F.lit(None))
        )
        # > 1.0 = buyers have headroom, < 1.0 = market above buyer budgets

        # Market heat classification
        .withColumn(
            "market_heat",
            F.when(
                (F.col("avg_days_on_market_sale") <= 30) & (F.col("demand_score") >= 60), "🔥 Hot"
            ).when(
                (F.col("avg_days_on_market_sale") <= 60) & (F.col("demand_score") >= 40), "⬆️ Active"
            ).when(
                F.col("avg_days_on_market_sale") <= 90, "➡️ Stable"
            ).otherwise("❄️ Slow")
        )

        # Yield tier classification
        .withColumn(
            "yield_tier",
            F.when(F.col("gross_rental_yield_pct") >= 7,  "High Yield (7%+)")
             .when(F.col("gross_rental_yield_pct") >= 5,  "Good Yield (5–7%)")
             .when(F.col("gross_rental_yield_pct") >= 3,  "Moderate Yield (3–5%)")
             .when(F.col("gross_rental_yield_pct") > 0,   "Low Yield (<3%)")
             .otherwise("N/A")
        )

        # Rank areas within emirate by demand score
        .withColumn(
            "demand_rank_in_emirate",
            F.rank().over(
                Window.partitionBy("emirate", "property_type")
                      .orderBy(F.desc("demand_score"))
            )
        )
    )

    return area_insights
