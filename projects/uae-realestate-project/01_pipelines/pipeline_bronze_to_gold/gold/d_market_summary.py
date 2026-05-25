# Databricks notebook source
# UAE Real Estate — Gold: d_market_summary
# Lakeflow Spark Declarative Pipelines (DLT)
#
# Source  : 02_silver.fact_transactions + 02_silver.fact_inquiries
# Output  : 03_gold.d_market_summary  (Materialized View)
#
# This is the primary dashboard table — daily market activity by area.
# Equivalent to d_sales_summary in the restaurant project.
#
# KPIs surfaced:
#   • Total transactions, total value, avg price, avg price/sqft
#   • Sale vs rental breakdown
#   • Days on market (avg + median)
#   • Inquiry volume and inquiry-to-transaction ratio
#   • Mortgage vs cash split
#   • Discount rate (avg % below asking)

import dlt
from pyspark.sql import functions as F

@dlt.table(
    name="d_market_summary",
    comment="Gold: daily UAE real estate market summary — transactions + inquiries by area, emirate, and property type",
    table_properties={
        "quality"                        : "gold",
        "pipelines.autoOptimize.managed" : "true",
    },
    partition_cols=["emirate", "transaction_type"],
)
def gold_d_market_summary():

    # ── Transactions aggregate ────────────────────────────────────────────────
    txn = (
        spark.read.table("ws_realestate.02_silver.fact_transactions")
        .filter(F.col("status") == "Completed")
        .groupBy(
            "transaction_date", "transaction_year", "transaction_month",
            "transaction_quarter", "transaction_week",
            "emirate", "area", "area_tier",
            "property_type", "transaction_type",
        )
        .agg(
            F.count("transaction_id")                       .alias("total_transactions"),
            F.sum("agreed_price_aed")                       .alias("total_value_aed"),
            F.avg("agreed_price_aed")                       .alias("avg_price_aed"),
            F.min("agreed_price_aed")                       .alias("min_price_aed"),
            F.max("agreed_price_aed")                       .alias("max_price_aed"),
            F.avg("price_per_sqft_aed")                     .alias("avg_price_per_sqft_aed"),
            F.avg("discount_pct")                           .alias("avg_discount_pct"),
            F.sum(F.col("is_below_asking").cast("int"))     .alias("transactions_below_asking"),
            F.avg("days_on_market")                         .alias("avg_days_on_market"),
            F.min("days_on_market")                         .alias("min_days_on_market"),
            F.max("days_on_market")                         .alias("max_days_on_market"),
            F.sum("commission_aed")                         .alias("total_commission_aed"),
            F.sum("dld_fee_aed")                            .alias("total_dld_fees_aed"),
            F.sum(F.col("is_mortgage").cast("int"))         .alias("mortgage_count"),
            F.sum(F.col("is_cash").cast("int"))             .alias("cash_count"),
            F.sum(F.col("is_installment").cast("int"))      .alias("installment_count"),
            F.avg("annual_rent_aed")                        .alias("avg_annual_rent_aed"),
        )
    )

    # ── Inquiry aggregate (demand signal) ─────────────────────────────────────
    inq = (
        spark.read.table("ws_realestate.02_silver.fact_inquiries")
        .groupBy(
            "inquiry_date", "emirate", "area", "property_type", "transaction_type"
        )
        .agg(
            F.count("inquiry_id")                           .alias("total_inquiries"),
            F.countDistinct("client_id")                    .alias("unique_inquirers"),
            F.avg("budget_stated_aed")                      .alias("avg_stated_budget_aed"),
            F.sum(F.when(F.col("channel") == "Property Finder", 1).otherwise(0)).alias("inquiries_property_finder"),
            F.sum(F.when(F.col("channel") == "Bayut", 1).otherwise(0))          .alias("inquiries_bayut"),
            F.sum(F.when(F.col("channel") == "WhatsApp", 1).otherwise(0))       .alias("inquiries_whatsapp"),
        )
        .withColumnRenamed("inquiry_date", "transaction_date")
    )

    # ── Join transactions + inquiries ─────────────────────────────────────────
    joined = (
        txn.join(
            inq,
            on=["transaction_date", "emirate", "area", "property_type", "transaction_type"],
            how="left"
        )
        # Derived KPIs post-join
        .withColumn(
            "inquiry_to_txn_ratio",
            F.when(
                F.col("total_transactions") > 0,
                F.round(F.col("total_inquiries") / F.col("total_transactions"), 2)
            ).otherwise(F.lit(None))
        )
        .withColumn(
            "avg_deal_size_aed",
            F.round(F.col("total_value_aed") / F.col("total_transactions"), 0)
        )
        .withColumn(
            "mortgage_rate_pct",
            F.round(F.col("mortgage_count") / F.col("total_transactions") * 100, 1)
        )
        .withColumn(
            "below_asking_rate_pct",
            F.round(F.col("transactions_below_asking") / F.col("total_transactions") * 100, 1)
        )
    )

    return joined
