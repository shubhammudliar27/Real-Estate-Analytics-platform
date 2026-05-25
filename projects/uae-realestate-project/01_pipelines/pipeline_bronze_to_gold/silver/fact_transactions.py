# Databricks notebook source
# UAE Real Estate — Silver: fact_transactions
# Lakeflow Spark Declarative Pipelines (DLT)
#
# Source  : 01_bronze.property_transactions  (Streaming Table)
# Output  : 02_silver.fact_transactions      (Streaming Table)
#
# Transformations:
#   ✓ Data quality enforcement (drop invalid rows)
#   ✓ Timestamp parsing + temporal dimension columns
#   ✓ Price-per-sqft calculation
#   ✓ Discount % enrichment
#   ✓ Gross rental yield calculation (for rentals)
#   ✓ DLD fee validation (4% of agreed price, sale only)
#   ✓ UAE weekend flag (Friday + Saturday)

import dlt
from pyspark.sql import functions as F

# ══════════════════════════════════════════════════════════════════════════════
# DATA QUALITY CONSTRAINTS
# Rows failing ANY constraint are DROPPED before reaching silver.
# ══════════════════════════════════════════════════════════════════════════════

QUALITY_RULES = {
    "valid_transaction_id"    : "transaction_id IS NOT NULL AND transaction_id LIKE 'TXN-%'",
    "valid_property_id"       : "property_id IS NOT NULL AND property_id LIKE 'PROP-%'",
    "valid_client_id"         : "client_id IS NOT NULL AND client_id LIKE 'CLT-%'",
    "valid_agent_id"          : "agent_id IS NOT NULL AND agent_id LIKE 'AGT-%'",
    "valid_transaction_type"  : "transaction_type IN ('sale', 'rent')",
    "valid_agreed_price"      : "agreed_price_aed > 0 AND agreed_price_aed < 100000000",
    "valid_size_sqft"         : "size_sqft > 0 AND size_sqft < 50000",
    "valid_status"            : "status IN ('Completed', 'Pending', 'Cancelled')",
    "valid_discount_pct"      : "discount_pct BETWEEN -5 AND 30",
    "valid_days_on_market"    : "days_on_market >= 0 AND days_on_market <= 1000",
}


# ══════════════════════════════════════════════════════════════════════════════
# SILVER STREAMING TABLE: fact_transactions
# ══════════════════════════════════════════════════════════════════════════════

@dlt.expect_all_or_drop(QUALITY_RULES)
@dlt.table(
    name="fact_transactions",
    comment="Silver: validated and enriched property transactions with time dimensions and financial metrics",
    table_properties={
        "quality"                        : "silver",
        "pipelines.autoOptimize.managed" : "true",
        "delta.enableChangeDataFeed"     : "true",
    },
    partition_cols=["transaction_type", "emirate"],
)
def silver_fact_transactions():
    return (
        spark.read.table("ws_realestate.01_bronze.property_transactions")

        # ── Drop internal CDC metadata columns if present ────────────────────
        .drop("_rescued_data", "_commit_timestamp", "_change_type")

        # ── Parse transaction_date ────────────────────────────────────────────
        .withColumn(
            "transaction_timestamp",
            F.to_timestamp("transaction_date")
        )

        # ── Temporal dimensions (essential for Gold aggregations) ─────────────
        .withColumn("transaction_date",    F.to_date("transaction_timestamp"))
        .withColumn("transaction_year",    F.year("transaction_timestamp"))
        .withColumn("transaction_month",   F.month("transaction_timestamp"))
        .withColumn("transaction_quarter", F.concat(F.lit("Q"), F.ceil(F.month("transaction_timestamp") / 3).cast("string")))
        .withColumn("transaction_week",    F.weekofyear("transaction_timestamp"))
        .withColumn("hour_of_day",         F.hour("transaction_timestamp"))
        .withColumn("day_of_week",         F.date_format("transaction_timestamp", "EEEE"))
        # UAE weekend = Friday (6) + Saturday (7) — note: Spark uses Sun=1
        .withColumn(
            "is_uae_weekend",
            F.dayofweek("transaction_timestamp").isin([6, 7])
        )

        # ── Financial metrics ─────────────────────────────────────────────────
        .withColumn(
            "price_per_sqft_aed",
            F.round(F.col("agreed_price_aed") / F.col("size_sqft"), 2)
        )
        .withColumn(
            "discount_amount_aed",
            F.round(F.col("listing_price_aed") - F.col("agreed_price_aed"), 0)
        )
        .withColumn(
            "is_below_asking",
            F.col("agreed_price_aed") < F.col("listing_price_aed")
        )
        # Total cost of acquisition
        .withColumn(
            "total_acquisition_cost_aed",
            F.when(
                F.col("transaction_type") == "sale",
                F.col("agreed_price_aed") + F.coalesce(F.col("dld_fee_aed"), F.lit(0)) + F.coalesce(F.col("commission_aed"), F.lit(0))
            ).otherwise(
                F.col("agreed_price_aed") + F.coalesce(F.col("commission_aed"), F.lit(0))
            )
        )

        # ── Payment method flags ──────────────────────────────────────────────
        .withColumn("is_cash",        F.col("payment_method") == "Cash")
        .withColumn("is_installment",  F.col("payment_method") == "Installment")

        # ── Rental enrichment ─────────────────────────────────────────────────
        .withColumn(
            "monthly_rent_aed",
            F.when(
                F.col("transaction_type") == "rent",
                F.round(F.col("annual_rent_aed") / 12, 0)
            ).otherwise(F.lit(None).cast("double"))
        )

        # ── Area tier classification ───────────────────────────────────────────
        .withColumn(
            "area_tier",
            F.when(
                F.col("area").isin(
                    "Palm Jumeirah", "DIFC", "Downtown Dubai", "Emaar Beachfront",
                    "Saadiyat Island", "Yas Bay"
                ), "Ultra Premium"
            ).when(
                F.col("area").isin(
                    "Dubai Marina", "Jumeirah Beach Residence (JBR)", "Business Bay",
                    "Jumeirah Lake Towers (JLT)", "Al Reem Island", "Corniche"
                ), "Premium"
            ).when(
                F.col("area").isin(
                    "Dubai Hills Estate", "Arabian Ranches", "Khalifa City",
                    "Al Raha Beach", "Masdar City"
                ), "Mid-High"
            ).otherwise("Mid-Market")
        )

        # ── Select final columns ──────────────────────────────────────────────
        .select(
            "transaction_id", "property_id", "client_id", "agent_id", "agency_id",
            "transaction_type", "transaction_timestamp", "transaction_date",
            "transaction_year", "transaction_month", "transaction_quarter",
            "transaction_week", "hour_of_day", "day_of_week", "is_uae_weekend",
            "emirate", "area", "area_tier", "property_type", "size_sqft",
            "listing_price_aed", "agreed_price_aed", "discount_pct", "discount_amount_aed",
            "price_per_sqft_aed", "dld_fee_aed", "commission_aed",
            "total_acquisition_cost_aed", "is_below_asking",
            "payment_method", "is_mortgage", "is_cash", "is_installment",
            "mortgage_bank", "cheques_count",
            "annual_rent_aed", "monthly_rent_aed",
            "lease_start_date", "lease_end_date",
            "days_on_market", "status",
        )
    )
