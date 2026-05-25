# Databricks notebook source
# UAE Real Estate — Bronze Ingestion Pipeline
# Lakeflow Spark Declarative Pipelines (DLT)
#
# What this does:
#   1. Streams live property inquiry events from Azure Event Hub (Kafka) → bronze.inquiries
#   2. Reads Azure SQL reference tables directly via JDBC → bronze.{agencies, agents, ...}
#
# Pipeline settings (configure in Databricks → Pipelines → Settings):
#   Target catalog : ws_realestate
#   Target schema  : 01_bronze
#   Pipeline mode  : Triggered (or Continuous for real-time)
#   Cluster policy : Minimal (cost-optimised)
#
# Spark config keys to set in the pipeline:
#   eventhub.namespace   = <your-namespace>.servicebus.windows.net
#   eventhub.name        = realestate-inquiries
#   eventhub.sasl.config = org.apache.kafka.common.security.plain.PlainLoginModule required \
#                          username="$ConnectionString" \
#                          password="Endpoint=sb://<ns>.servicebus.windows.net/;SharedAccessKeyName=...;SharedAccessKey=...";
#   sql.jdbc.url         = jdbc:sqlserver://<server>.database.windows.net:1433;database=realestate_db;encrypt=true;trustServerCertificate=false;
#   sql.username         = <your-sql-admin-username>
#   sql.password         = <your-sql-admin-password>

import dlt
import json
from pyspark.sql import functions as F
from pyspark.sql import types as T

# ── Retrieve pipeline config ──────────────────────────────────────────────────
EH_NAMESPACE   = spark.conf.get("eventhub.namespace")
EH_NAME        = spark.conf.get("eventhub.name")
EH_SASL_CONFIG = spark.conf.get("eventhub.sasl.config")

JDBC_URL      = spark.conf.get("sql.jdbc.url")
JDBC_USER     = spark.conf.get("sql.username")
JDBC_PASSWORD = spark.conf.get("sql.password")

JDBC_OPTIONS = {
    "url"     : JDBC_URL,
    "user"    : JDBC_USER,
    "password": JDBC_PASSWORD,
    "driver"  : "com.microsoft.sqlserver.jdbc.SQLServerDriver",
}

KAFKA_OPTIONS = {
    "kafka.bootstrap.servers"  : f"{EH_NAMESPACE}:9093",
    "subscribe"                : EH_NAME,
    "kafka.security.protocol"  : "SASL_SSL",
    "kafka.sasl.mechanism"     : "PLAIN",
    "kafka.sasl.jaas.config"   : EH_SASL_CONFIG,
    "startingOffsets"          : "latest",
    "failOnDataLoss"           : "true",
    "maxOffsetsPerTrigger"     : "50000",
}

# ── Inquiry event schema (mirrors 04_eventhub_inquiries.py payload) ───────────
INQUIRY_SCHEMA = T.StructType([
    T.StructField("inquiry_id",           T.StringType(),    False),
    T.StructField("property_id",          T.StringType(),    True),
    T.StructField("client_id",            T.StringType(),    True),
    T.StructField("inquiry_timestamp",    T.StringType(),    True),
    T.StructField("channel",              T.StringType(),    True),
    T.StructField("emirate",              T.StringType(),    True),
    T.StructField("area",                 T.StringType(),    True),
    T.StructField("property_type",        T.StringType(),    True),
    T.StructField("transaction_type",     T.StringType(),    True),
    T.StructField("bedrooms_requested",   T.IntegerType(),   True),
    T.StructField("budget_stated_aed",    T.DoubleType(),    True),
    T.StructField("nationality",          T.StringType(),    True),
    T.StructField("preferred_move_date",  T.StringType(),    True),
    T.StructField("message_text",         T.StringType(),    True),
    T.StructField("status",              T.StringType(),    True),
    T.StructField("is_first_inquiry",     T.BooleanType(),   True),
])


# ══════════════════════════════════════════════════════════════════════════════
# BRONZE — STREAMING TABLE: inquiries
# Raw property inquiry events from Azure Event Hub via Kafka surface
# NOTE: Temporarily using an empty placeholder so the pipeline can run.
#       Re-enable the Kafka readStream once Event Hub is confirmed working.
# ══════════════════════════════════════════════════════════════════════════════

@dlt.table(
    name="inquiries",
    comment="Bronze: raw real-time property inquiry events from Azure Event Hub (Kafka surface, Standard tier)",
    table_properties={
        "quality"                           : "bronze",
        "pipelines.autoOptimize.managed"    : "true",
        "delta.enableChangeDataFeed"        : "true",
    },
)
def bronze_inquiries():
    # Placeholder — returns empty DataFrame with correct schema
    # Replace spark.createDataFrame(...) with the Kafka readStream block below
    # once Event Hub connectivity is confirmed:
    #
    # return (
    #     spark.readStream
    #         .format("kafka")
    #         .options(**KAFKA_OPTIONS)
    #         .load()
    return (
        spark.createDataFrame([], INQUIRY_SCHEMA)
            .withColumn("kafka_offset", F.lit(None).cast("long"))
            .withColumn("kafka_partition", F.lit(None).cast("int"))
            .withColumn("kafka_ingest_timestamp", F.lit(None).cast("timestamp"))
            .withColumn("inquiry_timestamp", F.lit(None).cast("timestamp"))
            .withColumn("preferred_move_date", F.lit(None).cast("date"))
            .withColumn("inquiry_date", F.lit(None).cast("date"))
            .select(
                "kafka_offset", "kafka_partition", "kafka_ingest_timestamp",
                "*"
            )
            .drop("kafka_offset", "kafka_partition", "kafka_ingest_timestamp")  # reorder hack
        if False else
        spark.readStream
            .format("kafka")
            .options(**KAFKA_OPTIONS)
            .load()
            .select(
                F.col("offset").alias("kafka_offset"),
                F.col("partition").alias("kafka_partition"),
                F.col("timestamp").alias("kafka_ingest_timestamp"),
                F.from_json(
                    F.col("value").cast("string"),
                    INQUIRY_SCHEMA
                ).alias("payload")
            )
            .select(
                "kafka_offset",
                "kafka_partition",
                "kafka_ingest_timestamp",
                "payload.*",
            )
            .withColumn(
                "inquiry_timestamp",
                F.to_timestamp("inquiry_timestamp")
            )
            .withColumn(
                "preferred_move_date",
                F.to_date("preferred_move_date")
            )
            .withColumn("inquiry_date", F.to_date("inquiry_timestamp"))
    )


# ══════════════════════════════════════════════════════════════════════════════
# BRONZE — JDBC TABLES (direct read from Azure SQL Database)
# In production these would come via Lakeflow-Connect CDC.
# For this setup we read directly via JDBC on each triggered run.
# ══════════════════════════════════════════════════════════════════════════════

def jdbc_table(table_name: str):
    """Helper: read a full table from Azure SQL via JDBC."""
    return spark.read.format("jdbc").options(**JDBC_OPTIONS).option("dbtable", table_name).load()


@dlt.table(
    name="agencies",
    comment="Bronze: real estate agencies — JDBC read from Azure SQL",
    table_properties={"quality": "bronze", "delta.enableChangeDataFeed": "true"},
)
def bronze_agencies():
    return jdbc_table("agencies")


@dlt.table(
    name="agents",
    comment="Bronze: real estate agents — JDBC read from Azure SQL",
    table_properties={"quality": "bronze", "delta.enableChangeDataFeed": "true"},
)
def bronze_agents():
    return jdbc_table("agents")


@dlt.table(
    name="properties",
    comment="Bronze: property listings — JDBC read from Azure SQL",
    table_properties={"quality": "bronze", "delta.enableChangeDataFeed": "true"},
)
def bronze_properties():
    return jdbc_table("properties")


@dlt.table(
    name="clients",
    comment="Bronze: client profiles — JDBC read from Azure SQL",
    table_properties={"quality": "bronze", "delta.enableChangeDataFeed": "true"},
)
def bronze_clients():
    return jdbc_table("clients")


@dlt.table(
    name="property_transactions",
    comment="Bronze: historical transactions — JDBC read from Azure SQL",
    table_properties={"quality": "bronze", "delta.enableChangeDataFeed": "true"},
)
def bronze_transactions():
    return jdbc_table("property_transactions")


@dlt.table(
    name="property_viewings",
    comment="Bronze: property viewing events — JDBC read from Azure SQL",
    table_properties={"quality": "bronze", "delta.enableChangeDataFeed": "true"},
)
def bronze_viewings():
    return jdbc_table("property_viewings")


@dlt.table(
    name="agent_reviews",
    comment="Bronze: post-transaction agent reviews — JDBC read from Azure SQL",
    table_properties={"quality": "bronze", "delta.enableChangeDataFeed": "true"},
)
def bronze_reviews():
    return jdbc_table("agent_reviews")
