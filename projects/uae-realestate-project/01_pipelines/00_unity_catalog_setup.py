# Databricks notebook source
# UAE Real Estate — Unity Catalog Bootstrap
#
# Run this notebook ONCE in Databricks before creating the Lakeflow Pipeline.
# It creates the catalog, all four schemas, and the storage credentials
# needed by Lakeflow-Connect (CDC from Azure SQL).
#
# Cluster: any interactive cluster with Unity Catalog enabled
# Permissions: you must be a Metastore Admin or Catalog Owner

# COMMAND ----------

# ── 1. Create catalog ─────────────────────────────────────────────────────────
spark.sql("CREATE CATALOG IF NOT EXISTS ws_realestate")
spark.sql("USE CATALOG ws_realestate")
print("✅  Catalog ws_realestate ready")

# COMMAND ----------

# ── 2. Create schemas (medallion layers) ──────────────────────────────────────
schemas = {
    "00_landing" : "Raw CDC tables replicated from Azure SQL by Lakeflow-Connect",
    "01_bronze"  : "Streaming tables — raw ingest from Event Hub + CDC references",
    "02_silver"  : "Cleansed, typed, AI-enriched fact tables",
    "03_gold"    : "Business-ready aggregated views and KPI tables",
}

for schema, comment in schemas.items():
    spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS ws_realestate.{schema}
        COMMENT '{comment}'
    """)
    print(f"✅  Schema {schema} ready")

# COMMAND ----------

# ── 3. Verify ─────────────────────────────────────────────────────────────────
display(spark.sql("SHOW SCHEMAS IN ws_realestate"))

# COMMAND ----------

# ── 4. Grant pipeline service principal access ────────────────────────────────
# Replace <pipeline-service-principal> with the actual SP name shown in
# Databricks → Settings → Identity & Access → Service Principals
# (usually your workspace's default principal)

# Uncomment and run after you know the SP name:
# spark.sql("""
#     GRANT USE CATALOG  ON CATALOG  ws_realestate TO `<pipeline-service-principal>`;
#     GRANT USE SCHEMA   ON SCHEMA   ws_realestate.00_landing TO `<pipeline-service-principal>`;
#     GRANT USE SCHEMA   ON SCHEMA   ws_realestate.01_bronze  TO `<pipeline-service-principal>`;
#     GRANT USE SCHEMA   ON SCHEMA   ws_realestate.02_silver  TO `<pipeline-service-principal>`;
#     GRANT USE SCHEMA   ON SCHEMA   ws_realestate.03_gold    TO `<pipeline-service-principal>`;
#     GRANT CREATE TABLE ON SCHEMA   ws_realestate.01_bronze  TO `<pipeline-service-principal>`;
#     GRANT CREATE TABLE ON SCHEMA   ws_realestate.02_silver  TO `<pipeline-service-principal>`;
#     GRANT CREATE TABLE ON SCHEMA   ws_realestate.03_gold    TO `<pipeline-service-principal>`;
# """)

# COMMAND ----------

print("""
╔══════════════════════════════════════════════════════════════╗
║  Unity Catalog Setup Complete!                               ║
║                                                              ║
║  Next steps:                                                 ║
║  1. Set up Lakeflow-Connect:                                 ║
║     Databricks → Data Ingestion → Add connection             ║
║     Source: Azure SQL Database                               ║
║     Target schema: ws_realestate.00_landing                  ║
║                                                              ║
║  2. Create the Lakeflow Pipeline:                            ║
║     Pipelines → Create pipeline                             ║
║     Add all notebooks from 01_pipelines/                     ║
║     Target catalog: ws_realestate                            ║
║     Target schema:  01_bronze (pipeline sets this)           ║
╚══════════════════════════════════════════════════════════════╝
""")
