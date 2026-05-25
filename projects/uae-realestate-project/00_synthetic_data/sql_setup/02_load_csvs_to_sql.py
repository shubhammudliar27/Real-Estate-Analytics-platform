"""
UAE Real Estate — Bulk-load CSVs → Azure SQL Database
------------------------------------------------------
Run locally (from the 00_synthetic_data folder) after:
  1. Creating the Azure SQL database (01_create_tables.sql)
  2. Copying .env.example → .env and filling in AZURE_SQL_CONNECTION_STRING

Usage:
    pip install pandas pyodbc python-dotenv --break-system-packages
    python sql_setup/02_load_csvs_to_sql.py

The script truncates each table before inserting, so it's safe to re-run.
Insert order respects FK dependencies: agencies → agents → clients →
properties → property_transactions → property_viewings → agent_reviews
"""

import os
import sys
import pandas as pd
import pyodbc
from pathlib import Path
from dotenv import load_dotenv

# ── Load .env ──────────────────────────────────────────────────────────────────
env_path = Path(__file__).parent.parent / ".env"
if not env_path.exists():
    print("❌  .env not found. Copy .env.example → .env and fill in AZURE_SQL_CONNECTION_STRING")
    sys.exit(1)
load_dotenv(env_path)

CONN_STR = os.getenv("AZURE_SQL_CONNECTION_STRING")
if not CONN_STR:
    print("❌  AZURE_SQL_CONNECTION_STRING not set in .env")
    sys.exit(1)

DATA_DIR = Path(__file__).parent.parent / "data"

# ── Table load order (FK-safe) ─────────────────────────────────────────────────
LOAD_PLAN = [
    ("agencies",             "agencies.csv"),
    ("agents",               "agents.csv"),
    ("clients",              "clients.csv"),
    ("properties",           "properties.csv"),
    ("property_transactions","property_transactions.csv"),
    ("property_viewings",    "property_viewings.csv"),
    ("agent_reviews",        "agent_reviews.csv"),
]

# Columns to drop before insert (the CSV may contain extra computed columns
# that aren't in the SQL table, e.g. review_year used for partitioning locally)
DROP_COLS = {
    "agencies":              ["city", "avg_rating"],
    "agents":                ["nationality"],
    "property_transactions": ["is_cash", "is_installment", "monthly_rent_aed",
                               "annual_rent_normalised_aed", "is_uae_weekend"],
    "property_viewings":     ["interest_score", "is_first_viewing", "is_mid_funnel",
                               "is_final_viewing", "duration_bucket", "fast_conversion",
                               "channel_type", "budget_tier"],
    "agent_reviews":         ["review_year"],
}

# Column renames: CSV name → SQL column name
RENAME_COLS = {
    "agencies": {"rera_license_no": "rera_license"},
    "agents":   {"rera_permit_no": "rera_permit", "join_date": "hire_date"},
}

# ── Helpers ────────────────────────────────────────────────────────────────────
def chunk_insert(cursor, table: str, df: pd.DataFrame, chunk_size: int = 500):
    """Insert DataFrame rows in batches using parameterised SQL."""
    cols     = list(df.columns)
    placeholders = ", ".join(["?"] * len(cols))
    col_list     = ", ".join(f"[{c}]" for c in cols)
    sql = f"INSERT INTO [{table}] ({col_list}) VALUES ({placeholders})"

    total = len(df)
    for start in range(0, total, chunk_size):
        batch = df.iloc[start : start + chunk_size]
        # Convert NaN → None for pyodbc
        rows  = [
            tuple(None if pd.isna(v) else v for v in row)
            for row in batch.itertuples(index=False, name=None)
        ]
        cursor.executemany(sql, rows)
    return total


# ── Main ───────────────────────────────────────────────────────────────────────
def main():
    print(f"\n🔗  Connecting to Azure SQL…")
    try:
        conn   = pyodbc.connect(CONN_STR, timeout=30)
        cursor = conn.cursor()
        print("✅  Connected\n")
    except Exception as e:
        print(f"❌  Connection failed: {e}")
        sys.exit(1)

    # Delete all tables in reverse FK order before inserting
    print("🗑️   Clearing existing data (reverse FK order)…")
    for table, _ in reversed(LOAD_PLAN):
        cursor.execute(f"DELETE FROM [{table}]")
    conn.commit()
    print("✅  All tables cleared\n")

    for table, csv_file in LOAD_PLAN:
        csv_path = DATA_DIR / csv_file
        if not csv_path.exists():
            print(f"⚠️   {csv_file} not found — skipping {table}")
            continue

        print(f"📂  Loading {csv_file} → [{table}]")
        df = pd.read_csv(csv_path, low_memory=False)

        # Rename CSV columns to match SQL schema
        renames = RENAME_COLS.get(table, {})
        if renames:
            df.rename(columns=renames, inplace=True)

        # Add CDC-required timestamps if not present
        for ts_col in ["created_at", "updated_at"]:
            if ts_col not in df.columns:
                df[ts_col] = pd.Timestamp.now("UTC").replace(tzinfo=None)

        # Auto-detect SQL table columns and keep only those that exist
        cursor.execute(f"SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = '{table}'")
        sql_cols = {row[0] for row in cursor.fetchall()}
        csv_cols = set(df.columns)
        extra_cols = csv_cols - sql_cols
        if extra_cols:
            print(f"   ℹ️   Dropping CSV-only columns: {sorted(extra_cols)}")
        df = df[[c for c in df.columns if c in sql_cols]]

        # Insert
        try:
            n = chunk_insert(cursor, table, df)
            conn.commit()
            print(f"   ✅  {n:,} rows inserted\n")

        except Exception as e:
            conn.rollback()
            print(f"   ❌  Failed on [{table}]: {e}\n")
            raise

    conn.close()
    print("🎉  All tables loaded successfully!")
    print("\nNext step: configure Lakeflow-Connect in Databricks to CDC from this database.")


if __name__ == "__main__":
    main()
