"""
UAE Real Estate – Historical Transactions Generator
Generates: property_transactions.csv
           5,000 sale + rental transactions over 12 months (Jan 2024 – Dec 2024)

Run AFTER 00_sql_db.py (needs agencies, agents, properties, clients CSVs).
Requirements: pip install faker pandas
"""

import os, random
from datetime import date, timedelta, datetime

import pandas as pd
from faker import Faker

fake = Faker("en_US")
random.seed(42)
Faker.seed(42)

DATA = os.path.join(os.path.dirname(__file__), "data")
OUT  = DATA

START_DATE = date(2024, 1, 1)
END_DATE   = date(2024, 12, 31)
N_TRANSACTIONS = 5_000

# ──────────────────────────────────────────────
# REFERENCE DATA
# ──────────────────────────────────────────────

PAYMENT_METHODS = {
    "Cash":        0.28,
    "Mortgage":    0.42,
    "Installment": 0.20,   # off-plan only
    "Crypto":      0.02,
    "Bank Transfer": 0.08,
}

MORTGAGE_BANKS = [
    "Emirates NBD", "ADIB", "First Abu Dhabi Bank (FAB)", "Dubai Islamic Bank (DIB)",
    "Mashreq Bank", "HSBC UAE", "Standard Chartered UAE", "RAK Bank",
]

CHEQUE_COUNTS = [1, 2, 4, 6, 12]   # UAE rental cheque convention
CHEQUE_WEIGHTS = [0.30, 0.25, 0.20, 0.15, 0.10]

STATUSES = ["Completed", "Pending", "Cancelled"]
STATUS_WEIGHTS = [0.82, 0.12, 0.06]

# Commission rates: 2% sale, 5% rental (UAE standard)
COMMISSION_RATE = {"sale": 0.02, "rent": 0.05}

# Seasonal demand weights by month (UAE peaks Oct–Mar)
MONTH_WEIGHTS = [1.0, 0.9, 0.85, 0.7, 0.55, 0.45,
                 0.40, 0.45, 0.75, 1.1, 1.2, 1.05]


def random_transaction_date():
    """Weighted random date — more transactions in peak months (Oct–Mar)."""
    weights = []
    days = []
    d = START_DATE
    while d <= END_DATE:
        days.append(d)
        weights.append(MONTH_WEIGHTS[d.month - 1])
        d += timedelta(days=1)
    chosen = random.choices(days, weights=weights, k=1)[0]
    # Add random time component
    hour   = random.choices(range(9, 21), weights=[1,1,1.5,2,2,2,1.5,1.5,2,2,1,1])[0]
    minute = random.randint(0, 59)
    return datetime(chosen.year, chosen.month, chosen.day, hour, minute)


def compute_price_with_discount(asking_price, transaction_type):
    """Agreed price = asking ± negotiation."""
    if transaction_type == "sale":
        discount = random.uniform(-0.02, 0.08)   # buyers get 0–8% off
    else:
        discount = random.uniform(-0.01, 0.05)   # renters get 0–5% off
    agreed = round(asking_price * (1 - discount) / 1000) * 1000
    disc_pct = round((asking_price - agreed) / asking_price * 100, 2)
    return agreed, disc_pct


def main():
    # Load master data
    agencies   = pd.read_csv(f"{DATA}/agencies.csv")
    agents     = pd.read_csv(f"{DATA}/agents.csv")
    properties = pd.read_csv(f"{DATA}/properties.csv")
    clients    = pd.read_csv(f"{DATA}/clients.csv")

    print(f"\n🏙️  UAE Real Estate — Transactions Generator")
    print("=" * 50)
    print(f"Loaded: {len(properties)} properties, {len(clients)} clients, {len(agents)} agents")

    rows = []
    used_prop_client = set()

    for i in range(N_TRANSACTIONS):
        prop      = properties.sample(1).iloc[0]
        client    = clients.sample(1).iloc[0]

        # Avoid exact duplicates on same day
        key = (prop["property_id"], client["client_id"])
        if key in used_prop_client:
            client = clients.sample(1).iloc[0]
        used_prop_client.add(key)

        # Match listing_type to transaction_type
        txn_type = prop["listing_type"]   # "sale" or "rent"

        # Agent assigned to this property
        agent_pool = agents[agents["agency_id"] == prop["agency_id"]]
        agent = agent_pool.sample(1).iloc[0] if len(agent_pool) > 0 else agents.sample(1).iloc[0]

        txn_date   = random_transaction_date()
        asking     = prop["asking_price_aed"]
        agreed, disc_pct = compute_price_with_discount(asking, txn_type)

        # Payment method — installment only for off-plan
        if prop["is_offplan"] and txn_type == "sale":
            pay_method = random.choices(
                ["Installment", "Cash", "Mortgage"],
                weights=[0.55, 0.20, 0.25]
            )[0]
        else:
            pay_method = random.choices(
                list(PAYMENT_METHODS.keys()),
                weights=list(PAYMENT_METHODS.values())
            )[0]

        mortgage_bank = random.choice(MORTGAGE_BANKS) if pay_method == "Mortgage" else None

        # Rental-specific fields
        rental_period_months = random.choice([6, 12, 24]) if txn_type == "rent" else None
        cheques_count = random.choices(CHEQUE_COUNTS, weights=CHEQUE_WEIGHTS)[0] if txn_type == "rent" else None

        # Commission
        commission = round(agreed * COMMISSION_RATE[txn_type])

        # Days on market — premium areas sell faster
        dom_base = random.randint(7, 180)
        area_mult = 0.7 if prop["area"] in (
            "Palm Jumeirah", "Downtown Dubai", "DIFC", "Dubai Marina",
            "Saadiyat Island", "Yas Bay"
        ) else 1.0
        days_on_market = max(1, int(dom_base * area_mult))

        # DLD fee (4% of agreed price, sale only)
        dld_fee = round(agreed * 0.04) if txn_type == "sale" else None

        status = random.choices(STATUSES, weights=STATUS_WEIGHTS)[0]

        rows.append({
            "transaction_id":       f"TXN-{i+1:05d}",
            "property_id":          prop["property_id"],
            "client_id":            client["client_id"],
            "agent_id":             agent["agent_id"],
            "agency_id":            prop["agency_id"],
            "transaction_type":     txn_type,
            "transaction_date":     txn_date.isoformat(),
            "transaction_year":     txn_date.year,
            "transaction_month":    txn_date.month,
            "transaction_quarter":  f"Q{(txn_date.month-1)//3+1}",
            "day_of_week":          txn_date.strftime("%A"),
            "is_weekend":           txn_date.weekday() >= 4,   # Fri/Sat = UAE weekend
            "asking_price_aed":     asking,
            "agreed_price_aed":     agreed,
            "discount_pct":         disc_pct,
            "price_per_sqft_aed":   round(agreed / prop["size_sqft"], 2),
            "payment_method":       pay_method,
            "mortgage_bank":        mortgage_bank,
            "rental_period_months": rental_period_months,
            "cheques_count":        cheques_count,
            "commission_aed":       commission,
            "dld_fee_aed":          dld_fee,
            "days_on_market":       days_on_market,
            "emirate":              prop["emirate"],
            "area":                 prop["area"],
            "property_type":        prop["property_type"],
            "bedrooms":             prop["bedrooms"],
            "size_sqft":            prop["size_sqft"],
            "status":               status,
        })

    df = pd.DataFrame(rows)
    df.to_csv(f"{OUT}/property_transactions.csv", index=False)

    # Summary stats
    sales   = df[df["transaction_type"] == "sale"]
    rentals = df[df["transaction_type"] == "rent"]
    print(f"\n✅ property_transactions.csv — {len(df):,} rows")
    print(f"   Sales:   {len(sales):,}  |  Avg price: AED {sales['agreed_price_aed'].mean():,.0f}")
    print(f"   Rentals: {len(rentals):,}  |  Avg price: AED {rentals['agreed_price_aed'].mean():,.0f}/yr")
    print(f"   Total commission: AED {df['commission_aed'].sum():,.0f}")
    print(f"   Completed: {(df['status']=='Completed').sum():,}  |  Cancelled: {(df['status']=='Cancelled').sum():,}")


if __name__ == "__main__":
    main()
