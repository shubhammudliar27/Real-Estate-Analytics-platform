"""
UAE Real Estate – Property Viewings Generator
Generates: property_viewings.csv
           ~12,000 viewing events (2–4 viewings per completed/pending transaction)

Run AFTER 01_historical_transactions.py.
Requirements: pip install faker pandas
"""

import os, random
from datetime import datetime, timedelta

import pandas as pd
from faker import Faker

fake = Faker("en_US")
random.seed(42)
Faker.seed(42)

DATA = os.path.join(os.path.dirname(__file__), "data")
OUT  = DATA

VIEWING_TYPES    = ["In-Person", "Virtual Tour"]
VIEWING_WEIGHTS  = [0.78, 0.22]

INTEREST_LEVELS  = ["Hot", "Warm", "Cold"]
INTEREST_WEIGHTS = [0.25, 0.45, 0.30]

FEEDBACK_WEIGHTS = {
    "Hot":  [0, 0, 0.05, 0.25, 0.70],   # mostly 4-5 stars
    "Warm": [0, 0.05, 0.20, 0.50, 0.25],
    "Cold": [0.15, 0.35, 0.35, 0.10, 0.05],
}

COLD_NOTES = [
    "Client felt the property was overpriced for the area.",
    "Parking availability was a concern.",
    "Property smaller than expected from photos.",
    "Client prefers a different floor/view.",
    "Maintenance condition below expectations.",
    "Client still exploring options.",
    "Budget mismatch after viewing.",
    "Noise level from nearby construction.",
]

WARM_NOTES = [
    "Client interested but comparing with similar properties.",
    "Layout suits requirements, awaiting spouse approval.",
    "Good potential — client requested financials.",
    "Requested a second viewing at a different time.",
    "Liked the unit but concerned about service charges.",
    "Interested, will revert after bank pre-approval.",
]

HOT_NOTES = [
    "Client ready to proceed — MOU to be prepared.",
    "Very positive feedback. Offer expected imminently.",
    "Loved the view. Requested immediate price negotiation.",
    "Client wants to move in next month. Contract in progress.",
    "Best viewing of the week. Offer submitted.",
    "Client loved the fit-out. Ready to sign.",
]


def pick_feedback_score(interest):
    scores = [1, 2, 3, 4, 5]
    return random.choices(scores, weights=FEEDBACK_WEIGHTS[interest])[0]


def pick_viewing_date(txn_date_str, viewing_number):
    """Viewings happen before transaction date, most recent viewing closest to deal."""
    txn_date = datetime.fromisoformat(txn_date_str)
    # Walk back: first viewing further back, last viewing close to deal
    days_back = random.randint(3, 60) + (viewing_number * random.randint(3, 14))
    v_date    = txn_date - timedelta(days=days_back)
    hour      = random.choices(range(9, 20), weights=[1,1,1.5,2,2,2,1.5,1.5,1,1,1])[0]
    minute    = random.choice([0, 15, 30, 45])
    return v_date.replace(hour=hour, minute=minute)


def main():
    txns   = pd.read_csv(f"{DATA}/property_transactions.csv")
    agents = pd.read_csv(f"{DATA}/agents.csv")

    print(f"\n🏙️  UAE Real Estate — Viewings Generator")
    print("=" * 50)
    print(f"Loaded: {len(txns):,} transactions")

    rows = []
    viewing_counter = 1

    # Only generate viewings for Completed + Pending (not Cancelled)
    active_txns = txns[txns["status"] != "Cancelled"]

    for _, txn in active_txns.iterrows():
        # 2–4 viewings per transaction
        n_viewings = random.choices([1, 2, 3, 4], weights=[0.10, 0.35, 0.40, 0.15])[0]

        for v_num in range(n_viewings):
            is_last      = v_num == n_viewings - 1
            # Last viewing before deal is more likely "Hot"
            if is_last and txn["status"] == "Completed":
                interest = random.choices(INTEREST_LEVELS, weights=[0.65, 0.30, 0.05])[0]
            else:
                interest = random.choices(INTEREST_LEVELS, weights=INTEREST_WEIGHTS)[0]

            v_type    = random.choices(VIEWING_TYPES, weights=VIEWING_WEIGHTS)[0]
            feedback  = pick_feedback_score(interest)
            v_date    = pick_viewing_date(txn["transaction_date"], v_num)
            duration  = random.choices(
                [15, 20, 30, 45, 60, 90],
                weights=[0.05, 0.10, 0.30, 0.30, 0.20, 0.05]
            )[0]
            led_to_offer = is_last and txn["status"] == "Completed"

            if interest == "Hot":
                notes = random.choice(HOT_NOTES)
            elif interest == "Warm":
                notes = random.choice(WARM_NOTES)
            else:
                notes = random.choice(COLD_NOTES)

            # Assign agent (same as transaction or different from same agency)
            agent_pool = agents[agents["agency_id"] == txn["agency_id"]]
            if len(agent_pool) > 0:
                agent_id = agent_pool.sample(1).iloc[0]["agent_id"]
            else:
                agent_id = txn["agent_id"]

            rows.append({
                "viewing_id":        f"VIEW-{viewing_counter:06d}",
                "transaction_id":    txn["transaction_id"],
                "property_id":       txn["property_id"],
                "client_id":         txn["client_id"],
                "agent_id":          agent_id,
                "agency_id":         txn["agency_id"],
                "viewing_date":      v_date.isoformat(),
                "viewing_year":      v_date.year,
                "viewing_month":     v_date.month,
                "day_of_week":       v_date.strftime("%A"),
                "hour_of_day":       v_date.hour,
                "is_weekend":        v_date.weekday() >= 4,
                "viewing_type":      v_type,
                "duration_mins":     duration,
                "client_interest":   interest,
                "feedback_score":    feedback,
                "led_to_offer":      led_to_offer,
                "viewing_number":    v_num + 1,
                "total_viewings":    n_viewings,
                "emirate":           txn["emirate"],
                "area":              txn["area"],
                "property_type":     txn["property_type"],
                "transaction_type":  txn["transaction_type"],
                "notes":             notes,
            })
            viewing_counter += 1

    df = pd.DataFrame(rows)
    df.to_csv(f"{OUT}/property_viewings.csv", index=False)

    hot  = (df["client_interest"] == "Hot").sum()
    warm = (df["client_interest"] == "Warm").sum()
    cold = (df["client_interest"] == "Cold").sum()
    print(f"\n✅ property_viewings.csv — {len(df):,} rows")
    print(f"   In-Person: {(df['viewing_type']=='In-Person').sum():,}  |  Virtual: {(df['viewing_type']=='Virtual Tour').sum():,}")
    print(f"   Hot: {hot:,}  |  Warm: {warm:,}  |  Cold: {cold:,}")
    print(f"   Avg feedback score: {df['feedback_score'].mean():.2f} / 5")
    print(f"   Led to offer: {df['led_to_offer'].sum():,}")


if __name__ == "__main__":
    main()
