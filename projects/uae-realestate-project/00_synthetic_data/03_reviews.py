"""
UAE Real Estate – Agent Reviews Generator
Generates: agent_reviews.csv
           ~2,000 post-transaction reviews (40% of completed transactions)

Reviews include UAE-specific text, weighted ratings, and issue categories
that will later be extracted by ai_query() in the Silver pipeline.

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

# Rating distribution (weighted toward positive — mirrors real portal data)
RATING_WEIGHTS = {
    5: 0.45,
    4: 0.25,
    3: 0.13,
    2: 0.10,
    1: 0.07,
}

# ──────────────────────────────────────────────
# REVIEW TEXT TEMPLATES — UAE real estate flavour
# ──────────────────────────────────────────────

POSITIVE_TEMPLATES = [
    "{agent} was absolutely fantastic throughout the entire process. Found us our dream {ptype} in {area} within two weeks. Highly recommended!",
    "Exceptional service from {agent}. Very knowledgeable about {area} market prices. The {txn_type} process was smooth and transparent.",
    "We were relocating from London and {agent} made the whole experience stress-free. Got us a great deal on a {bed}BR in {area}.",
    "{agent} showed incredible patience as we viewed over 10 properties before finding the right one. Professional and always responsive on WhatsApp.",
    "Best agent I have worked with in Dubai. {agent} knew exactly what we needed and found the perfect {ptype}. Five stars without hesitation.",
    "Seamless {txn_type} experience. {agent} handled all the RERA paperwork and DLD registration without any issues. Very impressed.",
    "{agent} went above and beyond — even helped us with utility connections after the handover. True professional.",
    "Great experience renting through {agency}. {agent} was transparent about service charges and community rules upfront. No hidden surprises.",
    "The virtual tour {agent} arranged was detailed and accurate. Property was exactly as shown. Completed the rental in 3 days.",
    "{agent} negotiated an excellent price — got us {disc}% below asking. Very sharp knowledge of {area} trends.",
]

NEUTRAL_TEMPLATES = [
    "{agent} was helpful and professional. The {txn_type} took a bit longer than expected but everything worked out fine eventually.",
    "Decent experience overall. {agent} could have been more proactive with updates but always responded when we reached out.",
    "Standard service for a {txn_type} in {area}. Nothing exceptional but nothing went wrong either.",
    "{agent} showed us several options in {area}. The process was slightly slow on paperwork but the outcome was good.",
    "Average experience. {agent} was knowledgeable but seemed stretched across too many clients simultaneously.",
    "Property was good, process was okay. Would suggest {agency} improve their communication during the NOC stage.",
]

NEGATIVE_TEMPLATES = [
    "Very disappointed. {agent} took 3 days to respond to our inquiry even though the listing said 'immediate response'.",
    "The {ptype} was nothing like the photos. Significantly smaller and the view was partially blocked. Felt misled.",
    "{agent} was pushing us toward properties above our stated budget. Didn't feel our preferences were respected.",
    "Communication was poor throughout. Had to follow up multiple times for basic updates on the {txn_type} status.",
    "The agreed price changed last minute citing 'market conditions'. Very unprofessional experience.",
    "Hidden fees were not disclosed upfront. Found out about the {disc_fee}% agency commission only at signing.",
    "{agent} seemed disinterested once we said we needed time to decide. Did not follow up at all.",
    "Property had maintenance issues that were not disclosed during the viewing. Agent was unresponsive afterward.",
]

ISSUE_CATEGORIES = {
    1: ["slow_response", "misrepresentation", "poor_communication"],
    2: ["slow_response", "overpriced", "poor_communication"],
    3: ["overpriced"],
    4: [],
    5: [],
}


def pick_review_text(rating, agent_name, agency_name, area, ptype, txn_type, bedrooms, disc_pct):
    bed_str  = f"{bedrooms}BR " if bedrooms > 0 else ""
    disc_str = f"{abs(disc_pct):.1f}"
    disc_fee_str = "2"

    if rating >= 4:
        template = random.choice(POSITIVE_TEMPLATES)
    elif rating == 3:
        template = random.choice(NEUTRAL_TEMPLATES)
    else:
        template = random.choice(NEGATIVE_TEMPLATES)

    return template.format(
        agent    = agent_name.split()[0],
        agency   = agency_name,
        area     = area,
        ptype    = ptype,
        txn_type = txn_type,
        bed      = bedrooms,
        disc     = disc_str,
        disc_fee = disc_fee_str,
    )


def main():
    txns   = pd.read_csv(f"{DATA}/property_transactions.csv")
    agents = pd.read_csv(f"{DATA}/agents.csv")

    print(f"\n🏙️  UAE Real Estate — Agent Reviews Generator")
    print("=" * 50)

    # Only completed transactions get reviews (40% review rate)
    completed = txns[txns["status"] == "Completed"].copy()
    review_pool = completed.sample(frac=0.40, random_state=42)
    print(f"Completed transactions: {len(completed):,}  |  Reviews to generate: {len(review_pool):,}")

    rows = []
    for i, (_, txn) in enumerate(review_pool.iterrows()):
        rating = random.choices(
            list(RATING_WEIGHTS.keys()),
            weights=list(RATING_WEIGHTS.values())
        )[0]

        # Agent info
        agent_row = agents[agents["agent_id"] == txn["agent_id"]]
        agent_name  = agent_row.iloc[0]["full_name"] if len(agent_row) > 0 else "the agent"
        agency_name = "the agency"

        review_text = pick_review_text(
            rating, agent_name, agency_name,
            txn["area"], txn["property_type"],
            txn["transaction_type"], int(txn["bedrooms"]),
            txn["discount_pct"],
        )

        # Review posted 1–30 days after transaction
        txn_date    = datetime.fromisoformat(txn["transaction_date"])
        review_date = txn_date + timedelta(days=random.randint(1, 30))

        issues = ISSUE_CATEGORIES.get(rating, [])
        selected_issues = random.sample(issues, k=min(len(issues), random.randint(1, len(issues)))) if issues else []

        # Sub-scores (communication, knowledge) — correlate with overall rating
        offset = random.choice([-1, 0, 0, 1])
        comm_score = max(1, min(5, rating + offset))
        know_score = max(1, min(5, rating + random.choice([-1, 0, 0, 1])))

        rows.append({
            "review_id":             f"REV-{i+1:05d}",
            "transaction_id":        txn["transaction_id"],
            "property_id":           txn["property_id"],
            "client_id":             txn["client_id"],
            "agent_id":              txn["agent_id"],
            "agency_id":             txn["agency_id"],
            "rating":                rating,
            "review_text":           review_text,
            "review_date":           review_date.isoformat(),
            "review_year":           review_date.year,
            "review_month":          review_date.month,
            "communication_score":   comm_score,
            "knowledge_score":       know_score,
            "would_recommend":       rating >= 4,
            "transaction_type":      txn["transaction_type"],
            "property_type":         txn["property_type"],
            "emirate":               txn["emirate"],
            "area":                  txn["area"],
            "issue_slow_response":   "slow_response" in selected_issues,
            "issue_misrepresentation": "misrepresentation" in selected_issues,
            "issue_overpriced":      "overpriced" in selected_issues,
            "issue_poor_communication": "poor_communication" in selected_issues,
            # sentiment + detailed issues will be filled by ai_query() in Silver pipeline
            "ai_sentiment":          None,
            "ai_issues_detected":    None,
            "ai_issue_explanations": None,
        })

    df = pd.DataFrame(rows)
    df.to_csv(f"{OUT}/agent_reviews.csv", index=False)

    print(f"\n✅ agent_reviews.csv — {len(df):,} rows")
    print(f"   Rating distribution:")
    for r in [5, 4, 3, 2, 1]:
        count = (df["rating"] == r).sum()
        bar   = "█" * int(count / len(df) * 40)
        print(f"   {r}★  {bar} {count:,} ({count/len(df)*100:.1f}%)")
    print(f"   Would recommend: {df['would_recommend'].sum():,} ({df['would_recommend'].mean()*100:.1f}%)")
    print(f"   Avg rating: {df['rating'].mean():.2f}")
    print(f"\n   ℹ️  ai_sentiment & ai_issues columns are NULL — will be populated")
    print(f"       by ai_query() in the Silver pipeline (fact_reviews.sql)")


if __name__ == "__main__":
    main()
