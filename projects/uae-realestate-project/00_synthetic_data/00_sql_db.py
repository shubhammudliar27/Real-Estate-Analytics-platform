"""
UAE Real Estate – Master Data Generator
Generates: agencies, agents, properties, clients
Output:    00_synthetic_data/data/*.csv  +  loads into Azure SQL Database

Run locally before uploading to Databricks.
Requirements: pip install faker pandas python-dotenv
"""

import os, random, uuid
from datetime import date, timedelta

import pandas as pd
from faker import Faker

fake = Faker("en_US")
random.seed(42)
Faker.seed(42)

OUT = os.path.join(os.path.dirname(__file__), "data")
os.makedirs(OUT, exist_ok=True)

# ──────────────────────────────────────────────
# REFERENCE DATA
# ──────────────────────────────────────────────

EMIRATES = {
    "Dubai": [
        "Dubai Marina", "Jumeirah Beach Residence (JBR)", "Downtown Dubai",
        "Business Bay", "Palm Jumeirah", "DIFC", "Jumeirah Village Circle (JVC)",
        "Jumeirah Lake Towers (JLT)", "Dubai Hills Estate", "Arabian Ranches",
        "Dubai Creek Harbour", "Emaar Beachfront", "Mirdif", "Deira", "Bur Dubai",
        "Al Quoz", "Jumeirah", "Mohammed Bin Rashid City (MBR City)",
    ],
    "Abu Dhabi": [
        "Al Reem Island", "Saadiyat Island", "Yas Island", "Khalifa City",
        "Al Raha Beach", "Corniche", "Al Khalidiyah", "Masdar City",
        "Al Bateen", "Yas Bay",
    ],
}

PROPERTY_TYPES = {
    "Apartment": 0.38,
    "Studio":    0.14,
    "Villa":     0.16,
    "Townhouse": 0.10,
    "Penthouse": 0.05,
    "Office":    0.10,
    "Retail":    0.07,
}

DEVELOPERS = [
    "Emaar Properties", "Nakheel", "Aldar Properties", "Sobha Realty",
    "DAMAC Properties", "Meraas", "Dubai Properties", "Deyaar",
    "Azizi Developments", "Ellington Properties",
]

VIEWS = ["Sea View", "City View", "Garden View", "Pool View", "Community View", "Burj View"]
FURNISHING = ["Furnished", "Unfurnished", "Semi-Furnished"]

AMENITIES_POOL = [
    "Swimming Pool", "Gym", "Parking", "Security", "Concierge",
    "Balcony", "Maid's Room", "Study Room", "Children's Play Area",
    "BBQ Area", "Tennis Court", "Sauna", "Jacuzzi", "Business Centre",
    "Retail Outlets", "Metro Access",
]

BANKS = [
    "Emirates NBD", "ADIB", "First Abu Dhabi Bank (FAB)", "Dubai Islamic Bank (DIB)",
    "Mashreq Bank", "HSBC UAE", "Standard Chartered UAE", "RAK Bank",
]

NATIONALITIES = [
    "Indian", "Pakistani", "British", "Russian", "Chinese", "American",
    "Egyptian", "Filipino", "Emirati", "Saudi", "Lebanese", "Jordanian",
    "German", "French", "Canadian", "Australian", "Bangladeshi", "Sri Lankan",
]

LANGUAGES = ["English", "Arabic", "Hindi", "Urdu", "Russian", "Chinese", "French", "German", "Tagalog"]

SPECIALIZATIONS = [
    "Residential Sales", "Residential Rentals", "Commercial", "Off-Plan",
    "Luxury Properties", "Property Management",
]

CLIENT_TYPES = ["Buyer", "Renter", "Investor", "Corporate Renter"]


# ──────────────────────────────────────────────
# PRICE LOGIC
# ──────────────────────────────────────────────

PRICE_RANGES = {
    # (sale_min, sale_max, rent_min_yr, rent_max_yr, sqft_min, sqft_max)
    "Studio":    (350_000,  750_000,   28_000,   60_000,  350,   700),
    "Apartment": (600_000, 2_500_000,  45_000,  160_000,  650, 2_200),
    "Penthouse": (3_000_000, 20_000_000, 200_000, 800_000, 2_500, 8_000),
    "Villa":     (2_500_000, 25_000_000, 150_000, 600_000, 3_000, 12_000),
    "Townhouse": (1_500_000,  6_000_000,  90_000, 280_000, 1_800,  5_000),
    "Office":    (500_000,   8_000_000,   40_000, 400_000,  400,  5_000),
    "Retail":    (800_000,  10_000_000,   60_000, 500_000,  200,  3_000),
}

BEDROOM_MAP = {
    "Studio": [0], "Apartment": [1, 2, 3, 4], "Penthouse": [3, 4, 5],
    "Villa": [3, 4, 5, 6, 7], "Townhouse": [2, 3, 4],
    "Office": [0], "Retail": [0],
}


def area_multiplier(emirate, area):
    """Premium areas command higher prices."""
    premiums = {
        "Palm Jumeirah": 1.6, "DIFC": 1.5, "Downtown Dubai": 1.45,
        "Emaar Beachfront": 1.4, "Jumeirah Beach Residence (JBR)": 1.35,
        "Dubai Marina": 1.25, "Business Bay": 1.2, "Dubai Hills Estate": 1.15,
        "Saadiyat Island": 1.4, "Yas Bay": 1.2, "Al Reem Island": 1.1,
        "Corniche": 1.15,
    }
    return premiums.get(area, 1.0)


# ──────────────────────────────────────────────
# 1. AGENCIES
# ──────────────────────────────────────────────

AGENCY_NAMES = [
    "Emirates Elite Properties", "Desert Rose Realty", "Gulf Horizon Real Estate",
    "Al Burj Property Group", "Skyline Estates UAE", "Arabian Oasis Realty",
    "Falcon Properties Dubai", "Pearl Gate Real Estate",
]

def generate_agencies():
    rows = []
    for i, name in enumerate(AGENCY_NAMES):
        emirate = "Dubai" if i < 5 else "Abu Dhabi"
        city    = emirate
        spec    = random.choice(SPECIALIZATIONS)
        rows.append({
            "agency_id":       f"AGY-{i+1:03d}",
            "agency_name":     name,
            "emirate":         emirate,
            "city":            city,
            "rera_license_no": f"RERA-{random.randint(10000,99999)}",
            "total_agents":    random.randint(8, 40),
            "specialization":  spec,
            "founded_year":    random.randint(2004, 2018),
            "avg_rating":      round(random.uniform(3.6, 5.0), 1),
            "website":         f"www.{name.lower().replace(' ','-')}.ae",
        })
    df = pd.DataFrame(rows)
    df.to_csv(f"{OUT}/agencies.csv", index=False)
    print(f"✓ agencies.csv  — {len(df)} rows")
    return df


# ──────────────────────────────────────────────
# 2. AGENTS
# ──────────────────────────────────────────────

def generate_agents(agencies_df):
    rows = []
    agent_counter = 1
    for _, agency in agencies_df.iterrows():
        count = random.randint(6, 10)
        for _ in range(count):
            nationality = random.choice(NATIONALITIES)
            langs = random.sample(LANGUAGES, k=random.randint(1, 3))
            if "English" not in langs:
                langs.insert(0, "English")
            join_date = fake.date_between(
                start_date=date(int(agency["founded_year"]), 1, 1),
                end_date=date(2023, 12, 31)
            )
            rows.append({
                "agent_id":        f"AGT-{agent_counter:04d}",
                "agency_id":       agency["agency_id"],
                "full_name":       fake.name(),
                "email":           fake.email(),
                "phone":           f"+971-{random.randint(50,58)}-{random.randint(1000000,9999999)}",
                "rera_permit_no":  f"BRN-{random.randint(100000,999999)}",
                "nationality":     nationality,
                "languages":       "|".join(langs),
                "specialization":  random.choice(SPECIALIZATIONS),
                "years_experience": random.randint(1, 18),
                "join_date":       join_date.isoformat(),
            })
            agent_counter += 1
    df = pd.DataFrame(rows)
    df.to_csv(f"{OUT}/agents.csv", index=False)
    print(f"✓ agents.csv    — {len(df)} rows")
    return df


# ──────────────────────────────────────────────
# 3. PROPERTIES
# ──────────────────────────────────────────────

def generate_properties(agencies_df, agents_df, n=300):
    ptypes = list(PROPERTY_TYPES.keys())
    pweights = list(PROPERTY_TYPES.values())
    rows = []

    for i in range(n):
        agency   = agencies_df.sample(1).iloc[0]
        emirate  = agency["emirate"]
        area     = random.choice(EMIRATES[emirate])
        ptype    = random.choices(ptypes, weights=pweights)[0]
        pr       = PRICE_RANGES[ptype]
        mult     = area_multiplier(emirate, area)
        bedrooms = random.choice(BEDROOM_MAP[ptype])
        bathrooms = max(1, bedrooms) if bedrooms > 0 else 1
        sqft     = random.randint(pr[4], pr[5])
        is_offplan = random.random() < 0.18

        listing_type = random.choices(
            ["sale", "rent"],
            weights=[0.55, 0.45] if ptype not in ("Office", "Retail") else [0.4, 0.6]
        )[0]

        if listing_type == "sale":
            base_price = random.randint(pr[0], pr[1])
        else:
            base_price = random.randint(pr[2], pr[3])

        asking_price = round(base_price * mult / 1000) * 1000
        service_charge = round(random.uniform(10, 25) * sqft)

        agent_pool = agents_df[agents_df["agency_id"] == agency["agency_id"]]
        agent_id = agent_pool.sample(1).iloc[0]["agent_id"] if len(agent_pool) > 0 else "AGT-0001"

        amenities = random.sample(AMENITIES_POOL, k=random.randint(4, 9))
        listing_date = fake.date_between(start_date=date(2023, 1, 1), end_date=date(2024, 6, 30))
        status = random.choices(
            ["Available", "Under Offer", "Sold", "Rented"],
            weights=[0.45, 0.10, 0.30, 0.15]
        )[0]

        rows.append({
            "property_id":       f"PROP-{i+1:04d}",
            "agency_id":         agency["agency_id"],
            "agent_id":          agent_id,
            "title":             f"{bedrooms}BR {ptype} in {area}" if bedrooms > 0 else f"{ptype} in {area}",
            "property_type":     ptype,
            "emirate":           emirate,
            "city":              emirate,
            "area":              area,
            "bedrooms":          bedrooms,
            "bathrooms":         bathrooms,
            "size_sqft":         sqft,
            "floor":             random.randint(1, 45) if ptype not in ("Villa","Townhouse") else 1,
            "total_floors":      random.randint(5, 80) if ptype not in ("Villa","Townhouse") else 2,
            "furnished":         random.choice(FURNISHING),
            "view":              random.choice(VIEWS),
            "listing_type":      listing_type,
            "asking_price_aed":  asking_price,
            "service_charge_aed": service_charge,
            "developer":         random.choice(DEVELOPERS),
            "project_name":      f"{random.choice(['The','Al','Emaar','Nakheel'])} {fake.last_name()} {random.choice(['Tower','Residences','Heights','Gardens','Bay'])}",
            "is_offplan":        is_offplan,
            "amenities":         "|".join(amenities),
            "listing_date":      listing_date.isoformat(),
            "status":            status,
            "dld_permit_no":     f"DLD-{random.randint(1000000,9999999)}",
        })

    df = pd.DataFrame(rows)
    df.to_csv(f"{OUT}/properties.csv", index=False)
    print(f"✓ properties.csv — {len(df)} rows")
    return df


# ──────────────────────────────────────────────
# 4. CLIENTS
# ──────────────────────────────────────────────

def generate_clients(n=600):
    rows = []
    all_areas = [a for areas in EMIRATES.values() for a in areas]

    for i in range(n):
        nationality  = random.choice(NATIONALITIES)
        client_type  = random.choices(
            CLIENT_TYPES, weights=[0.30, 0.40, 0.20, 0.10]
        )[0]

        # Budget based on client type
        if client_type in ("Buyer", "Investor"):
            bmin = random.randint(400_000, 2_000_000)
            bmax = bmin + random.randint(200_000, 3_000_000)
        else:
            bmin = random.randint(25_000, 80_000)
            bmax = bmin + random.randint(20_000, 150_000)

        pref_areas = random.sample(all_areas, k=random.randint(1, 3))
        pref_beds  = random.choice([0, 1, 2, 3, 4])

        reg_date = fake.date_between(start_date=date(2023, 1, 1), end_date=date(2024, 8, 31))

        rows.append({
            "client_id":          f"CLT-{i+1:04d}",
            "full_name":          fake.name(),
            "email":              fake.email(),
            "phone":              f"+971-{random.randint(50,58)}-{random.randint(1000000,9999999)}",
            "nationality":        nationality,
            "current_emirate":    random.choice(list(EMIRATES.keys())),
            "client_type":        client_type,
            "budget_min_aed":     bmin,
            "budget_max_aed":     bmax,
            "preferred_areas":    "|".join(pref_areas),
            "preferred_bedrooms": pref_beds,
            "preferred_property_type": random.choice(list(PROPERTY_TYPES.keys())),
            "registration_date":  reg_date.isoformat(),
            "source":             random.choice(["Property Finder", "Bayut", "Referral", "Walk-in", "Website", "WhatsApp"]),
        })

    df = pd.DataFrame(rows)
    df.to_csv(f"{OUT}/clients.csv", index=False)
    print(f"✓ clients.csv   — {len(df)} rows")
    return df


# ──────────────────────────────────────────────
# MAIN
# ──────────────────────────────────────────────

if __name__ == "__main__":
    print("\n🏙️  UAE Real Estate — Master Data Generator")
    print("=" * 50)
    agencies   = generate_agencies()
    agents     = generate_agents(agencies)
    properties = generate_properties(agencies, agents, n=300)
    clients    = generate_clients(n=600)
    print(f"\n✅ All CSVs written to: {OUT}")
    print(f"   Total master rows: {len(agencies)+len(agents)+len(properties)+len(clients):,}")

    # ── Optional: load into Azure SQL ────────────────
    # Uncomment after setting .env with your connection string
    #
    # from dotenv import load_dotenv
    # import pyodbc, sqlalchemy
    # load_dotenv()
    # conn_str = os.getenv("AZURE_SQL_CONNECTION_STRING")
    # engine = sqlalchemy.create_engine(f"mssql+pyodbc:///?odbc_connect={conn_str}")
    # for name, df in [("agencies",agencies),("agents",agents),
    #                  ("properties",properties),("clients",clients)]:
    #     df.to_sql(name, engine, if_exists="replace", index=False)
    #     print(f"  → Loaded {name} into Azure SQL")
