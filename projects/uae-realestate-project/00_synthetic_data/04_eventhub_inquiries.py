"""
UAE Real Estate – Real-Time Inquiry Stream → Azure Event Hub
Simulates live property inquiries arriving from Property Finder, Bayut,
WhatsApp, Website, and Walk-in channels.

Maps to: original project's 04_eventhub_orders.py (same pattern)

Usage:
    python 04_eventhub_inquiries.py              # runs indefinitely
    python 04_eventhub_inquiries.py --batch 200  # send 200 events and exit

Requirements: pip install azure-eventhub faker pandas python-dotenv
.env must contain:
    EVENT_HUB_NAMESPACE=<your-namespace>.servicebus.windows.net
    EVENT_HUB_NAME=realestate-inquiries
    EVENT_HUB_SAS_KEY_NAME=RootManageSharedAccessKey
    EVENT_HUB_SAS_KEY=<your-key>
"""

import os, json, random, time, uuid, argparse
from datetime import datetime, date

from faker import Faker
from dotenv import load_dotenv

load_dotenv()
fake = Faker("en_US")
random.seed()   # true random for streaming

# ──────────────────────────────────────────────
# CONFIG
# ──────────────────────────────────────────────

EH_NAMESPACE  = os.getenv("EVENT_HUB_NAMESPACE", "your-namespace.servicebus.windows.net")
EH_NAME       = os.getenv("EVENT_HUB_NAME",      "realestate-inquiries")
SAS_KEY_NAME  = os.getenv("EVENT_HUB_SAS_KEY_NAME", "RootManageSharedAccessKey")
SAS_KEY       = os.getenv("EVENT_HUB_SAS_KEY",   "your-sas-key")

SEND_INTERVAL_SECONDS = 0.8   # ~75 inquiries/minute at peak

# ──────────────────────────────────────────────
# REFERENCE DATA
# ──────────────────────────────────────────────

EMIRATES = {
    "Dubai": [
        "Dubai Marina", "Jumeirah Beach Residence (JBR)", "Downtown Dubai",
        "Business Bay", "Palm Jumeirah", "DIFC", "Jumeirah Village Circle (JVC)",
        "Jumeirah Lake Towers (JLT)", "Dubai Hills Estate", "Arabian Ranches",
        "Dubai Creek Harbour", "Mirdif", "Deira",
    ],
    "Abu Dhabi": [
        "Al Reem Island", "Saadiyat Island", "Yas Island", "Khalifa City",
        "Al Raha Beach", "Corniche", "Masdar City",
    ],
}

PROPERTY_TYPES = ["Apartment", "Studio", "Villa", "Townhouse", "Penthouse", "Office", "Retail"]

CHANNELS = {
    "Property Finder": 0.32,
    "Bayut":           0.28,
    "WhatsApp":        0.18,
    "Website":         0.12,
    "Walk-in":         0.05,
    "Phone":           0.05,
}

INQUIRY_STATUSES = ["new", "assigned", "responded", "converted"]

INQUIRY_MESSAGES = [
    "Hi, I'm interested in this property. Can you arrange a viewing this week?",
    "Please share more details about the payment plan and service charges.",
    "Is the price negotiable? Looking to close quickly if the deal is right.",
    "We are relocating from abroad. Can you do a virtual tour?",
    "What floor is the unit on? Are there any sea view units available?",
    "Interested in {ptype} options in {area}. Budget around AED {budget:,}.",
    "Can you confirm if the property is still available? Saw it on Property Finder.",
    "Looking for a {bed}BR in {area}. Is this property still on the market?",
    "What's included in the rent? Utilities, DEWA, chiller?",
    "Can you send the floor plan and the RERA permit number?",
    "Is it possible to do a same-day viewing? We're in Dubai this week only.",
    "We are cash buyers. Can we negotiate below asking if we close this week?",
    "What's the community fee? And is there a maid's room?",
    "Interested in off-plan options in {area} from {developer}.",
]

DEVELOPERS = ["Emaar", "Nakheel", "Aldar", "Sobha", "DAMAC", "Meraas"]

NATIONALITIES = [
    "Indian", "British", "Russian", "Chinese", "Pakistani",
    "Egyptian", "Emirati", "Lebanese", "German", "French",
]


def random_property_id():
    return f"PROP-{random.randint(1, 300):04d}"


def random_client_id():
    return f"CLT-{random.randint(1, 600):04d}"


def random_budget(ptype, txn_type):
    budgets = {
        "sale": {
            "Studio": (380_000, 750_000), "Apartment": (650_000, 2_500_000),
            "Villa": (2_500_000, 12_000_000), "Townhouse": (1_500_000, 5_000_000),
            "Penthouse": (3_000_000, 15_000_000), "Office": (600_000, 5_000_000),
            "Retail": (800_000, 6_000_000),
        },
        "rent": {
            "Studio": (28_000, 60_000), "Apartment": (48_000, 160_000),
            "Villa": (150_000, 500_000), "Townhouse": (90_000, 280_000),
            "Penthouse": (200_000, 700_000), "Office": (45_000, 350_000),
            "Retail": (60_000, 400_000),
        },
    }
    lo, hi = budgets[txn_type].get(ptype, (500_000, 2_000_000))
    return round(random.randint(lo, hi) / 1000) * 1000


def build_inquiry_event():
    emirate    = random.choices(list(EMIRATES.keys()), weights=[0.65, 0.35])[0]
    area       = random.choice(EMIRATES[emirate])
    ptype      = random.choice(PROPERTY_TYPES)
    txn_type   = random.choices(["sale", "rent"], weights=[0.52, 0.48])[0]
    bedrooms   = random.choice([0, 1, 2, 3, 4]) if ptype not in ("Office","Retail") else 0
    budget     = random_budget(ptype, txn_type)
    channel    = random.choices(list(CHANNELS.keys()), weights=list(CHANNELS.values()))[0]
    nationality= random.choice(NATIONALITIES)
    developer  = random.choice(DEVELOPERS)
    status     = random.choices(INQUIRY_STATUSES, weights=[0.55, 0.20, 0.18, 0.07])[0]

    msg_template = random.choice(INQUIRY_MESSAGES)
    message = msg_template.format(
        ptype=ptype, area=area, budget=budget,
        bed=bedrooms, developer=developer
    )

    # Move-in intent
    move_date = fake.date_between(
        start_date=date.today(),
        end_date=date(date.today().year + 1, 12, 31)
    ).isoformat()

    return {
        "inquiry_id":           str(uuid.uuid4()),
        "property_id":          random_property_id(),
        "client_id":            random_client_id(),
        "inquiry_timestamp":    datetime.utcnow().isoformat() + "Z",
        "channel":              channel,
        "emirate":              emirate,
        "area":                 area,
        "property_type":        ptype,
        "transaction_type":     txn_type,
        "bedrooms_requested":   bedrooms,
        "budget_stated_aed":    budget,
        "nationality":          nationality,
        "preferred_move_date":  move_date,
        "message_text":         message,
        "status":               status,
        "is_first_inquiry":     random.random() < 0.70,
    }


def send_to_eventhub(client, events_batch):
    from azure.eventhub import EventData
    batch = client.create_batch()
    for event_dict in events_batch:
        batch.add(EventData(json.dumps(event_dict)))
    client.send_batch(batch)


def main(batch_size=None):
    try:
        from azure.eventhub import EventHubProducerClient
    except ImportError:
        print("❌ azure-eventhub not installed. Run: pip install azure-eventhub")
        return

    conn_str = (
        f"Endpoint=sb://{EH_NAMESPACE}/;"
        f"SharedAccessKeyName={SAS_KEY_NAME};"
        f"SharedAccessKey={SAS_KEY};"
        f"EntityPath={EH_NAME}"
    )

    producer = EventHubProducerClient.from_connection_string(
        conn_str=conn_str,
        eventhub_name=EH_NAME,
    )

    print(f"\n🏙️  UAE Real Estate — Live Inquiry Stream → Event Hub")
    print(f"   Namespace : {EH_NAMESPACE}")
    print(f"   Event Hub : {EH_NAME}")
    print(f"   Mode      : {'Batch (' + str(batch_size) + ' events)' if batch_size else 'Continuous (Ctrl+C to stop)'}")
    print("=" * 55)

    sent_total = 0
    MICRO_BATCH = 10   # send 10 events per API call

    try:
        with producer:
            while True:
                events = [build_inquiry_event() for _ in range(MICRO_BATCH)]
                send_to_eventhub(producer, events)
                sent_total += MICRO_BATCH

                # Print sample every 50 events
                if sent_total % 50 == 0:
                    sample = events[-1]
                    print(
                        f"  [{datetime.utcnow().strftime('%H:%M:%S')}] "
                        f"Sent {sent_total:,} | "
                        f"{sample['channel']:15s} | "
                        f"{sample['area']:30s} | "
                        f"{sample['property_type']:10s} | "
                        f"AED {sample['budget_stated_aed']:>10,}"
                    )

                if batch_size and sent_total >= batch_size:
                    print(f"\n✅ Batch complete — {sent_total:,} events sent to Event Hub.")
                    break

                time.sleep(SEND_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print(f"\n⏹️  Stopped. Total events sent: {sent_total:,}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Stream property inquiries to Azure Event Hub")
    parser.add_argument("--batch", type=int, default=None,
                        help="Send N events then exit (default: run indefinitely)")
    args = parser.parse_args()
    main(batch_size=args.batch)
