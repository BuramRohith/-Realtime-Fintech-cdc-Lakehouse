import json, random, time, uuid
from datetime import datetime, timedelta

txns_path = "/Volumes/fintech_lakehouse/bronze/landing_txns"
accounts_path = "/Volumes/fintech_lakehouse/bronze/landing_accounts"

categories = ["UPI_Transfer", "E-Commerce", "Travel", "Dining", "Utilities"]
statuses = ["approved", "declined", "flagged"]

def generate_batch(batch_num):
    now = datetime.utcnow()
    txns = []
    for _ in range(25):
        status = random.choices(statuses, weights=[0.80, 0.12, 0.08])[0]
        txns.append({
            "txn_id": str(uuid.uuid4()),
            "account_id": f"ACC{random.randint(1000, 1015)}",
            "merchant_category": random.choice(categories),
            "amount": round(random.uniform(50.0, 15000.0), 2),
            "status": status,
            "txn_timestamp": (now - timedelta(seconds=random.randint(0, 20))).isoformat()
        })
    with open(f"{txns_path}/txns_batch_{batch_num}.json", "w") as f:
        for t in txns:
            f.write(json.dumps(t) + "\n")

    accounts = []
    for _ in range(4):
        accounts.append({
            "account_id": f"ACC{random.randint(1000, 1015)}",
            "city": random.choice(["Hyderabad", "Bengaluru", "Pune", "Mumbai"]),
            "risk_tier": random.choice(["Low", "Medium", "High"]),
            "updated_at": now.isoformat()
        })
    with open(f"{accounts_path}/accounts_batch_{batch_num}.json", "w") as f:
        for a in accounts:
            f.write(json.dumps(a) + "\n")

for i in range(1, 7):
    generate_batch(i)
    print(f"Batch {i} landed at {datetime.utcnow().isoformat()}")
    time.sleep(5)
