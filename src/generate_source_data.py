"""
generate_source_data.py - creates the store's "operational exports" for the capstone

Pretend these CSVs were exported nightly from the store's app database.
They are DELIBERATELY MESSY, the way real exports are:

  customers.csv    duplicate rows, a 2nd (newer) version for customers who moved city,
                   mixed-case/blank/invalid emails, city spelled many ways, mixed date formats
  orders.csv       exact duplicate rows, blank + orphan customer_ids, mixed date formats,
                   unparseable dates, status in mixed case with stray spaces
  order_items.csv  sizes written many ways, qty 0 or negative, prices like "$29.99" or "abc"

Products come from your Bronze products.json (the real clothing items).
A fixed random seed means everyone gets identical files.

    python Capstone_Project\\src\\generate_source_data.py
"""
import csv
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

random.seed(2026)

BASE = Path(__file__).resolve().parent.parent
BRONZE = BASE / "data" / "bronze" / "products"
OUT = BASE / "data" / "source"
CLOTHING = ["mens-shirts", "mens-shoes", "tops", "womens-dresses", "womens-shoes"]
N_CUSTOMERS, N_ORDERS = 300, 2000

# ---------- products (real) ----------
latest = sorted(BRONZE.glob("ingest_date=*/products.json"))[-1]
with open(latest, encoding="utf-8") as f:
    products = [p for p in json.load(f)["products"] if p["category"] in CLOTHING]
price_of = {p["id"]: p["price"] for p in products}
shoe_ids = {p["id"] for p in products if "shoes" in p["category"]}

# ---------- helpers ----------
FIRST = ["Ayesha", "Bilal", "Sara", "Usman", "Hina", "Zain", "Fatima", "Ali", "Noor", "Hamza", "Maryam",
         "Omar", "Zara", "Saad", "Iqra", "Ahmed", "Sana", "Fahad", "Amna", "Danish", "Mahnoor", "Hassan",
         "Areeba", "Taha", "Laiba", "Rayan", "Eman", "Shayan", "Hira", "Moiz"]
LAST = ["Khan", "Ahmed", "Malik", "Tariq", "Raza", "Ali", "Noor", "Hassan", "Iqbal", "Shah", "Farooq",
        "Hussain", "Javed", "Butt", "Mirza", "Qureshi", "Siddiqui", "Akhtar", "Chaudhry", "Sheikh"]
CITY_SPELLINGS = {
    "Lahore": ["Lahore", "lahore", "LHR", "Lahore ", " LAHORE"],
    "Karachi": ["Karachi", "karachi", "KHI", "Karachi "],
    "Islamabad": ["Islamabad", "islamabad", "ISB", "Isb"],
    "Rawalpindi": ["Rawalpindi", "rawalpindi", "RWP"],
    "Faisalabad": ["Faisalabad", "faisalabad", "FSD"],
    "Multan": ["Multan", "multan"],
    "Peshawar": ["Peshawar", "peshawar", "PEW"],
}
CITY_WEIGHTS = {"Lahore": 30, "Karachi": 28, "Islamabad": 14, "Rawalpindi": 9,
                "Faisalabad": 8, "Multan": 6, "Peshawar": 5}
SIZES_CLOTHES = {"S": ["S", "s", "Small", "sm"], "M": ["M", "m", "Medium", "med", "MEDIUM"],
                 "L": ["L", "l", "Large", "lg"], "XL": ["XL", "xl", "Extra Large", "X-Large"]}
SIZES_SHOES = ["38", "39", "40", "41", "42", "43", "44", "EU 41", "42 "]


def messy_date(d):
    """Most dates ISO, some dd/MM/yyyy, a few written out."""
    r = random.random()
    if r < 0.80:
        return d.isoformat()
    if r < 0.95:
        return d.strftime("%d/%m/%Y")
    return d.strftime("%b %d %Y")          # e.g. "Nov 22 2026"


def pick_city():
    return random.choices(list(CITY_WEIGHTS), weights=CITY_WEIGHTS.values())[0]


def messy_city(city):
    return random.choice(CITY_SPELLINGS[city])


# ---------- customers ----------
customers = []
for i in range(1, N_CUSTOMERS + 1):
    cid = f"C{i:04d}"
    name = f"{random.choice(FIRST)} {random.choice(LAST)}"
    email = f"{name.lower().replace(' ', '.')}{i}@example.com"
    r = random.random()
    if r < 0.15:
        email = email.title()                       # Mixed.Case@Example.Com
    elif r < 0.20:
        email = "  " + email + " "                  # stray spaces
    elif r < 0.23:
        email = email.replace("@", "")              # invalid
    elif r < 0.26:
        email = ""                                  # missing
    city = pick_city()
    signup = date(2024, 1, 1) + timedelta(days=random.randint(0, 900))
    updated = datetime.combine(signup, datetime.min.time()) + timedelta(hours=random.randint(1, 48))
    row = {"customer_id": cid, "name": name, "email": email,
           "city": "" if random.random() < 0.03 else messy_city(city),
           "signup_date": messy_date(signup), "updated_at": updated.isoformat(sep=" ")}
    customers.append(row)
    if random.random() < 0.08:                      # customer moved: newer version of the record
        new_city = random.choice([c for c in CITY_WEIGHTS if c != city])
        moved = updated + timedelta(days=random.randint(30, 300))
        customers.append({**row, "city": messy_city(new_city), "updated_at": moved.isoformat(sep=" ")})
customers += random.sample(customers, 6)            # exact duplicate rows
random.shuffle(customers)

# ---------- orders + order_items ----------
STATUSES = ["delivered"] * 14 + ["shipped"] * 2 + ["returned", "cancelled"]
PAYMENTS = ["cash_on_delivery"] * 5 + ["card"] * 3 + ["wallet"] * 2
orders, items = [], []
start = date(2026, 5, 1)
for n in range(N_ORDERS):
    oid = 500001 + n
    r = random.random()
    if r < 0.01:
        cust = ""                                   # missing customer
    elif r < 0.015:
        cust = "C9999"                              # orphan: no such customer
    else:
        cust = f"C{random.randint(1, N_CUSTOMERS):04d}"
    d = start + timedelta(days=random.randint(0, 207))    # May 1 .. Nov 24 2026
    order_date = "N/A" if random.random() < 0.004 else messy_date(d)
    status = random.choice(STATUSES)
    status = random.choice([status, status, status.title(), status.upper(), status + " "])
    orders.append({"order_id": oid, "customer_id": cust, "order_date": order_date,
                   "status": status, "payment_method": random.choice(PAYMENTS)})
    for pid in random.sample(sorted(price_of), random.choices([1, 2, 3, 4], weights=[50, 30, 15, 5])[0]):
        if pid in shoe_ids:
            size = random.choice(SIZES_SHOES)
        else:
            size = random.choice(random.choice(list(SIZES_CLOTHES.values())))
        if random.random() < 0.01:
            size = random.choice(["", "banana", "N/A"])
        qty = random.choices([1, 2, 3], weights=[70, 22, 8])[0]
        if random.random() < 0.006:
            qty = random.choice([0, -1])
        price = round(price_of[pid] * (0.9 if random.random() < 0.15 else 1.0), 2)
        rp = random.random()
        unit_price = f"${price:.2f}" if rp < 0.05 else ("abc" if rp < 0.053 else f"{price:.2f}")
        items.append({"order_id": oid, "product_id": pid, "size": size, "qty": qty, "unit_price": unit_price})
orders += random.sample(orders, 15)                 # exact duplicate rows (export ran twice)
random.shuffle(orders)


def write(name, rows):
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / name
    with open(path, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"{name:16} {len(rows):>5} rows  ->  {path.relative_to(BASE.parent)}")


write("customers.csv", customers)
write("orders.csv", orders)
write("order_items.csv", items)
