"""
ingest_products.py  -  Capstone step 1: EXTRACT + LOAD into Bronze

Pulls every product from the DummyJSON public API, page by page,
and saves the raw records, unchanged, into the Bronze layer:

    Capstone_Project/data/bronze/products/ingest_date=YYYY-MM-DD/products.json

Re-running on the same day overwrites that day's file, so it's idempotent.
"""
import json
import logging
import time
from datetime import date, datetime, timezone
from pathlib import Path

import requests

# ---------------- configuration ----------------
API_URL = "https://dummyjson.com/products"
PAGE_SIZE = 50
MAX_RETRIES = 3
TIMEOUT_SECONDS = 15

BASE_DIR = Path(__file__).resolve().parent.parent      # the Capstone_Project folder
BRONZE_DIR = BASE_DIR / "data" / "bronze" / "products"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
)
log = logging.getLogger("ingest_products")


# ---------------- extract ----------------
def fetch_page(skip, limit):
    """Fetch one page of products. Retries network errors, 429 and 5xx."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = requests.get(
                API_URL,
                params={"limit": limit, "skip": skip},
                timeout=TIMEOUT_SECONDS,
            )
        except (requests.ConnectionError, requests.Timeout) as err:
            problem = f"network error: {err}"
        else:
            if response.status_code == 200:
                return response.json()
            if response.status_code == 429 or response.status_code >= 500:
                problem = f"temporary server error {response.status_code}"
            else:
                # 4xx = our request is wrong. Retrying won't help: stop now.
                raise RuntimeError(
                    f"API rejected the request: {response.status_code} {response.text[:200]}"
                )

        if attempt < MAX_RETRIES:
            wait = 2 ** attempt                      # 2s, 4s, ... (exponential backoff)
            log.warning("Attempt %d/%d failed (%s). Retrying in %ds",
                        attempt, MAX_RETRIES, problem, wait)
            time.sleep(wait)

    raise RuntimeError(f"Giving up after {MAX_RETRIES} attempts at skip={skip}: {problem}")


def fetch_all_products():
    """Walk through every page and return (all_products, total_reported_by_api)."""
    products = []
    skip = 0
    while True:
        page = fetch_page(skip, PAGE_SIZE)
        batch = page["products"]
        products.extend(batch)
        log.info("Fetched %d products (skip=%d). Running total %d/%d",
                 len(batch), skip, len(products), page["total"])
        skip += PAGE_SIZE
        if not batch or skip >= page["total"]:
            break
    return products, page["total"]


# ---------------- validate ----------------
def validate(products, expected_total):
    """Fail loudly if what we received looks wrong."""
    if len(products) != expected_total:
        raise ValueError(f"Expected {expected_total} products but got {len(products)}")
    ids = [p.get("id") for p in products]
    if None in ids:
        raise ValueError("Some products have no id")
    if len(ids) != len(set(ids)):
        raise ValueError("Duplicate product ids received")
    log.info("Validation passed: %d products, all ids present and unique", len(products))


# ---------------- load ----------------
def save_bronze(products, ingest_date):
    """Write the raw records plus a little metadata to that day's Bronze folder."""
    out_dir = BRONZE_DIR / f"ingest_date={ingest_date}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / "products.json"

    payload = {
        "source": API_URL,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
        "record_count": len(products),
        "products": products,              # exactly as the API sent them
    }
    with open(out_file, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)

    log.info("Saved %d products to %s", len(products), out_file)
    return out_file


# ---------------- run ----------------
def main():
    ingest_date = date.today().isoformat()          # e.g. "2026-11-25"
    log.info("Starting product ingestion for %s", ingest_date)
    products, total = fetch_all_products()
    validate(products, total)
    save_bronze(products, ingest_date)
    log.info("Done.")


if __name__ == "__main__":
    main()