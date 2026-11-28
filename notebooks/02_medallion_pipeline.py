# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Capstone pipeline: Bronze → Silver → Gold
# MAGIC **Lesson 3.2** · Connect to **Serverless**, then run top to bottom with **Shift + Enter**.
# MAGIC
# MAGIC Needs: notebook 01 already run (so `workspace.bronze.products` exists) and the 4 files in `/Volumes/workspace/bronze/landing`.
# MAGIC
# MAGIC | Layer | Contains | Rule |
# MAGIC |---|---|---|
# MAGIC | 🥉 Bronze | Raw data exactly as received + `_ingested_at`, `_source_file` | Never clean here; everything as text |
# MAGIC | 🥈 Silver | Deduplicated, typed, standardised; bad rows moved to `*_quarantine` | One trustworthy row per business entity |
# MAGIC | 🥇 Gold | Star schema (`fact_sales` + dimensions) and business views | Built for questions, not for the app |

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

LANDING = "/Volumes/workspace/bronze/landing"
CLOTHING = ["mens-shirts", "mens-shoes", "tops", "womens-dresses", "womens-shoes"]
VALID_STATUSES = ["delivered", "shipped", "returned", "cancelled"]

# Numbers this pipeline should produce (worked out in advance from the same files).
# Each layer compares itself to these, like a real reconciliation test.
EXPECTED = {
    "bronze.customers": 333, "bronze.orders": 2015, "bronze.order_items": 3491,
    "silver.customers_history": 327, "silver.customers": 300,
    "silver.orders": 1962, "silver.orders_quarantine": 38,
    "silver.order_items": 3456, "silver.order_items_quarantine": 35,
    "silver.products": 25,
    "gold.dim_customer": 328, "gold.dim_product": 25, "gold.dim_date": 365,
    "gold.fact_sales": 3380, "gold.revenue": 287224.41,
}


def expect(label, actual):
    exp = EXPECTED[label]
    ok = round(float(actual), 2) == round(float(exp), 2)
    print(f"{'✅' if ok else '❌'} {label:<32} {actual}" + ("" if ok else f"   (expected {exp})"))


def rows(table):
    return spark.table(f"workspace.{table}").count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🥉 BRONZE · Land the CSVs as Delta tables, untouched
# MAGIC No `inferSchema`: **every column stays text**. Bronze must accept whatever arrives, even `"abc"` in a price column.
# MAGIC `_metadata.file_path` is a hidden column Databricks gives every file read: perfect for lineage.

# COMMAND ----------

def load_bronze_csv(name):
    df = (
        spark.read
        .option("header", True)
        .csv(f"{LANDING}/{name}.csv")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"workspace.bronze.{name}"))
    expect(f"bronze.{name}", rows(f"bronze.{name}"))


for name in ["customers", "orders", "order_items"]:
    load_bronze_csv(name)

display(spark.table("workspace.bronze.orders").limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔎 Profile before you clean
# MAGIC Never clean blind. Look at what the mess actually is first.

# COMMAND ----------

display(spark.table("workspace.bronze.orders").groupBy("status").count().orderBy("status"))

# COMMAND ----------

display(spark.table("workspace.bronze.order_items").groupBy("size").count().orderBy(F.desc("count")))

# COMMAND ----------

display(spark.table("workspace.bronze.customers").groupBy("city").count().orderBy("city"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🧰 Reusable cleaning functions
# MAGIC Small, named, testable functions, the same idea as Lesson 1.3, now returning Spark **Columns**.
# MAGIC `try_to_timestamp` / `try_cast` return **NULL instead of crashing** on bad values, so we can catch them.

# COMMAND ----------

CITY_CODES = {"lhr": "Lahore", "khi": "Karachi", "isb": "Islamabad",
              "rwp": "Rawalpindi", "fsd": "Faisalabad", "pew": "Peshawar"}
EMAIL_RE = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"


def parse_date(col_name):
    """Try each date format seen in the source; NULL if none fit."""
    return F.expr(f"""coalesce(
        to_date(try_to_timestamp({col_name}, 'yyyy-MM-dd')),
        to_date(try_to_timestamp({col_name}, 'dd/MM/yyyy')),
        to_date(try_to_timestamp({col_name}, 'MMM dd yyyy')))""")


def clean_city(col):
    """'  lahore ' / 'LHR' / ' LAHORE' -> 'Lahore'."""
    trimmed = F.trim(col)
    result = F.initcap(trimmed)
    for code, city in CITY_CODES.items():
        result = F.when(F.lower(trimmed) == code, city).otherwise(result)
    return result


def clean_email(col):
    """Lower-case and trim; NULL if it isn't a valid email."""
    e = F.lower(F.trim(col))
    return F.when(e.rlike(EMAIL_RE), e)


def clean_size(col):
    """Clothes -> S/M/L/XL, shoes -> '41' etc. Anything else -> NULL."""
    s = F.upper(F.trim(col))
    return (
        F.when(s.isin("S", "SMALL", "SM"), "S")
         .when(s.isin("M", "MEDIUM", "MED"), "M")
         .when(s.isin("L", "LARGE", "LG"), "L")
         .when(s.isin("XL", "EXTRA LARGE", "X-LARGE"), "XL")
         .when(s.rlike(r"^(EU )?[0-9]{2}$"), F.regexp_extract(s, r"([0-9]{2})", 1))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🥈 SILVER · Customers
# MAGIC Two different problems:
# MAGIC 1. **Exact duplicate rows** (the export ran twice) → drop them
# MAGIC 2. **Several versions** of the same customer (they moved city; newer `updated_at`) → keep them all in `customers_history` for SCD 2, and keep only the **latest** in `customers`

# COMMAND ----------

CUSTOMER_COLS = ["customer_id", "name", "email", "city", "signup_date", "updated_at"]

customers_history = (
    spark.table("workspace.bronze.customers")
    .dropDuplicates(CUSTOMER_COLS)                          # only business columns, not _ingested_at
    .select(
        F.trim("customer_id").alias("customer_id"),
        F.trim("name").alias("name"),
        clean_email(F.col("email")).alias("email"),
        clean_city(F.col("city")).alias("city"),
        parse_date("signup_date").alias("signup_date"),
        F.expr("try_to_timestamp(updated_at, 'yyyy-MM-dd HH:mm:ss')").alias("updated_at"),
    )
    .dropDuplicates()                                       # rows that became identical after cleaning
)
(customers_history.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
   .saveAsTable("workspace.silver.customers_history"))
expect("silver.customers_history", rows("silver.customers_history"))

display(spark.sql("""
    SELECT customer_id, name, city, updated_at
    FROM workspace.silver.customers_history
    WHERE customer_id IN (SELECT customer_id FROM workspace.silver.customers_history
                          GROUP BY customer_id HAVING COUNT(*) > 1)
    ORDER BY customer_id, updated_at
    LIMIT 10
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Latest version per customer, loaded with `MERGE` (an idempotent upsert)
# MAGIC `ROW_NUMBER() ... ORDER BY updated_at DESC` = the dedup pattern from Lesson 2.1, P4.
# MAGIC The `MERGE` only updates a row when the incoming version is **newer**, so **run this cell twice: the second run changes 0 rows.**

# COMMAND ----------

latest_first = Window.partitionBy("customer_id").orderBy(F.desc("updated_at"))
customers_current = (
    customers_history
    .withColumn("rn", F.row_number().over(latest_first))
    .filter(F.col("rn") == 1)
    .drop("rn")
)
customers_current.createOrReplaceTempView("customer_updates")

spark.sql("""
    CREATE TABLE IF NOT EXISTS workspace.silver.customers (
        customer_id STRING, name STRING, email STRING, city STRING,
        signup_date DATE, updated_at TIMESTAMP)
""")

display(spark.sql("""
    MERGE INTO workspace.silver.customers AS t
    USING customer_updates AS s
       ON t.customer_id = s.customer_id
    WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
"""))
expect("silver.customers", rows("silver.customers"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🥈 SILVER · Orders, with a quarantine
# MAGIC **Golden rule (Lesson 1.4):** a bad *row* goes to quarantine **with the reason**; the pipeline keeps going.
# MAGIC An order with an unknown `customer_id` (C9999) is **not** quarantined: its revenue is real. Gold maps it to the *Unknown customer*.

# COMMAND ----------

ORDER_COLS = ["order_id", "customer_id", "order_date", "status", "payment_method"]

orders_flagged = (
    spark.table("workspace.bronze.orders")
    .dropDuplicates(ORDER_COLS)
    .select(
        F.expr("try_cast(order_id AS INT)").alias("order_id"),
        F.trim("customer_id").alias("customer_id"),
        parse_date("order_date").alias("order_date"),
        F.lower(F.trim("status")).alias("status"),
        F.lower(F.trim("payment_method")).alias("payment_method"),
        F.col("order_date").alias("_raw_order_date"),
    )
    .withColumn(
        "_quarantine_reason",
        F.when(F.col("customer_id").isNull() | (F.col("customer_id") == ""), "missing customer_id")
         .when(F.col("order_date").isNull(), "unparseable order_date")
         .when(~F.col("status").isin(VALID_STATUSES), "unknown status"),
    )
)

orders_ok = orders_flagged.filter(F.col("_quarantine_reason").isNull()).drop("_quarantine_reason", "_raw_order_date")
orders_bad = orders_flagged.filter(F.col("_quarantine_reason").isNotNull()).withColumn("_quarantined_at", F.current_timestamp())

orders_ok.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.silver.orders")
orders_bad.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.silver.orders_quarantine")
expect("silver.orders", rows("silver.orders"))
expect("silver.orders_quarantine", rows("silver.orders_quarantine"))

dupes = spark.sql("SELECT COUNT(*) - COUNT(DISTINCT order_id) AS d FROM workspace.silver.orders").collect()[0]["d"]
print("Duplicate order_ids left in silver.orders:", dupes)
display(spark.sql("SELECT _quarantine_reason, COUNT(*) AS rows FROM workspace.silver.orders_quarantine GROUP BY 1"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🥈 SILVER · Products (from your API Bronze table) and order items

# COMMAND ----------

products_silver = (
    spark.table("workspace.bronze.products")
    .filter(F.col("category").isin(CLOTHING))
    .select(
        F.col("id").cast("int").alias("product_id"),
        F.col("title").alias("product_name"),
        "category",
        F.coalesce(F.col("brand"), F.lit("Unbranded")).alias("brand"),
        F.col("price").cast("decimal(10,2)").alias("list_price"),
        F.col("stock").cast("int").alias("stock"),
        F.col("rating").cast("double").alias("rating"),
    )
)
products_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.silver.products")
expect("silver.products", rows("silver.products"))

# COMMAND ----------

ITEM_COLS = ["order_id", "product_id", "size", "qty", "unit_price"]
known_products = spark.table("workspace.silver.products").select("product_id").withColumn("_known", F.lit(True))

items_flagged = (
    spark.table("workspace.bronze.order_items")
    .dropDuplicates(ITEM_COLS)
    .select(
        F.expr("try_cast(order_id AS INT)").alias("order_id"),
        F.expr("try_cast(product_id AS INT)").alias("product_id"),
        clean_size(F.col("size")).alias("size"),
        F.expr("try_cast(qty AS INT)").alias("qty"),
        F.expr("try_cast(regexp_replace(unit_price, '[$,]', '') AS DECIMAL(10,2))").alias("unit_price"),
        F.col("unit_price").alias("_raw_unit_price"),
    )
    .join(known_products, "product_id", "left")
    .withColumn(
        "_quarantine_reason",
        F.when(F.col("qty").isNull() | (F.col("qty") <= 0), "invalid qty")
         .when(F.col("unit_price").isNull(), "invalid unit_price")
         .when(F.col("_known").isNull(), "unknown product_id"),
    )
    .drop("_known")
)

items_ok = items_flagged.filter(F.col("_quarantine_reason").isNull()).drop("_quarantine_reason", "_raw_unit_price")
items_bad = items_flagged.filter(F.col("_quarantine_reason").isNotNull()).withColumn("_quarantined_at", F.current_timestamp())

items_ok.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.silver.order_items")
items_bad.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.silver.order_items_quarantine")
expect("silver.order_items", rows("silver.order_items"))
expect("silver.order_items_quarantine", rows("silver.order_items_quarantine"))
display(spark.sql("SELECT _quarantine_reason, COUNT(*) AS rows FROM workspace.silver.order_items_quarantine GROUP BY 1"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⚠️ Why we deduplicated orders BEFORE joining (fan-out, Lesson 1.5)
# MAGIC Join order items to the **raw** orders (15 duplicate rows) and every line of a duplicated order is counted twice.

# COMMAND ----------

valid_order_ids = spark.table("workspace.silver.orders").select("order_id")
raw_order_ids = spark.table("workspace.bronze.orders").select(F.expr("try_cast(order_id AS INT)").alias("order_id"))
items = spark.table("workspace.silver.order_items")

wrong = (items.join(raw_order_ids, "order_id").join(valid_order_ids, "order_id", "left_semi")
              .agg(F.sum(F.col("qty") * F.col("unit_price")).alias("revenue")).collect()[0]["revenue"])
right = (items.join(valid_order_ids, "order_id")
              .agg(F.sum(F.col("qty") * F.col("unit_price")).alias("revenue")).collect()[0]["revenue"])
print(f"Revenue joining RAW orders:     {wrong:>12,.2f}   ❌ inflated")
print(f"Revenue joining SILVER orders:  {right:>12,.2f}   ✅")
print(f"Overstated by:                  {wrong - right:>12,.2f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🥇 GOLD · Dimensions
# MAGIC `dim_customer` is **SCD Type 2**, built straight from `customers_history` with `LEAD()`:
# MAGIC each version is valid until the day before the next one starts. The first version is valid "since forever" (1900-01-01),
# MAGIC so orders placed before a customer's first recorded change still find a match.

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.gold.dim_customer AS
WITH versions AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at) AS version_no,
           LEAD(updated_at) OVER (PARTITION BY customer_id ORDER BY updated_at) AS next_change
    FROM workspace.silver.customers_history
)
SELECT CAST(ROW_NUMBER() OVER (ORDER BY customer_id, updated_at) AS BIGINT) AS customer_key,
       customer_id, name, email,
       COALESCE(city, 'Unknown') AS city,
       signup_date,
       CASE WHEN version_no = 1 THEN DATE'1900-01-01' ELSE CAST(updated_at AS DATE) END AS valid_from,
       COALESCE(DATE_SUB(CAST(next_change AS DATE), 1), DATE'9999-12-31')                AS valid_to,
       next_change IS NULL AS is_current
FROM versions
UNION ALL
SELECT CAST(-1 AS BIGINT), 'UNKNOWN', 'Unknown customer', NULL, 'Unknown', NULL,
       DATE'1900-01-01', DATE'9999-12-31', TRUE
""")
expect("gold.dim_customer", rows("gold.dim_customer"))

display(spark.sql("""
    SELECT customer_key, customer_id, name, city, valid_from, valid_to, is_current
    FROM workspace.gold.dim_customer
    WHERE customer_id IN (SELECT customer_id FROM workspace.gold.dim_customer GROUP BY 1 HAVING COUNT(*) > 1)
    ORDER BY customer_id, valid_from
    LIMIT 10
"""))

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.gold.dim_product AS
SELECT CAST(ROW_NUMBER() OVER (ORDER BY product_id) AS BIGINT) AS product_key,
       product_id, product_name, category,
       CASE WHEN category LIKE 'mens-%' THEN 'Men' ELSE 'Women' END AS department,
       brand, list_price
FROM workspace.silver.products
""")

spark.sql("""
CREATE OR REPLACE TABLE workspace.gold.dim_date AS
SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
       d                        AS full_date,
       year(d)                  AS year,
       quarter(d)               AS quarter,
       month(d)                 AS month,
       date_format(d, 'MMMM')   AS month_name,
       date_format(d, 'EEEE')   AS day_name,
       dayofweek(d) IN (1, 7)   AS is_weekend      -- Spark: Sunday = 1, Saturday = 7
FROM (SELECT explode(sequence(DATE'2026-01-01', DATE'2026-12-31', INTERVAL 1 DAY)) AS d)
""")
expect("gold.dim_product", rows("gold.dim_product"))
expect("gold.dim_date", rows("gold.dim_date"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🥇 GOLD · fact_sales (grain: one row per order line)
# MAGIC The customer join is the **SCD 2 join**: match the version that was valid **on the order date**.

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.gold.fact_sales AS
SELECT i.order_id,
       CAST(date_format(o.order_date, 'yyyyMMdd') AS INT) AS date_key,
       COALESCE(c.customer_key, -1)                      AS customer_key,
       p.product_key,
       o.status          AS order_status,
       o.payment_method,
       i.size,
       i.qty             AS quantity,
       i.unit_price,
       CAST(i.qty * i.unit_price AS DECIMAL(12,2))                 AS gross_amount,
       CAST(i.qty * (p.list_price - i.unit_price) AS DECIMAL(12,2)) AS discount_amount
FROM workspace.silver.order_items i
JOIN workspace.silver.orders o       ON o.order_id = i.order_id
JOIN workspace.gold.dim_product p    ON p.product_id = i.product_id
LEFT JOIN workspace.gold.dim_customer c
       ON c.customer_id = o.customer_id
      AND o.order_date BETWEEN c.valid_from AND c.valid_to
""")
expect("gold.fact_sales", rows("gold.fact_sales"))
expect("gold.revenue", spark.sql("SELECT SUM(gross_amount) AS r FROM workspace.gold.fact_sales").collect()[0]["r"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Data quality gate: fail loudly if Gold is wrong
# MAGIC If any check fails, this cell **raises an error**. When scheduled (Day 4), that marks the job **failed** and alerts someone,
# MAGIC instead of publishing wrong numbers to a dashboard.

# COMMAND ----------

def scalar(sql):
    return spark.sql(sql).collect()[0][0]

checks = {
    "fact rows = valid lines of valid orders":
        scalar("SELECT COUNT(*) FROM workspace.gold.fact_sales")
        == scalar("""SELECT COUNT(*) FROM workspace.silver.order_items i
                     JOIN workspace.silver.orders o ON o.order_id = i.order_id"""),
    "fact revenue reconciles with silver":
        scalar("SELECT SUM(gross_amount) FROM workspace.gold.fact_sales")
        == scalar("""SELECT CAST(SUM(i.qty * i.unit_price) AS DECIMAL(12,2)) FROM workspace.silver.order_items i
                     JOIN workspace.silver.orders o ON o.order_id = i.order_id"""),
    "no NULL keys in fact":
        scalar("""SELECT COUNT(*) FROM workspace.gold.fact_sales
                  WHERE date_key IS NULL OR customer_key IS NULL OR product_key IS NULL""") == 0,
    "fact grain is unique (order_id, product_key)":
        scalar("""SELECT COUNT(*) FROM (SELECT order_id, product_key FROM workspace.gold.fact_sales
                  GROUP BY 1, 2 HAVING COUNT(*) > 1)""") == 0,
    "every fact date exists in dim_date":
        scalar("""SELECT COUNT(*) FROM workspace.gold.fact_sales f
                  LEFT ANTI JOIN workspace.gold.dim_date d ON d.date_key = f.date_key""") == 0,
    "exactly one current version per customer":
        scalar("""SELECT COUNT(*) FROM (SELECT customer_id FROM workspace.gold.dim_customer
                  GROUP BY 1 HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1)""") == 0,
    "amounts are positive":
        scalar("SELECT COUNT(*) FROM workspace.gold.fact_sales WHERE gross_amount <= 0") == 0,
}

for name, passed in checks.items():
    print(("✅ PASS  " if passed else "❌ FAIL  ") + name)

unknown_rows = scalar("SELECT COUNT(*) FROM workspace.gold.fact_sales WHERE customer_key = -1")
old_version_rows = scalar("""SELECT COUNT(*) FROM workspace.gold.fact_sales f
                             JOIN workspace.gold.dim_customer c USING (customer_key) WHERE NOT c.is_current""")
print(f"\nℹ️  {unknown_rows} fact rows point to the Unknown customer (orphan customer_id C9999)")
print(f"ℹ️  {old_version_rows} fact rows use an OLD customer version (SCD 2 keeping history correct)")

failed = [n for n, ok in checks.items() if not ok]
if failed:
    raise Exception(f"Data quality gate failed: {failed}")
print("\n🎉 Gold layer passed every check.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🥇 GOLD · Business views: the questions from the project brief
# MAGIC Views store the **query**, not a copy of the data, so they're always up to date with the tables underneath.

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE VIEW workspace.gold.v_monthly_revenue AS
SELECT d.year, d.month, d.month_name,
       COUNT(DISTINCT f.order_id)     AS orders,
       ROUND(SUM(f.gross_amount), 2)  AS revenue
FROM workspace.gold.fact_sales f
JOIN workspace.gold.dim_date d ON d.date_key = f.date_key
WHERE f.order_status = 'delivered'
GROUP BY d.year, d.month, d.month_name
""")

spark.sql("""
CREATE OR REPLACE VIEW workspace.gold.v_revenue_by_category_city AS
SELECT p.department, p.category, c.city,
       ROUND(SUM(f.gross_amount), 2) AS revenue,
       SUM(f.quantity)               AS units
FROM workspace.gold.fact_sales f
JOIN workspace.gold.dim_product p  ON p.product_key = f.product_key
JOIN workspace.gold.dim_customer c ON c.customer_key = f.customer_key
WHERE f.order_status = 'delivered'
GROUP BY p.department, p.category, c.city
""")

spark.sql("""
CREATE OR REPLACE VIEW workspace.gold.v_product_performance AS
SELECT p.product_name, p.category, p.brand,
       SUM(f.quantity)                                                        AS units_sold,
       ROUND(SUM(f.gross_amount), 2)                                          AS revenue,
       ROUND(100.0 * SUM(CASE WHEN f.order_status = 'returned' THEN f.quantity ELSE 0 END)
                   / SUM(f.quantity), 1)                                      AS return_rate_pct
FROM workspace.gold.fact_sales f
JOIN workspace.gold.dim_product p ON p.product_key = f.product_key
GROUP BY p.product_name, p.category, p.brand
""")
print("Views created: v_monthly_revenue, v_revenue_by_category_city, v_product_performance")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Monthly delivered revenue. (Is November really down? Remember Lesson 2.1: the month isn't over.)
# MAGIC SELECT * FROM workspace.gold.v_monthly_revenue ORDER BY year, month

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Top 10 products by revenue, with return rate
# MAGIC SELECT * FROM workspace.gold.v_product_performance ORDER BY revenue DESC LIMIT 10

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Revenue by city (delivered orders)
# MAGIC SELECT city, ROUND(SUM(revenue), 2) AS revenue
# MAGIC FROM workspace.gold.v_revenue_by_category_city
# MAGIC GROUP BY city ORDER BY revenue DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Repeat-customer rate (known customers only)
# MAGIC SELECT COUNT(*) AS customers,
# MAGIC        SUM(CASE WHEN orders >= 2 THEN 1 ELSE 0 END) AS repeat_customers,
# MAGIC        ROUND(100.0 * SUM(CASE WHEN orders >= 2 THEN 1 ELSE 0 END) / COUNT(*), 1) AS repeat_pct
# MAGIC FROM (
# MAGIC   SELECT c.customer_id, COUNT(DISTINCT f.order_id) AS orders
# MAGIC   FROM workspace.gold.fact_sales f
# MAGIC   JOIN workspace.gold.dim_customer c ON c.customer_key = f.customer_key
# MAGIC   WHERE c.customer_key <> -1
# MAGIC   GROUP BY c.customer_id
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🎉 Pipeline complete
# MAGIC **Catalog → workspace** now holds your whole lakehouse:
# MAGIC - `bronze`: products, customers, orders, order_items (raw)
# MAGIC - `silver`: customers_history, customers, orders, order_items, products + 2 quarantine tables
# MAGIC - `gold`: dim_customer (SCD 2), dim_product, dim_date, fact_sales + 3 views
# MAGIC
# MAGIC Re-run the whole notebook: every table is overwritten or merged, so the results are identical (**idempotent**).
# MAGIC On Day 4 you'll schedule notebooks 01 + 02 as a daily **Databricks Job**.
