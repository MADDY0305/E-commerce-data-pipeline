# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Spark basics on your Bronze products
# MAGIC **Lesson 3.1** · Run each cell with **Shift + Enter**, top to bottom. Read the comment at the top of each cell first.
# MAGIC
# MAGIC Before you start: top right, click **Connect** and choose **Serverless**.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 · Create the medallion schemas and a landing volume
# MAGIC Unity Catalog names everything as **catalog.schema.table**. Free Edition gives you the catalog `workspace`.
# MAGIC A **volume** is a governed folder for raw files (our "data lake" landing zone).

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.gold")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.bronze.landing")
print("Schemas bronze / silver / gold and volume bronze.landing are ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 · Upload your 4 files (do this by hand, once)
# MAGIC 1. Left sidebar → **Catalog** → `workspace` → `bronze` → **Volumes** → `landing`
# MAGIC 2. Click **Upload to this volume** and upload these 4 files from your laptop:
# MAGIC    - `Capstone_Project\data\bronze\products\ingest_date=2026-11-25\products.json`
# MAGIC    - `Capstone_Project\data\source\customers.csv`
# MAGIC    - `Capstone_Project\data\source\orders.csv`
# MAGIC    - `Capstone_Project\data\source\order_items.csv`
# MAGIC 3. Come back here and run the next cell. You should see all 4 files listed.

# COMMAND ----------

LANDING = "/Volumes/workspace/bronze/landing"
display(dbutils.fs.ls(LANDING))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 · Read the raw JSON
# MAGIC Your file is **one** JSON object spread over many lines, so we need `multiLine`.
# MAGIC Look at the schema Spark infers: `products` is an **array of structs** (nested data).

# COMMAND ----------

raw = (
    spark.read
    .option("multiLine", True)
    .json(f"{LANDING}/products.json")
)
raw.printSchema()
display(raw.select("source", "ingested_at", "record_count"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 · Flatten it: one row per product
# MAGIC `explode` turns one row holding an array of 194 products into 194 rows.
# MAGIC `"p.*"` then spreads each struct's fields into columns.

# COMMAND ----------

from pyspark.sql import functions as F

products = (
    raw
    .select(F.explode("products").alias("p"), "ingested_at")
    .select("p.*", F.col("ingested_at").alias("_ingested_at"))
)
print("Rows:", products.count())          # count() is an ACTION: Spark actually runs now
display(products.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 · Transformations are LAZY
# MAGIC This cell finishes **instantly**: Spark only *records the plan*. Nothing is read or computed yet.

# COMMAND ----------

CLOTHING = ["mens-shirts", "mens-shoes", "tops", "womens-dresses", "womens-shoes"]

clothing = (
    products
    .filter(F.col("category").isin(CLOTHING))
    .withColumn("department", F.when(F.col("category").startswith("mens-"), "Men").otherwise("Women"))
    .withColumn(
        "price_band",
        F.when(F.col("price") >= 100, "premium")
         .when(F.col("price") >= 40, "mid")
         .otherwise("budget"),
    )
    .withColumn("review_count", F.size("reviews"))
    .select(
        "id", "title", "category", "department", "brand", "price", "price_band",
        "stock", "rating", "review_count",
        F.col("dimensions.width").alias("width"),      # reaching inside a nested struct
    )
)
print("Nothing has run yet. That was just a plan.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6 · Look at the plan, then trigger it with an action
# MAGIC `explain()` prints the **physical plan** Spark's optimizer built. Read it bottom-up: scan → filter → project.
# MAGIC `display()` is an **action**, so now the job really runs.

# COMMAND ----------

clothing.explain()
display(clothing)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7 · groupBy = a WIDE transformation (needs a shuffle)
# MAGIC Rows for the same category may sit on different machines, so Spark must **move data across the network** to group them.
# MAGIC In the plan below, look for **Exchange hashpartitioning**: that's the shuffle.

# COMMAND ----------

summary = (
    clothing
    .groupBy("department", "category")
    .agg(
        F.count("*").alias("products"),
        F.round(F.avg("price"), 2).alias("avg_price"),
        F.sum("stock").alias("units_in_stock"),
        F.round(F.avg("rating"), 2).alias("avg_rating"),
    )
    .orderBy("department", F.desc("avg_price"))
)
summary.explain()
display(summary)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8 · Same thing in Spark SQL
# MAGIC DataFrame code and SQL compile to the **same plan** on the same engine. Use whichever is clearer.

# COMMAND ----------

clothing.createOrReplaceTempView("clothing_v")

display(spark.sql("""
    SELECT department,
           COUNT(*)             AS products,
           ROUND(AVG(price), 2) AS avg_price
    FROM clothing_v
    GROUP BY department
    ORDER BY department
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 9 · Window functions in PySpark (Lesson 2.1, Spark edition)
# MAGIC Most expensive product per category: `DENSE_RANK() OVER (PARTITION BY category ORDER BY price DESC)`.

# COMMAND ----------

from pyspark.sql.window import Window

w = Window.partitionBy("category").orderBy(F.desc("price"))

display(
    clothing
    .withColumn("rank_in_category", F.dense_rank().over(w))
    .filter(F.col("rank_in_category") == 1)
    .select("category", "title", "price", "rank_in_category")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 10 · Explode a nested array: one row per review

# COMMAND ----------

reviews = (
    products
    .filter(F.col("category").isin(CLOTHING))
    .select("id", "title", "category", F.explode("reviews").alias("r"))
    .select(
        "id", "title", "category",
        F.col("r.rating").alias("review_rating"),
        F.col("r.reviewerName").alias("reviewer"),
        F.col("r.comment").alias("comment"),
    )
)
print("Review rows:", reviews.count())
display(reviews.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 11 · Save Bronze as a Delta table
# MAGIC Bronze = **all 194 products, unchanged**, plus metadata columns starting with `_`.
# MAGIC `mode("overwrite")` makes it idempotent: run this cell twice and you still have 194 rows.

# COMMAND ----------

bronze_products = products.withColumn("_source_file", F.lit(f"{LANDING}/products.json"))

(
    bronze_products.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.bronze.products")
)
display(spark.sql("SELECT COUNT(*) AS rows FROM workspace.bronze.products"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 12 · Delta's superpower: history and time travel
# MAGIC Every write creates a new **version**. Run Step 11 again, then this cell: you'll see version 0 and version 1.

# COMMAND ----------

display(spark.sql("DESCRIBE HISTORY workspace.bronze.products"))

# COMMAND ----------

display(spark.sql("SELECT COUNT(*) AS rows_in_version_0 FROM workspace.bronze.products VERSION AS OF 0"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Done
# MAGIC In the left sidebar go to **Catalog → workspace → bronze**: your `products` table is there, with its schema, sample data and history.
# MAGIC
# MAGIC **Optional challenges**
# MAGIC 1. Average `review_rating` per category, using the `reviews` DataFrame from Step 10.
# MAGIC 2. Products with `stock < 20`: which ones would the inventory team need to restock?
# MAGIC 3. Rewrite Step 9 in a `%sql` cell using `QUALIFY`.
