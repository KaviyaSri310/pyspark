from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import os

def local(path):
    return "file://" + os.path.join(os.path.abspath("."), path)

spark = (SparkSession.builder
         .appName("Day1_Ecommerce_ELT")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())

spark.sparkContext.setLogLevel("WARN")

# ─────────────────────────────────────────
# EXTRACT
# ─────────────────────────────────────────
orders      = spark.read.csv(local("data/raw/olist_orders_dataset.csv"),         header=True, inferSchema=True)
order_items = spark.read.csv(local("data/raw/olist_order_items_dataset.csv"),    header=True, inferSchema=True)
products    = spark.read.csv(local("data/raw/olist_products_dataset.csv"),       header=True, inferSchema=True)
sellers     = spark.read.csv(local("data/raw/olist_sellers_dataset.csv"),        header=True, inferSchema=True)
customers   = spark.read.csv(local("data/raw/olist_customers_dataset.csv"),      header=True, inferSchema=True)
cat_trans   = spark.read.csv(local("data/raw/product_category_name_translation.csv"), header=True, inferSchema=True)

# ─────────────────────────────────────────
# LOAD — raw zone (preserve original)
# ─────────────────────────────────────────
orders.write.mode("overwrite").parquet(local("output/raw/orders"))
order_items.write.mode("overwrite").parquet(local("output/raw/order_items"))

# ─────────────────────────────────────────
# TRANSFORM — Rule: filter → select → join
# Never join on the full wide table
# ─────────────────────────────────────────

# ── step 1: filter early on orders (only delivered)
orders_clean = (orders
    .filter(F.col("order_status") == "delivered")
    .filter(F.col("order_delivered_customer_date").isNotNull())
    .select(
        "order_id",
        "customer_id",
        "order_purchase_timestamp",
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    )
)

# ── step 2: filter + select on items (no null prices)
items_clean = (order_items
    .filter(F.col("price") > 0)
    .select("order_id", "product_id", "seller_id", "price", "freight_value")
)

# ── step 3: filter + select small lookup tables
products_small = (products
    .filter(F.col("product_category_name").isNotNull())
    .select("product_id", "product_category_name")
)

# broadcast: cat_trans is tiny (~70 rows) — never shuffle it
cat_small = cat_trans.select("product_category_name", "product_category_name_english")

sellers_small = sellers.select("seller_id", "seller_state")

# ── step 4: join — small tables broadcast, large tables last
# items → products (broadcast products_small)
items_with_cat = items_clean.join(
    F.broadcast(products_small), on="product_id", how="left"
)

# join category translation (broadcast — tiny table)
items_with_cat = items_with_cat.join(
    F.broadcast(cat_small), on="product_category_name", how="left"
)

# join sellers (broadcast sellers_small — ~3k rows)
items_enriched = items_with_cat.join(
    F.broadcast(sellers_small), on="seller_id", how="left"
)

# join orders last (largest table)
full = items_enriched.join(orders_clean, on="order_id", how="inner")

# cache — reused across all 4 insights
full.cache()

# ─────────────────────────────────────────
# INSIGHT 1 — Top selling categories by revenue
# ─────────────────────────────────────────
top_categories = (full
    .groupBy("product_category_name_english")
    .agg(
        F.count("order_id").alias("total_orders"),
        F.round(F.sum("price"), 2).alias("total_revenue"),
        F.round(F.avg("price"), 2).alias("avg_order_value"),
        F.round(F.sum("freight_value"), 2).alias("total_freight")
    )
    .orderBy(F.col("total_revenue").desc())
)

top_categories.write.mode("overwrite").parquet(local("output/insights/top_selling_categories"))
print("\n── Top 10 Categories by Revenue ──")
top_categories.show(10, truncate=False)

# ─────────────────────────────────────────
# INSIGHT 2 — Monthly revenue trend
# ─────────────────────────────────────────
monthly_revenue = (full
    .withColumn("year_month", F.date_format("order_purchase_timestamp", "yyyy-MM"))
    .groupBy("year_month")
    .agg(
        F.count("order_id").alias("order_count"),
        F.round(F.sum("price"), 2).alias("revenue"),
        F.countDistinct("customer_id").alias("unique_customers")
    )
    .orderBy("year_month")
)

# add month-over-month growth using window function
w = Window.orderBy("year_month")
monthly_revenue = monthly_revenue.withColumn(
    "mom_growth_pct",
    F.round(
        (F.col("revenue") - F.lag("revenue", 1).over(w))
        / F.lag("revenue", 1).over(w) * 100, 1
    )
)

monthly_revenue.write.mode("overwrite").parquet(local("output/insights/monthly_revenue"))
print("\n── Monthly Revenue with MoM Growth ──")
monthly_revenue.show(20)

# ─────────────────────────────────────────
# INSIGHT 3 — Seller performance ranking
# ─────────────────────────────────────────
seller_perf = (full
    .groupBy("seller_id", "seller_state")
    .agg(
        F.count("order_id").alias("orders_fulfilled"),
        F.round(F.sum("price"), 2).alias("gmv"),
        F.round(F.avg("price"), 2).alias("avg_ticket"),
        F.countDistinct("product_category_name_english").alias("categories_sold")
    )
)

# rank sellers within each state
w_state = Window.partitionBy("seller_state").orderBy(F.col("gmv").desc())
seller_perf = seller_perf.withColumn("rank_in_state", F.rank().over(w_state))

seller_perf.write.mode("overwrite").parquet(local("output/insights/seller_performance"))
print("\n── Top 3 Sellers per State ──")
seller_perf.filter(F.col("rank_in_state") <= 3).show(20, truncate=False)

# ─────────────────────────────────────────
# INSIGHT 4 — Delivery delay analysis
# ─────────────────────────────────────────
delivery = (full
    .withColumn("actual_delivery",   F.to_timestamp("order_delivered_customer_date"))
    .withColumn("estimated_delivery", F.to_timestamp("order_estimated_delivery_date"))
    .withColumn("delay_days",
        F.round(
            (F.unix_timestamp("actual_delivery") - F.unix_timestamp("estimated_delivery"))
            / 86400, 1
        )
    )
    .groupBy("seller_state")
    .agg(
        F.count("order_id").alias("total_orders"),
        F.round(F.avg("delay_days"), 1).alias("avg_delay_days"),
        F.sum(F.when(F.col("delay_days") > 0, 1).otherwise(0)).alias("late_deliveries"),
        F.sum(F.when(F.col("delay_days") <= 0, 1).otherwise(0)).alias("on_time_deliveries")
    )
    .withColumn("on_time_pct",
        F.round(F.col("on_time_deliveries") / F.col("total_orders") * 100, 1)
    )
    .orderBy(F.col("avg_delay_days").desc())
)

delivery.write.mode("overwrite").parquet(local("output/insights/delivery_delay_analysis"))
print("\n── Delivery Performance by Seller State ──")
delivery.show(30)

spark.stop()