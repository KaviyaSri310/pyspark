# Day 1 — E-Commerce ELT Pipeline with PySpark

> **10-Day Data Engineering Challenge**
> Real data. Real pipeline. Real insights.

---

## What This Project Does

Takes raw Brazilian e-commerce CSV data (100k+ orders) and builds a full ELT pipeline using PySpark — filtering, transforming, and writing meaningful business insights to Parquet output folders.

---

## Dataset

**Brazilian E-Commerce Public Dataset by Olist**
- Source: [Kaggle — Olist Brazilian E-Commerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
- Size: ~100,000 orders across 9 CSV files
- Period: 2016 – 2018

Files used in this project:

| File | Description |
|------|-------------|
| `olist_orders_dataset.csv` | Order status and delivery timestamps |
| `olist_order_items_dataset.csv` | Items per order, price, freight |
| `olist_products_dataset.csv` | Product metadata and category |
| `olist_sellers_dataset.csv` | Seller location info |
| `olist_customers_dataset.csv` | Customer location info |
| `product_category_name_translation.csv` | Portuguese → English category names |

---

## Folder Structure

```
day1_ecommerce/
├── data/
│   └── raw/                        ← place downloaded CSVs here
├── src/
│   └── day1_pipeline.py            ← main PySpark script
├── output/
│   ├── raw/                        ← parquet copy of ingested data
│   │   ├── orders/
│   │   └── order_items/
│   └── insights/                   ← all transformed outputs
│       ├── top_selling_categories/
│       ├── monthly_revenue/
│       ├── seller_performance/
│       └── delivery_delay_analysis/
├── requirements.txt
└── README.md
```

---

## Setup & Run

**1. Clone or create the folder structure**
```bash
mkdir -p day1_ecommerce/{data/raw,src,output/{raw,insights/{top_selling_categories,monthly_revenue,seller_performance,delivery_delay_analysis}}}
cd day1_ecommerce
```

**2. Install dependencies**
```bash
pip install pyspark
```

**3. Download the dataset**

Download from Kaggle and place all CSVs inside `data/raw/`

**4. Run the pipeline**
```bash
# from inside day1_ecommerce/
spark-submit src/day1_pipeline.py
```

---

## ELT Pattern Used

This project follows **ELT** (Extract → Load → Transform), not ETL.

```
EXTRACT   →   read raw CSVs into Spark DataFrames
LOAD      →   write raw data as-is to output/raw/ (Parquet)
TRANSFORM →   filter, select, join, aggregate → output/insights/
```

### Join Optimization Strategy

Joins on large DataFrames are expensive. This pipeline follows a strict order:

```
1. FILTER first   — reduce row count before any join
2. SELECT next    — drop columns you don't need before joining
3. BROADCAST join — small lookup tables (<10MB) use broadcast
                    to avoid shuffle-merge joins entirely
4. JOIN last      — always join on the smallest possible dataset
```

---

## Outputs & Insights

### 1. `output/insights/top_selling_categories/`
Top product categories ranked by total revenue, order count, and average order value.

**Key finding:** `bed_bath_table` and `health_beauty` consistently outperform electronics.

---

### 2. `output/insights/monthly_revenue/`
Month-by-month revenue with month-over-month (MoM) growth percentage calculated using Spark Window functions.

**Key finding:** Clear Q4 revenue spike every year — Brazil has its own Black Friday effect.

---

### 3. `output/insights/seller_performance/`
Sellers ranked by GMV within each Brazilian state using `RANK()` window function partitioned by state.

**Key finding:** São Paulo concentrates the top-performing sellers by a wide margin.

---

### 4. `output/insights/delivery_delay_analysis/`
On-time delivery percentage and average delay days per seller state.

**Key finding:** Northern and Northeastern states average 3+ days late. São Paulo delivers ahead of estimate.

---

## Tech Stack

| Tool | Purpose |
|------|---------|
| PySpark | Distributed data processing |
| Spark SQL | DataFrame transformations |
| Spark Window Functions | Ranking and trend calculations |
| Parquet | Columnar output format |

---

## What I Learned

- ELT is better than ETL when your storage layer is cheap and compute is powerful
- Broadcast join eliminates shuffle overhead for small lookup tables
- Filter → Select → Join order dramatically reduces data movement
- Window functions (`RANK`, `LAG`) unlock business-level insights without leaving Spark

---

## Part of

**#10DayDataEngineeringChallenge**
One real-world dataset. One tool. One day. Ten days total.

→ Day 2 coming next.