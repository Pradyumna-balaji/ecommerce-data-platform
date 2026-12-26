"""
PySpark ETL Job - E-Commerce Data Platform
Extracts raw CSVs, applies transformations & data quality checks,
then loads into PostgreSQL staging + curated layers.
"""

import os
from datetime import datetime
import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

# -------------------------------------------------
# Config
# -------------------------------------------------
RAW_PATH = os.getenv("RAW_DATA_PATH", "data/raw")
PROCESSED_PATH = os.getenv("PROCESSED_DATA_PATH", "data/processed")
JDBC_URL = os.getenv(
    "JDBC_URL",
    "jdbc:postgresql://localhost:5432/ecommerce_dw"
)
JDBC_USER = os.getenv("POSTGRES_USER", "ecommerce")
JDBC_PASSWORD = os.getenv("POSTGRES_PASSWORD", "ecommerce123")

def create_spark_session(app_name: str = "EcommerceETL") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "2g")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0")
        .getOrCreate()
    )

def read_csv(spark: SparkSession, path: str, schema=None):
    reader = spark.read.option("header", True).option("inferSchema", True)
    if schema:
        reader = reader.schema(schema)
    return reader.csv(path)

# -------------------------------------------------
# Transformations
# -------------------------------------------------
def transform_customers(df):
    return (
        df
        .withColumn("full_name", F.concat_ws(" ", F.col("first_name"), F.col("last_name")))
        .withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("signup_date", F.to_date("signup_date"))
        .dropDuplicates(["customer_id"])
        .filter(F.col("customer_id").isNotNull())
    )

def transform_products(df):
    return (
        df
        .withColumn("price", F.col("price").cast("decimal(12,2)"))
        .withColumn("cost", F.col("cost").cast("decimal(12,2)"))
        .withColumn("category", F.initcap(F.trim(F.col("category"))))
        .dropDuplicates(["product_id"])
        .filter(F.col("product_id").isNotNull())
    )

def transform_orders(df):
    return (
        df
        .withColumn("order_date", F.to_timestamp("order_date"))
        .withColumn("total_amount", F.col("total_amount").cast("decimal(12,2)"))
        .withColumn("status", F.upper(F.trim(F.col("status"))))
        .dropDuplicates(["order_id"])
        .filter(F.col("order_id").isNotNull())
        .filter(F.col("customer_id").isNotNull())
    )

def transform_order_items(df):
    return (
        df
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("unit_price", F.col("unit_price").cast("decimal(12,2)"))
        .withColumn("discount", F.col("discount").cast("decimal(12,2)"))
        .withColumn("net_amount", 
                    F.col("quantity") * F.col("unit_price") - F.coalesce(F.col("discount"), F.lit(0)))
        .dropDuplicates(["order_item_id"])
        .filter(F.col("order_item_id").isNotNull())
    )

# -------------------------------------------------
# Data Quality Checks
# -------------------------------------------------
def run_data_quality(df, name: str, critical_cols: list):
    total = df.count()
    print(f"\n=== Data Quality: {name} ===")
    print(f"Total rows: {total}")

    for col in critical_cols:
        null_count = df.filter(F.col(col).isNull()).count()
        pct = (null_count / total * 100) if total > 0 else 0
        print(f"  Nulls in {col}: {null_count} ({pct:.2f}%)")
        if pct > 5:
            raise ValueError(f"Critical column {col} has >5% nulls")

    duplicates = df.groupBy(critical_cols[0]).count().filter(F.col("count") > 1).count()
    print(f"  Duplicate keys: {duplicates}")
    if duplicates > 0:
        print(f"  WARNING: Found {duplicates} duplicate keys")

    return df

# -------------------------------------------------
# Load to Postgres
# -------------------------------------------------
def write_to_postgres(df, table: str, mode: str = "overwrite"):
    (
        df.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", table)
        .option("user", JDBC_USER)
        .option("password", JDBC_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .mode(mode)
        .save()
    )
    print(f"Loaded {df.count()} rows → {table}")

def read_from_postgres(table: str):
    return (
        SparkSession.active()
        .read.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", table)
        .option("user", JDBC_USER)
        .option("password", JDBC_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .load()
    )

def truncate_curated_tables():
    with psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "ecommerce_dw"),
        user=JDBC_USER,
        password=JDBC_PASSWORD,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "TRUNCATE TABLE curated.fact_order_items, "
                "curated.fact_orders, curated.dim_customer, "
                "curated.dim_product CASCADE"
            )

# -------------------------------------------------
# Main Pipeline
# -------------------------------------------------
def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print(f"[{datetime.now()}] Starting E-Commerce ETL...")

    # 1. Extract
    customers_raw = read_csv(spark, f"{RAW_PATH}/customers.csv")
    products_raw  = read_csv(spark, f"{RAW_PATH}/products.csv")
    orders_raw    = read_csv(spark, f"{RAW_PATH}/orders.csv")
    items_raw     = read_csv(spark, f"{RAW_PATH}/order_items.csv")

    # 2. Transform + Quality
    customers = run_data_quality(transform_customers(customers_raw), "customers", ["customer_id"])
    products  = run_data_quality(transform_products(products_raw), "products", ["product_id"])
    orders    = run_data_quality(transform_orders(orders_raw), "orders", ["order_id"])
    items     = run_data_quality(transform_order_items(items_raw), "order_items", ["order_item_id"])

    # 3. Write processed Parquet (data lake style)
    customers.write.mode("overwrite").parquet(f"{PROCESSED_PATH}/customers")
    products.write.mode("overwrite").parquet(f"{PROCESSED_PATH}/products")
    orders.write.mode("overwrite").parquet(f"{PROCESSED_PATH}/orders")
    items.write.mode("overwrite").parquet(f"{PROCESSED_PATH}/order_items")

    # 4. Load Staging
    write_to_postgres(customers, "staging.customers", "overwrite")
    write_to_postgres(products,  "staging.products",  "overwrite")
    write_to_postgres(orders,    "staging.orders",    "overwrite")
    write_to_postgres(items,     "staging.order_items","overwrite")

    # 5. Build Curated Dimensions (simplified SCD Type 1)
    truncate_curated_tables()
    dim_customer = customers.select(
        "customer_id",
        F.col("full_name"),
        "email", "phone", "city", "state", "country", "signup_date"
    )
    write_to_postgres(dim_customer, "curated.dim_customer", "append")

    dim_product = products.select(
        "product_id", "product_name", "category", "subcategory", "brand",
        F.col("price").alias("current_price"),
        F.col("cost").alias("current_cost")
    )
    write_to_postgres(dim_product, "curated.dim_product", "append")

    # 6. Build fact tables after dimensions have generated surrogate keys.
    customer_keys = read_from_postgres("curated.dim_customer").select("customer_sk", "customer_id")
    product_keys = read_from_postgres("curated.dim_product").select("product_sk", "product_id")

    fact_orders = (
        orders.select(
            "order_id",
            "customer_id",
            "order_date",
            "status",
            "payment_method",
            "total_amount",
        )
        .join(customer_keys, "customer_id", "left")
        .withColumn(
            "order_date_sk",
            F.date_format("order_date", "yyyyMMdd").cast("int"),
        )
        .select(
            "order_id",
            "customer_sk",
            "order_date_sk",
            F.col("order_date").alias("order_timestamp"),
            "status",
            "payment_method",
            "total_amount",
        )
    )
    write_to_postgres(fact_orders, "curated.fact_orders", "append")

    order_keys = read_from_postgres("curated.fact_orders").select("order_sk", "order_id")
    fact_order_items = (
        items.select(
            "order_item_id",
            "order_id",
            "product_id",
            "quantity",
            "unit_price",
            "discount",
            "net_amount",
        )
        .join(order_keys, "order_id", "left")
        .join(product_keys, "product_id", "left")
        .select(
            "order_item_id",
            "order_sk",
            "product_sk",
            "quantity",
            "unit_price",
            F.col("discount").alias("discount_amount"),
            "net_amount",
        )
    )
    write_to_postgres(fact_order_items, "curated.fact_order_items", "append")

    print(f"[{datetime.now()}] ETL completed successfully.")
    spark.stop()

if __name__ == "__main__":
    main()
