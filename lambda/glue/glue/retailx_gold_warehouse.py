import sys
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

print("RETAILX GOLD WAREHOUSE JOB STARTED")

BUCKET = "retailx-data-lake-2026-divyam"
SILVER = f"s3://{BUCKET}/silver/"
GOLD = f"s3://{BUCKET}/gold/"

def read_silver(name):
    path = SILVER + name + "/"
    print("Reading:", path)
    return spark.read.parquet(path)

# =====================================================
# 1. READ SILVER DATA
# =====================================================
customers = read_silver("customers")
products = read_silver("products")
product_updates = read_silver("product_updates")
stores = read_silver("stores")
suppliers = read_silver("suppliers")
sales = read_silver("sales")
inventory = read_silver("inventory_movements")

print("Customers:", customers.count())
print("Products:", products.count())
print("Sales:", sales.count())

# =====================================================
# 2. DIM_CUSTOMER
# =====================================================
dim_customer = customers.select(
    F.col("customer_id"),
    F.col("customer_name") if "customer_name" in customers.columns else F.lit(None).alias("customer_name"),
    F.col("city") if "city" in customers.columns else F.lit(None).alias("city"),
    F.col("email") if "email" in customers.columns else F.lit(None).alias("email")
).dropDuplicates(["customer_id"])

# Add surrogate key
w_cust = Window.orderBy("customer_id")
dim_customer = dim_customer.withColumn("customer_key", F.row_number().over(w_cust))
dim_customer.write.mode("overwrite").parquet(GOLD + "dim_customer/")
print("dim_customer saved:", dim_customer.count())

# =====================================================
# 3. DIM_STORE
# =====================================================
dim_store = stores.dropDuplicates(["store_id"])
w_store = Window.orderBy("store_id")
dim_store = dim_store.withColumn("store_key", F.row_number().over(w_store))
dim_store.write.mode("overwrite").parquet(GOLD + "dim_store/")
print("dim_store saved:", dim_store.count())

# =====================================================
# 4. DIM_SUPPLIER
# =====================================================
dim_supplier = suppliers.dropDuplicates(["supplier_id"])
w_supp = Window.orderBy("supplier_id")
dim_supplier = dim_supplier.withColumn("supplier_key", F.row_number().over(w_supp))
dim_supplier.write.mode("overwrite").parquet(GOLD + "dim_supplier/")
print("dim_supplier saved:", dim_supplier.count())

# =====================================================
# 5. DIM_PRODUCT - SCD TYPE 2
# =====================================================
# Base products + Updates combined for history
# Products has current info, product_updates has change on 2026-10-16

# Prepare base product history
# Use effective_from if exists, else 2026-01-01 as start
if "effective_from" in product_updates.columns:
    updates_prepared = product_updates.select(
        F.col("product_id"),
        F.col("category") if "category" in product_updates.columns else F.lit(None).alias("category"),
        F.col("list_price") if "list_price" in product_updates.columns else F.col("unit_price") if "unit_price" in product_updates.columns else F.lit(None).alias("list_price"),
        F.expr("try_to_timestamp(effective_from)").alias("start_date")
    )
else:
    updates_prepared = product_updates.select(
        F.col("product_id"),
        F.lit(None).alias("category"),
        F.lit(None).alias("list_price"),
        F.lit("2026-10-16").cast("timestamp").alias("start_date")
    )

base_prepared = products.select(
    F.col("product_id"),
    F.col("category") if "category" in products.columns else F.lit(None).alias("category"),
    F.col("list_price") if "list_price" in products.columns else F.lit(None).alias("list_price"),
    F.lit("2026-01-01").cast("timestamp").alias("start_date")
)

# Union base + updates
all_versions = base_prepared.unionByName(updates_prepared, allowMissingColumns=True).dropDuplicates()

# Window to get end_date = next start_date - 1 day, and is_current flag
w_prod = Window.partitionBy("product_id").orderBy("start_date")
all_versions = all_versions.withColumn("next_start", F.lead("start_date").over(w_prod))
all_versions = all_versions.withColumn(
    "end_date",
    F.when(F.col("next_start").isNull(), F.lit(None).cast("timestamp"))
     .otherwise(F.date_sub(F.col("next_start"), 1))
)
all_versions = all_versions.withColumn(
    "is_current",
    F.when(F.col("next_start").isNull(), F.lit(True)).otherwise(F.lit(False))
).drop("next_start")

# Add surrogate key
w_prod_key = Window.orderBy("product_id", "start_date")
dim_product = all_versions.withColumn("product_key", F.row_number().over(w_prod_key))
dim_product.write.mode("overwrite").parquet(GOLD + "dim_product/")
print("dim_product SCD2 saved:", dim_product.count())
dim_product.show(10)

# =====================================================
# 6. DIM_DATE - From Sales
# =====================================================
# Use transaction_timestamp from silver sales, if null use transaction_ts
if "transaction_timestamp" in sales.columns:
    date_col = F.to_date(F.col("transaction_timestamp"))
else:
    date_col = F.to_date(F.expr("try_to_timestamp(transaction_ts)"))

dim_date = sales.select(date_col.alias("full_date")).filter(F.col("full_date").isNotNull()).dropDuplicates()
dim_date = dim_date.withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int")) \
    .withColumn("year", F.year("full_date")) \
    .withColumn("month", F.month("full_date")) \
    .withColumn("day", F.dayofmonth("full_date")) \
    .withColumn("quarter", F.quarter("full_date")) \
    .withColumn("month_name", F.date_format("full_date", "MMMM"))

dim_date.write.mode("overwrite").parquet(GOLD + "dim_date/")
print("dim_date saved:", dim_date.count())

# =====================================================
# 7. FACT_SALES - Star Schema
# =====================================================
# Calculate amounts
sales_fact = sales.withColumn(
    "gross_amount", F.col("quantity") * F.col("unit_price")
).withColumn(
    "discount_pct_col",
    F.when(F.col("discount_pct").isNull(), F.lit(0)).otherwise(F.col("discount_pct"))
).withColumn(
    "discount_amount", F.col("gross_amount") * F.col("discount_pct_col")
).withColumn(
    "net_amount", F.col("gross_amount") - F.col("discount_amount")
)

# Join with dims to get keys
# Keep it simple: join on IDs to get surrogate keys
fact_sales = sales_fact.join(
    dim_customer.select("customer_id", "customer_key"), on="customer_id", how="left"
).join(
    dim_store.select("store_id", "store_key"), on="store_id", how="left"
)

# For product, join on product_id + is_current = true to get current key
dim_product_current = dim_product.filter(F.col("is_current") == True).select("product_id", "product_key")
fact_sales = fact_sales.join(dim_product_current, on="product_id", how="left")

# Date key
fact_sales = fact_sales.withColumn(
    "full_date",
    F.to_date(F.col("transaction_timestamp")) if "transaction_timestamp" in fact_sales.columns else F.to_date(F.expr("try_to_timestamp(transaction_ts)"))
).withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))

fact_sales_final = fact_sales.select(
    F.col("transaction_id"),
    F.col("date_key"),
    F.col("customer_key"),
    F.col("product_key"),
    F.col("store_key"),
    F.col("quantity"),
    F.col("unit_price"),
    F.col("discount_pct_col").alias("discount_pct"),
    F.col("gross_amount"),
    F.col("discount_amount"),
    F.col("net_amount"),
    F.col("payment_method") if "payment_method" in fact_sales.columns else F.lit(None).alias("payment_method"),
    F.col("channel") if "channel" in fact_sales.columns else F.lit(None).alias("channel")
)

fact_sales_final.write.mode("overwrite").parquet(GOLD + "fact_sales/")
print("fact_sales saved:", fact_sales_final.count())

# =====================================================
# 8. FACT_INVENTORY - For Inventory Analysis
# =====================================================
fact_inventory = inventory.select(
    F.col("movement_id") if "movement_id" in inventory.columns else F.lit(None).alias("movement_id"),
    F.col("store_id"),
    F.col("product_id"),
    F.col("quantity_change") if "quantity_change" in inventory.columns else F.col("quantity") if "quantity" in inventory.columns else F.lit(0).alias("quantity_change"),
    F.col("movement_type") if "movement_type" in inventory.columns else F.lit(None).alias("movement_type")
)
fact_inventory.write.mode("overwrite").parquet(GOLD + "fact_inventory/")
print("fact_inventory saved:", fact_inventory.count())

print("RETAILX GOLD WAREHOUSE COMPLETED")
job.commit()
