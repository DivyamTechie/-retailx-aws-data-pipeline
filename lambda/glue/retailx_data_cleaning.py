import sys
from pyspark.sql import functions as F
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

print("RETAILX DATA CLEANING JOB STARTED")

BUCKET = "retailx-data-lake-2026-divyam"
RAW = f"s3://{BUCKET}/raw/"
SILVER = f"s3://{BUCKET}/silver/"
REJECTED = f"s3://{BUCKET}/rejected/"
BATCH_ID = "20261001"

def standardize_columns(df):
    for old_name in df.columns:
        new_name = old_name.strip().lower().replace(" ", "_")
        if old_name != new_name:
            df = df.withColumnRenamed(old_name, new_name)
    return df

def add_audit_columns(df):
    return df.withColumn("batch_id", F.lit(BATCH_ID)) \
             .withColumn("ingestion_ts", F.current_timestamp())

# SAFE TIMESTAMP PARSER - THIS IS THE FIX
# try_to_timestamp returns NULL on bad dates like '31/31/2026' instead of crashing
def safe_timestamp(col_name):
    return F.coalesce(
        F.expr(f"try_to_timestamp({col_name}, 'yyyy-MM-dd HH:mm:ss')"),
        F.expr(f"try_to_timestamp({col_name}, 'yyyy-MM-dd''T''HH:mm:ss')"),
        F.expr(f"try_to_timestamp({col_name}, 'yyyy-MM-dd')"),
        F.expr(f"try_to_timestamp({col_name}, 'dd/MM/yyyy HH:mm:ss')"),
        F.expr(f"try_to_timestamp({col_name}, 'dd/MM/yyyy')"),
        F.expr(f"try_to_timestamp({col_name}, 'MM/dd/yyyy HH:mm:ss')"),
        F.expr(f"try_to_timestamp({col_name}, 'MM/dd/yyyy')"),
        F.expr(f"try_to_timestamp({col_name})")
    )

def read_csv(file_name):
    path = RAW + file_name
    print("Reading:", path)
    return spark.read.option("header", "true") \
        .option("inferSchema", "true") \
        .option("mode", "PERMISSIVE") \
        .csv(path)

datasets = {
    "customers": read_csv("customers.csv"),
    "products": read_csv("products.csv"),
    "product_updates": read_csv("products_update_20261016.csv"),
    "stores": read_csv("stores.csv"),
    "suppliers": read_csv("suppliers.csv"),
    "inventory_movements": read_csv("inventory_movements.csv"),
    "sales": read_csv("sales_*.csv"),
}

print("Reading:", RAW + "customer_activity.jsonl")
activity_raw = spark.read.option("multiLine", "false").json(RAW + "customer_activity.jsonl")
activity_raw = standardize_columns(activity_raw)

if "events" in activity_raw.columns:
    customer_activity_df = activity_raw.withColumn("event", F.explode(F.col("events"))) \
        .select(
            F.col("customer_id"),
            F.col("event.event_id").alias("event_id"),
            F.col("event.event_ts").alias("event_ts"),
            F.col("event.event_type").alias("event_type"),
            F.col("event.product_id").alias("product_id")
        )
else:
    customer_activity_df = activity_raw

datasets["customer_activity"] = customer_activity_df

primary_keys = {
    "customers": ["customer_id"],
    "products": ["product_id"],
    "product_updates": ["product_id", "effective_from"],
    "stores": ["store_id"],
    "suppliers": ["supplier_id"],
    "inventory_movements": ["movement_id"],
    "sales": ["transaction_id"],
    "customer_activity": ["event_id"]
}

def clean_dataset(name, df):
    print(f"\n================================")
    print(f"PROCESSING: {name}")
    print(f"================================")
    df = standardize_columns(df)
    before = df.count()
    df = df.dropDuplicates()
    print(f"Records before: {before}, Duplicates removed: {before - df.count()}")

    for field in df.schema.fields:
        if field.dataType.simpleString() == "string":
            df = df.withColumn(field.name, F.trim(F.col(field.name)))

    keys = primary_keys[name]
    invalid_condition = F.lit(False)
    for key in keys:
        if key in df.columns:
            invalid_condition = invalid_condition | F.col(key).isNull() | (F.trim(F.col(key).cast("string")) == "")

    rejected_df = df.filter(invalid_condition).withColumn("reject_reason", F.lit("MISSING_PRIMARY_KEY"))
    valid_df = df.filter(~invalid_condition)

    if name == "sales":
        valid_df = valid_df.withColumn(
            "customer_id_missing",
            F.col("customer_id").isNull() | (F.trim(F.col("customer_id").cast("string")) == "")
        )
        # FIXED: Use safe_timestamp instead of to_timestamp
        valid_df = valid_df.withColumn("transaction_timestamp", safe_timestamp("transaction_ts"))

        invalid_sales = (
            F.col("quantity").isNull() |
            (F.col("quantity") <= 0) |
            F.col("unit_price").isNull() |
            (F.col("unit_price") < 0)
        )
        rejected_sales = valid_df.filter(invalid_sales) \
            .withColumn("reject_reason", F.lit("INVALID_QTY_OR_PRICE")) \
            .drop("customer_id_missing", "transaction_timestamp")
        valid_df = valid_df.filter(~invalid_sales)

        if rejected_df.count() == 0:
            rejected_df = rejected_sales
        else:
            common = list(set(rejected_df.columns) & set(rejected_sales.columns))
            if "reject_reason" not in common:
                common = common + ["reject_reason"]
            rejected_df = rejected_df.select(common).unionByName(rejected_sales.select(common), allowMissingColumns=True)

    if name == "customer_activity" and "event_ts" in valid_df.columns:
        # FIXED: Use safe_timestamp
        valid_df = valid_df.withColumn("event_timestamp", safe_timestamp("event_ts"))
    if name == "inventory_movements" and "movement_ts" in valid_df.columns:
        # FIXED: Use safe_timestamp
        valid_df = valid_df.withColumn("movement_timestamp", safe_timestamp("movement_ts"))

    # Also fix product_updates effective_from if it is a bad date string
    if name == "product_updates" and "effective_from" in valid_df.columns:
        valid_df = valid_df.withColumn("effective_from_ts", safe_timestamp("effective_from"))

    valid_df = add_audit_columns(valid_df)
    if rejected_df.count() > 0:
        rejected_df = add_audit_columns(rejected_df)

    print(f"Valid records: {valid_df.count()}")
    print(f"Rejected records: {rejected_df.count()}")

    silver_path = SILVER + name + "/"
    valid_df.write.mode("overwrite").parquet(silver_path)
    print("Silver data saved:", silver_path)

    rejected_path = REJECTED + name + "/"
    rejected_df.write.mode("overwrite").parquet(rejected_path)
    print("Rejected data saved:", rejected_path)

for dataset_name, dataframe in datasets.items():
    clean_dataset(dataset_name, dataframe)

print("\n================================")
print("RETAILX DATA CLEANING COMPLETED")
print("================================")
job.commit()
