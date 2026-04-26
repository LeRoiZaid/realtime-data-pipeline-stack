from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import os
import csv

print("=" * 60)
print("SPARK STREAMING STARTED")
print("=" * 60)

OUTPUT_BASE = "/mnt/data"
CHECKPOINT_BASE = "/tmp/spark_checkpoints"

# تجهيز فولدرات الإخراج
os.makedirs(f"{OUTPUT_BASE}/raw_data", exist_ok=True)
os.makedirs(f"{OUTPUT_BASE}/user_totals", exist_ok=True)
os.makedirs(f"{OUTPUT_BASE}/product_totals", exist_ok=True)

# تجهيز فولدرات checkpoints داخل الكونتينر
os.makedirs(f"{CHECKPOINT_BASE}/raw_data", exist_ok=True)
os.makedirs(f"{CHECKPOINT_BASE}/user_totals", exist_ok=True)
os.makedirs(f"{CHECKPOINT_BASE}/product_totals", exist_ok=True)

spark = SparkSession.builder \
    .appName("KafkaSparkStreamingCSV") \
    .master("spark://spark-master:7077") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("message_id", IntegerType(), True),
    StructField("user", StringType(), True),
    StructField("action", StringType(), True),
    StructField("product", StringType(), True),
    StructField("category", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("timestamp", StringType(), True),
    StructField("session_id", StringType(), True)
])

print("Connecting to Kafka...")
print("Topic: user_activity")
print("Writing output to CSV files...")

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "user_activity") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

parsed_df = df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

processed_df = parsed_df \
    .withColumn("timestamp_ts", to_timestamp(col("timestamp"))) \
    .withColumn("processing_time", current_timestamp()) \
    .withColumn("hour", hour(col("timestamp_ts"))) \
    .withColumn("date", to_date(col("timestamp_ts"))) \
    .withColumn("total_amount", col("price") * col("quantity"))

def append_csv(batch_df, csv_path, columns):
    rows = batch_df.select(*columns).collect()
    if not rows:
        return

    file_exists = os.path.exists(csv_path) and os.path.getsize(csv_path) > 0

    with open(csv_path, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(columns)
        for row in rows:
            writer.writerow([row[c] for c in columns])

def overwrite_csv(batch_df, csv_path, columns):
    rows = batch_df.select(*columns).collect()

    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        for row in rows:
            writer.writerow([row[c] for c in columns])

# 1) Raw incoming data
def write_raw_data(batch_df, batch_id):
    csv_path = f"{OUTPUT_BASE}/raw_data/raw_data.csv"
    columns = [
        "message_id", "user", "action", "product", "category",
        "price", "quantity", "timestamp", "session_id",
        "hour", "date", "total_amount"
    ]
    append_csv(batch_df, csv_path, columns)
    print(f"Saved raw batch {batch_id} -> {csv_path}")

raw_query = processed_df.writeStream \
    .outputMode("append") \
    .foreachBatch(write_raw_data) \
    .option("checkpointLocation", f"{CHECKPOINT_BASE}/raw_data") \
    .trigger(processingTime="10 seconds") \
    .start()

# 2) Cumulative totals per user
user_totals = processed_df.groupBy("user").agg(
    count("*").alias("total_events"),
    sum("quantity").alias("total_quantity"),
    sum("total_amount").alias("total_spent")
)

def write_user_totals(batch_df, batch_id):
    csv_path = f"{OUTPUT_BASE}/user_totals/latest_user_totals.csv"
    ordered_df = batch_df.orderBy("user")
    columns = ["user", "total_events", "total_quantity", "total_spent"]
    overwrite_csv(ordered_df, csv_path, columns)
    print(f"Saved user totals batch {batch_id} -> {csv_path}")

user_query = user_totals.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_user_totals) \
    .option("checkpointLocation", f"{CHECKPOINT_BASE}/user_totals") \
    .trigger(processingTime="15 seconds") \
    .start()

# 3) Cumulative totals per product
product_totals = processed_df.groupBy("product").agg(
    count("*").alias("total_events"),
    sum("quantity").alias("total_quantity"),
    sum("total_amount").alias("total_revenue")
)

def write_product_totals(batch_df, batch_id):
    csv_path = f"{OUTPUT_BASE}/product_totals/latest_product_totals.csv"
    ordered_df = batch_df.orderBy("product")
    columns = ["product", "total_events", "total_quantity", "total_revenue"]
    overwrite_csv(ordered_df, csv_path, columns)
    print(f"Saved product totals batch {batch_id} -> {csv_path}")

product_query = product_totals.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_product_totals) \
    .option("checkpointLocation", f"{CHECKPOINT_BASE}/product_totals") \
    .trigger(processingTime="15 seconds") \
    .start()

print("=" * 60)
print("All streaming queries are running...")
print(f"raw_data        -> {OUTPUT_BASE}/raw_data/raw_data.csv")
print(f"user_totals     -> {OUTPUT_BASE}/user_totals/latest_user_totals.csv")
print(f"product_totals  -> {OUTPUT_BASE}/product_totals/latest_product_totals.csv")
print(f"checkpoints     -> {CHECKPOINT_BASE}")
print("=" * 60)

spark.streams.awaitAnyTermination()