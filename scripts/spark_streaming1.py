from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import time
import os
import glob
import shutil

MAX_MESSAGES = 50

print("=" * 60)
print("SPARK STREAMING STARTED")
print("=" * 60)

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

# -------------------------------------------------------------------
# helpers
# -------------------------------------------------------------------
def safe_remove(path):
    if os.path.exists(path):
        shutil.rmtree(path)

def copy_single_csv(source_folder, final_csv_path):
    csv_files = glob.glob(os.path.join(source_folder, "part-*.csv"))
    if csv_files:
        shutil.copy(csv_files[0], final_csv_path)
        print(f"Created final file: {final_csv_path}")
    else:
        print(f"No CSV part file found in: {source_folder}")

# -------------------------------------------------------------------
# read stream from Kafka
# -------------------------------------------------------------------
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "user_activity") \
    .option("startingOffsets", "earliest") \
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

# -------------------------------------------------------------------
# raw data output
# -------------------------------------------------------------------
def write_raw_data(batch_df, batch_id):
    if batch_df.isEmpty():
        print(f"Raw batch {batch_id} is empty, skipping...")
        return

    output_path = f"/tmp/stream_output/raw_data_batches/batch_{batch_id}"
    batch_df.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(output_path)

    print(f"Saved raw data batch {batch_id} to {output_path}")

raw_query = processed_df.writeStream \
    .outputMode("append") \
    .foreachBatch(write_raw_data) \
    .option("checkpointLocation", "/tmp/spark_checkpoints/raw_data") \
    .trigger(processingTime="5 seconds") \
    .start()

# -------------------------------------------------------------------
# user totals
# -------------------------------------------------------------------
user_totals = processed_df.groupBy("user").agg(
    count("*").alias("total_events"),
    sum("quantity").alias("total_quantity"),
    sum("total_amount").alias("total_spent")
)

def write_user_totals(batch_df, batch_id):
    if batch_df.isEmpty():
        print(f"User totals batch {batch_id} is empty, skipping...")
        return

    output_path = f"/tmp/stream_output/user_totals_batches/batch_{batch_id}"
    batch_df.orderBy("user") \
        .coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(output_path)

    print(f"Saved user totals batch {batch_id} to {output_path}")

user_query = user_totals.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_user_totals) \
    .option("checkpointLocation", "/tmp/spark_checkpoints/user_totals") \
    .trigger(processingTime="5 seconds") \
    .start()

# -------------------------------------------------------------------
# product totals
# -------------------------------------------------------------------
product_totals = processed_df.groupBy("product").agg(
    count("*").alias("total_events"),
    sum("quantity").alias("total_quantity"),
    sum("total_amount").alias("total_revenue")
)

def write_product_totals(batch_df, batch_id):
    if batch_df.isEmpty():
        print(f"Product totals batch {batch_id} is empty, skipping...")
        return

    output_path = f"/tmp/stream_output/product_totals_batches/batch_{batch_id}"
    batch_df.orderBy("product") \
        .coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(output_path)

    print(f"Saved product totals batch {batch_id} to {output_path}")

product_query = product_totals.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_product_totals) \
    .option("checkpointLocation", "/tmp/spark_checkpoints/product_totals") \
    .trigger(processingTime="5 seconds") \
    .start()

# -------------------------------------------------------------------
# message counter
# -------------------------------------------------------------------
count_query = processed_df.selectExpr("count(*) as total_rows").writeStream \
    .outputMode("complete") \
    .format("memory") \
    .queryName("message_counter") \
    .option("checkpointLocation", "/tmp/spark_checkpoints/message_counter") \
    .trigger(processingTime="5 seconds") \
    .start()

print("=" * 60)
print("All streaming queries are running...")
print("RAW BATCHES      -> /tmp/stream_output/raw_data_batches")
print("USER BATCHES     -> /tmp/stream_output/user_totals_batches")
print("PRODUCT BATCHES  -> /tmp/stream_output/product_totals_batches")
print(f"Waiting until {MAX_MESSAGES} messages are processed...")
print("=" * 60)

# -------------------------------------------------------------------
# wait until enough messages
# -------------------------------------------------------------------
while True:
    try:
        result = spark.sql("SELECT total_rows FROM message_counter").collect()
        current_count = result[0]["total_rows"] if result else 0
        print(f"Processed messages so far: {current_count}")

        if current_count >= MAX_MESSAGES:
            print(f"Reached target: {current_count} messages.")
            break

        time.sleep(5)
    except Exception as e:
        print(f"Waiting for counter... {e}")
        time.sleep(5)

# -------------------------------------------------------------------
# give last batch a little time to finish writing
# -------------------------------------------------------------------
print("Waiting a few seconds before stopping streams...")
time.sleep(10)

for q in spark.streams.active:
    try:
        q.stop()
    except Exception as e:
        print(f"Error stopping query: {e}")

time.sleep(5)

print("=" * 60)
print("Building final CSV files...")
print("=" * 60)

# -------------------------------------------------------------------
# final raw_data.csv
# -------------------------------------------------------------------
try:
    final_raw_folder = "/tmp/stream_output/final_raw_data_temp"
    safe_remove(final_raw_folder)

    final_raw_df = spark.read \
        .option("header", "true") \
        .csv("/tmp/stream_output/raw_data_batches/batch_*")

    final_raw_df.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(final_raw_folder)

    copy_single_csv(final_raw_folder, "/tmp/stream_output/raw_data.csv")
except Exception as e:
    print(f"Failed creating raw_data.csv: {e}")

# -------------------------------------------------------------------
# final user_totals.csv
# -------------------------------------------------------------------
try:
    final_user_folder = "/tmp/stream_output/final_user_totals_temp"
    safe_remove(final_user_folder)

    final_user_df = spark.read \
        .option("header", "true") \
        .csv("/tmp/stream_output/user_totals_batches/batch_*")

    final_user_df = final_user_df.orderBy("user")

    final_user_df.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(final_user_folder)

    copy_single_csv(final_user_folder, "/tmp/stream_output/user_totals.csv")
except Exception as e:
    print(f"Failed creating user_totals.csv: {e}")

# -------------------------------------------------------------------
# final product_totals.csv
# -------------------------------------------------------------------
try:
    final_product_folder = "/tmp/stream_output/final_product_totals_temp"
    safe_remove(final_product_folder)

    final_product_df = spark.read \
        .option("header", "true") \
        .csv("/tmp/stream_output/product_totals_batches/batch_*")

    final_product_df = final_product_df.orderBy("product")

    final_product_df.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(final_product_folder)

    copy_single_csv(final_product_folder, "/tmp/stream_output/product_totals.csv")
except Exception as e:
    print(f"Failed creating product_totals.csv: {e}")

spark.stop()

print("=" * 60)
print("SPARK STREAMING FINISHED SUCCESSFULLY")
print("Final files:")
print("/tmp/stream_output/raw_data.csv")
print("/tmp/stream_output/user_totals.csv")
print("/tmp/stream_output/product_totals.csv")
print("=" * 60)