from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when, count
from pyspark.sql.types import StructType, StringType, IntegerType
from pyspark.sql.functions import to_timestamp
from pyspark.sql.functions import window

# Define schema of Kafka message
schema = StructType() \
    .add("event_id", StringType()) \
    .add("user_id", IntegerType()) \
    .add("product_id", IntegerType()) \
    .add("event_type", StringType()) \
    .add("timestamp", StringType())

# Create Spark session
spark = SparkSession.builder \
    .appName("KafkaEcommerceStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Read Kafka stream
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka1:29092,kafka2:29093,kafka3:29094") \
    .option("subscribe", "user_events") \
    .option("startingOffsets", "latest") \
    .load()

# Kafka message value is binary → convert to string
json_df = kafka_df.selectExpr("CAST(value AS STRING)")

# Parse JSON
events_df = json_df.select(
    from_json(col("value"), schema).alias("data")
).select("data.*")

# Convert timestamp to datetime
events_df = events_df.withColumn(
    "event_time",
    to_timestamp("timestamp")
)

# Add watermark to handle late data
events_df = events_df.withWatermark("event_time", "10 minutes")

# Calculate aggregation Logic
# Tumbling window of 5 minutes
metrics_df = events_df.groupBy(
    window("event_time", "5 minutes"),
    col("product_id")
).agg(
    count(when(col("event_type") == "product_view", True)).alias("views"),
    count(when(col("event_type") == "add_to_cart", True)).alias("carts"),
    count(when(col("event_type") == "purchase", True)).alias("purchases")

)
# Select required columns
metrics_df = metrics_df.select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("product_id"),
    col("views"),
    col("carts"),
    col("purchases")
)

# Write to Postgres
def write_to_postgres(batch_df, batch_id):

    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/ecommerce") \
        .option("dbtable", "window_metrics") \
        .option("user", "kafka_user") \
        .option("password", "kafka_pass") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()
# Show stream in console
query = metrics_df.writeStream \
    .outputMode("update") \
    .foreachBatch(write_to_postgres) \
    .start()

query.awaitTermination()

