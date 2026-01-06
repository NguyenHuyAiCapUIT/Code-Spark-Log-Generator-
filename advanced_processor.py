from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp, expr, to_timestamp
from pyspark.sql.types import StructType, StringType, IntegerType, DoubleType

KAFKA_BOOTSTRAP = "192.168.80.146:9092"
CASSANDRA_HOST = "192.168.80.150,192.168.80.151"
BLACKLIST_FILE = "file:///home/bigdata/blacklist.csv"

spark = SparkSession.builder \
    .appName("SecurityLogProcessor") \
    .config("spark.cassandra.connection.host", CASSANDRA_HOST) \
    .config("spark.cassandra.connection.port", "9042") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

kafka_schema = StructType() \
    .add("ip", StringType()) \
    .add("status", IntegerType()) \
    .add("timestamp", StringType())

print(">>> Dang doc Kafka...")
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", "web-logs") \
    .load()

log_df = raw_stream.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), kafka_schema).alias("data")) \
    .select("data.*")

print(">>> Dang doc Blacklist...")
blacklist_df = spark.read.option("header", True).csv("file:///home/bigdata/blacklist.csv")

processed_df = log_df.join(blacklist_df, "ip") \
    .withColumn("id", expr("uuid()")) \
    .withColumn("last_seen", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss")) \
    .withColumnRenamed("status", "status_code") \
    .select("id", "ip", "risk_level", "status_code", "country", "last_seen")

def write_to_cassandra(batch_df, batch_id):
    if batch_df.count() > 0:
        print(f"--- [BATCH {batch_id}] Phat hien {batch_df.count()} moi de doa! ---")
        batch_df.show(5, truncate=False)
        try:
            batch_df.write \
                .format("org.apache.spark.sql.cassandra") \
                .mode("append") \
                .options(table="security_alerts", keyspace="bigdata") \
		.option("spark.cassandra.output.consistency.level", "LOCAL_ONE") \
                .save()
        except Exception as e:
            print(f"ERROR Writing DB: {e}")

query = processed_df.writeStream \
    .queryName("security_logs_query") \
    .foreachBatch(write_to_cassandra) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/spark-checkpoints/security-logs") \
    .start()

query.awaitTermination()
