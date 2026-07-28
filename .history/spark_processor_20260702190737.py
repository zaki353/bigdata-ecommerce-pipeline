import os
import sys

# 1. Pastikan PySpark memakai interpreter Python yang aktif saat ini
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_SUBMIT_ARGS"] = "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 pyspark-shell"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


def main():
    print("🚀 Menginisialisasi Apache Spark Session...")

    spark = SparkSession.builder \
        .appName("EcommerceClickstreamProcessor") \
        .master("local[*]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.executor.memory", "2g") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    print("📡 Menghubungkan ke Kafka broker di localhost:9092...")

    kafka_df = spark.read \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "ecommerce-clicks") \
        .option("startingOffsets", "latest") \
        .load()

    schema = StructType([
        StructField("timestamp", StringType(), True),
        StructField("user_id", IntegerType(), True),
        StructField("product_id", IntegerType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("price", IntegerType(), True),
        StructField("action", StringType(), True),
        StructField("device", StringType(), True)
    ])

    converted_df = kafka_df.selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), schema).alias("data")) \
        .select("data.*")

    high_value_clicks = converted_df.filter(col("price") > 100000)

    print("📊 Menampilkan data clickstream Spark dari Kafka...")
    high_value_clicks.select("timestamp", "user_id", "product_name", "category", "price", "action", "device").show(truncate=False)


if __name__ == "__main__":
    main()
if __name__ == "__main__":
    main()