import os
import sys

# Pastikan PySpark memakai interpreter Python 3.11 yang aktif saat ini
os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


def main():
    print("\n==========================================================")
    print("Menginisialisasi Apache Spark Session (Mode Lokal Aman)...")
    print("==========================================================")

    # Inisialisasi Spark Session menggunakan konfigurasi jaringan lokal terisolasi
    spark = SparkSession.builder \
        .master("local[*]") \
        .appName("EcommerceStreamProcessor") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .getOrCreate()

    # Meredam log berlebih agar terminal bersih
    spark.sparkContext.setLogLevel("WARN")

    print("\nMenghubungkan ke Kafka broker di localhost:9092...")

    # Membaca aliran data real-time dari Kafka topic
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "ecommerce-clicks") \
        .option("startingOffsets", "earliest") \
        .load()

    # Struktur skema data JSON ecommerce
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

    # Transformasi payload biner Kafka menjadi kolom tabel terstruktur
    converted_df = kafka_df.selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), schema).alias("data")) \
        .select("data.*")

    # Filter untuk melacak ketertarikan produk di atas Rp 100.000
    high_value_clicks = converted_df.filter(col("price") > 100000)

    print("Menyalakan Aliran Streaming Data ke Konsol...")
    print("Menunggu Batch Data Pertama Masuk...\n")
    
    # Menuliskan output streaming langsung ke terminal secara real-time
    query = high_value_clicks.select("timestamp", "user_id", "product_name", "category", "price", "action", "device") \
        .writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .start()

    # Menjaga stream tetap hidup selama generator mengirimkan data
    query.awaitTermination()


if __name__ == "__main__":
    main()