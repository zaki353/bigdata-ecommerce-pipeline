import os
import sys

# 1. Pastikan PySpark memakai interpreter Python yang aktif saat ini
os.environ["PYSPARK_PYTHON"] = sys.executable
# Mengunci package kafka-0-10 agar diunduh secara otomatis oleh JVM Spark shell
os.environ["PYSPARK_SUBMIT_ARGS"] = "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 pyspark-shell"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


def main():
    print("==========================================================")
    print("Menginisialisasi Apache Spark Session...")
    print("==========================================================")

    # Inisialisasi Spark Session dengan konfigurasi package Kafka Connector
    # Inisialisasi Spark Session murni lokal yang terisolasi
    spark = SparkSession.builder \
        .master("local[*]") \
        .appName("EcommerceStreamProcessor") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .getOrCreate()

    # Mengubah log level agar terminal tidak dipenuhi teks INFO berwarna merah
    spark.sparkContext.setLogLevel("WARN")

    print("\nMenghubungkan ke Kafka broker di localhost:9092...")

    # Perubahan Utama: Menggunakan .readStream agar Spark mengenali data real-time Kafka
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "ecommerce-clicks") \
        .option("startingOffsets", "earliest") \
        .load()

    # Skema data sesuai dengan struktur JSON dari generator data Anda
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

    # Mengubah payload biner Kafka menjadi string JSON, lalu mengekstraknya sesuai skema
    converted_df = kafka_df.selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), schema).alias("data")) \
        .select("data.*")

    # Filter data clickstream untuk melacak item dengan harga di atas Rp100.000
    high_value_clicks = converted_df.filter(col("price") > 100000)

    print("Menyalakan Aliran Streaming Data dari Kafka ke Console Terminal...")
    print("Akan menampilkan tabel pembaruan secara real-time...\n")
    
    # Perubahan Utama: Menggunakan .writeStream ke console dengan mode append agar tabel terus berlanjut
    query = high_value_clicks.select("timestamp", "user_id", "product_name", "category", "price", "action", "device") \
        .writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .start()

    # Menjaga proses streaming agar tetap menyala dan tidak mendadak close (terminate)
    query.awaitTermination()


if __name__ == "__main__":
    main()