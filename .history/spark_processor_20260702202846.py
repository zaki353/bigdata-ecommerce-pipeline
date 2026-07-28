import os
import sys

# 1. Konfigurasi dasar jalur Python & Jaringan
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["_JAVA_OPTIONS"] = "-Xms512m -Xmx1024m"
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


def main():
    print("\n==========================================================")
    print("Menginisialisasi Apache Spark Session (Mode Isolasi Total)...")
    print("==========================================================")

    # PERBAIKAN UTAMA: Mengabaikan NativeIO Windows dengan memaksa 
    # sistem berkas beralih ke RawLocalFileSystem sebelum query streaming berjalan
    spark = SparkSession.builder \
        .master("local[2]") \
        .appName("EcommerceStreamProcessor") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem") \
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
        .getOrCreate()

    # Meredam log internal Java
    spark.sparkContext.setLogLevel("WARN")

    # Paksa konfigurasi Hadoop context internal agar sinkron
    spark._jsc.hadoopConfiguration().set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")

    print("\nMenghubungkan ke Kafka broker di localhost:9092...")

    # Membaca aliran data streaming real-time dari Kafka topic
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

    # Transformasi data biner Kafka menjadi string JSON
    converted_df = kafka_df.selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), schema).alias("data")) \
        .select("data.*")

    # Filter data klik untuk melacak item premium dengan harga di atas Rp 100.000
    high_value_clicks = converted_df.filter(col("price") > 100000)

    print("Menyalakan Aliran Streaming Data ke Konsol Terminal...")
    print("Menunggu Batch Data Pertama Masuk dari Kafka...\n")
    
    # Menuliskan output streaming tanpa menggunakan memori disk Windows yang bermasalah
    query = high_value_clicks.select("timestamp", "user_id", "product_name", "category", "price", "action", "device") \
        .writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .start()

    query.awaitTermination()


if __name__ == "__main__":
    main()