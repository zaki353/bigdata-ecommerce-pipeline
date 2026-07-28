import os
import sys
import shutil

# 1. Konfigurasi dasar jalur Python & Jaringan
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["_JAVA_OPTIONS"] = "-Xms512m -Xmx1024m"
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


def main():
    print("\n==========================================================")
    print("Menginisialisasi Apache Spark Session (Mode Akses Proyek)...")
    print("==========================================================")

    # Lokasi folder checkpoint lokal di dalam proyek Anda sendiri
    project_dir = os.path.abspath(os.path.dirname(__file__))
    checkpoint_dir = os.path.join(project_dir, "spark_checkpoint")

    # Bersihkan folder checkpoint lama jika ada, agar tidak korup
    if os.path.exists(checkpoint_dir):
        try:
            shutil.rmtree(checkpoint_dir)
        except Exception:
            pass

    # Inisialisasi Spark dengan mematikan NativeIO secara total sejak awal
    spark = SparkSession.builder \
        .master("local[2]") \
        .appName("EcommerceStreamProcessor") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem") \
        .getOrCreate()

    # Meredam log internal Java
    spark.sparkContext.setLogLevel("WARN")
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
    
    # PERBAIKAN UTAMA: Memaksa lokasi checkpoint ke folder proyek yang kita buat tadi
    query = high_value_clicks.writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .option("checkpointLocation", checkpoint_dir) \
        .start()

    query.awaitTermination()


if __name__ == "__main__":
    main()