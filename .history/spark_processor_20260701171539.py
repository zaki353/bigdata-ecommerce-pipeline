import os
import sys

# 1. Konfigurasi jalur Hadoop & Java secara paksa di dalam kode
os.environ["HADOOP_HOME"] = "C:\\hadoop"
sys.path.append("C:\\hadoop\\bin")

# Opsi tambahan untuk menstabilkan Java di Windows Memory
os.environ["PYSPARK_SUBMIT_ARGS"] = "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 pyspark-shell"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

def main():
    print("🚀 Menginisialisasi Apache Spark Session...")
    
    # Membuka session dengan konfigurasi memori yang dibatasi agar laptop tidak lag
    spark = SparkSession.builder \
        .appName("EcommerceClickstreamProcessor") \
        .master("local[*]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.executor.memory", "2g") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")

    print("📡 Menghubungkan ke Kafka broker di localhost:9092...")
    
    # 2. Membaca stream data dari Kafka
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "ecommerce-clicks") \
        .option("startingOffsets", "latest") \
        .load()

    # Skema JSON data e-commerce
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

    # 3. Transformasi data biner ke kolom terstruktur
    converted_df = kafka_df.selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), schema).alias("data")) \
        .select("data.*")

    # Filter data transaksi di atas Rp 100.000
    high_value_clicks = converted_df.filter(col("price") > 100000)

    print("📊 Memulai penayangan tabel Spark Streaming... Tunggu sebentar...")
    
    # 4. Tampilkan langsung ke console terminal
    query = high_value_clicks.writeStream \
        .outputMode("append") \
        .format("console") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()