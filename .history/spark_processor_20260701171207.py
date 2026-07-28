import os
import sys

# PENTING: Memaksa Python mendaftarkan jalur Java dan Hadoop secara langsung
os.environ["HADOOP_HOME"] = "C:\\hadoop"
sys.path.append("C:\\hadoop\\bin")

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

def main():
    print("🚀 Menginisialisasi Apache Spark Session...")
    
    # Membuat session Spark dengan package pendukung untuk koneksi ke Kafka
    spark = SparkSession.builder \
        .appName("EcommerceClickstreamProcessor") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
        .config("spark.master", "local[*]") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

def main():
    print("🚀 Menginisialisasi Apache Spark Session...")
    
    # Membuat session Spark dengan package pendukung untuk koneksi ke Kafka
    spark = SparkSession.builder \
        .appName("EcommerceClickstreamProcessor") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
        .config("spark.master", "local[*]") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")

    # 1. Membaca data streaming langsung dari Kafka broker di Docker
    print("📡 Menghubungkan ke Kafka broker di localhost:9092...")
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "ecommerce-clicks") \
        .option("startingOffsets", "latest") \
        .load()

    # Kafka mengirimkan data dalam bentuk biner (bytes), kita perlu mendefinisikan skema JSON-nya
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

    # 2. Transformasi Data: Mengubah biner Kafka menjadi kolom data terstruktur sesuai skema
    converted_df = kafka_df.selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), schema).alias("data")) \
        .select("data.*")

    # 3. Analisis Sederhana: Kita filter data, misalnya hanya menampilkan transaksi yang bernilai di atas Rp 100.000
    high_value_clicks = converted_df.filter(col("price") > 100000)

    # 4. Output: Menampilkan hasil pemrosesan streaming langsung ke terminal (console)
    print("📊 Memulai penayangan data hasil pemrosesan Spark Streaming... Tunggu sebentar...")
    query = high_value_clicks.writeStream \
        .outputMode("append") \
        .format("console") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()