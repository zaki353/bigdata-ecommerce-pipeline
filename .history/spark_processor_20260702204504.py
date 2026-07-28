import os
import sys
import urllib.request

# --- TRICK CORE: DOWNLOADD & LOCK REKAYASA HADOOP HOME ---
PROJECT_DIR = os.path.abspath(os.path.dirname(__file__))
HADOOP_DIR = os.path.join(PROJECT_DIR, "hadoop-env")
HADOOP_BIN = os.path.join(HADOOP_DIR, "bin")

if not os.path.exists(HADOOP_BIN):
    os.makedirs(HADOOP_BIN)

WINUTILS_EXE = os.path.join(HADOOP_BIN, "winutils.exe")
HADOOP_DLL = os.path.join(HADOOP_BIN, "hadoop.dll")

if not os.path.exists(WINUTILS_EXE):
    print("[SYSTEM] Menyuntikkan winutils.exe...")
    urllib.request.urlretrieve("https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/winutils.exe", WINUTILS_EXE)

if not os.path.exists(HADOOP_DLL):
    print("[SYSTEM] Menyuntikkan hadoop.dll...")
    urllib.request.urlretrieve("https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/hadoop.dll", HADOOP_DLL)

os.environ["HADOOP_HOME"] = HADOOP_DIR
sys.path.append(HADOOP_BIN)
os.environ["PATH"] = HADOOP_BIN + os.path.pathsep + os.environ.get("PATH", "")

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["_JAVA_OPTIONS"] = "-Xms512m -Xmx1024m"
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


def save_to_postgres(df, batch_id):
    """
    Fungsi internal untuk menulis data per batch mikro ke PostgreSQL
    """
    print(f"\n[BATCH {batch_id}] Memproses dan menyimpan data ke PostgreSQL...")
    
    # Konfigurasi koneksi ke PostgreSQL di Docker
    db_url = "jdbc:postgresql://localhost:5432/ecom_analytics"
    db_properties = {
        "user": "ecom_user",
        "password": "ecom_password",
        "driver": "org.postgresql.Driver"
    }
    
    # Tulis data ke dalam tabel bernama 'premium_clicks'
    # 'append' artinya data baru akan ditambahkan di bawah data lama
    df.write.jdbc(url=db_url, table="premium_clicks", mode="append", properties=db_properties)
    
    # Tetap cetak di terminal untuk konfirmasi visual bahwa data berhasil lewat
    df.show(truncate=False)


def main():
    print("\n==========================================================")
    print("Menginisialisasi Sesi Spark (Konektor Kafka -> Postgres)...")
    print("==========================================================")

    # PERUBAHAN: Kita menambahkan package org.postgresql:postgresql agar Spark bisa bicara dengan Postgres
    spark = SparkSession.builder \
        .master("local[2]") \
        .appName("EcommerceStreamProcessor") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.6.0") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.driver.host", "127.0.0.1") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    print("\nMenghubungkan ke Kafka broker di localhost:9092...")

    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "ecommerce-clicks") \
        .option("startingOffsets", "earliest") \
        .load()

    schema = StructType([
        StructField("timestamp", StringType(), True),
        StructField("user_id", IntegerType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("price", IntegerType(), True),
        StructField("action", StringType(), True),
        StructField("device", StringType(), True)
    ])

    converted_df = kafka_df.selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), schema).alias("data")) \
        .select("data.*")

    # Filter produk premium di atas Rp 100.000
    high_value_clicks = converted_df.filter(col("price") > 100000)

    print("Menyalakan Aliran Streaming Data Langsung ke Database...")
    print("Menunggu Batch Data Masuk dari Kafka...\n")
    
    # PERUBAHAN: Menggunakan foreachBatch untuk memanggil fungsi save_to_postgres di atas
    query = high_value_clicks.writeStream \
        .foreachBatch(save_to_postgres) \
        .start()

    query.awaitTermination()


if __name__ == "__main__":
    main()