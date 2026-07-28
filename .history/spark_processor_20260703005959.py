import os
import sys
import urllib.request

# --- TRICK CORE: DOWNLOAD & LOCK REKAYASA HADOOP HOME ---
PROJECT_DIR = os.path.abspath(os.path.dirname(__file__))
HADOOP_DIR = os.path.join(PROJECT_DIR, "hadoop-env")
HADOOP_BIN = os.path.join(HADOOP_DIR, "bin")

if not os.path.exists(HADOOP_BIN):
    os.makedirs(HADOOP_BIN)

# Jalur file kritis Windows
WINUTILS_EXE = os.path.join(HADOOP_BIN, "winutils.exe")
HADOOP_DLL = os.path.join(HADOOP_BIN, "hadoop.dll")

# Unduh otomatis komponen asli bypass Windows langsung dari repositori terverifikasi
if not os.path.exists(WINUTILS_EXE):
    print("[SYSTEM] Menyuntikkan winutils.exe ke sistem lokal...")
    try:
        urllib.request.urlretrieve("https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/winutils.exe", WINUTILS_EXE)
    except Exception as e:
        print(f"Gagal unduh winutils: {e}")

if not os.path.exists(HADOOP_DLL):
    print("[SYSTEM] Menyuntikkan hadoop.dll ke sistem inti...")
    try:
        urllib.request.urlretrieve("https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/hadoop.dll", HADOOP_DLL)
    except Exception as e:
        print(f"Gagal unduh hadoop.dll: {e}")

# DAFTARKAN INTERNALS KE WINDOWS ENVIRONMENT (Wajib Sebelum Import PySpark)
os.environ["HADOOP_HOME"] = HADOOP_DIR
sys.path.append(HADOOP_BIN)
os.environ["PATH"] = HADOOP_BIN + os.path.pathsep + os.environ.get("PATH", "")

# Set konfigurasi Python & Memori
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["_JAVA_OPTIONS"] = "-Xms512m -Xmx1024m"
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


# 1. Fungsi penulisan batch data ke PostgreSQL Docker
def write_to_postgres(df, batch_id):
    print(f"[BATCH {batch_id}] Menyimpan data transaksi premium ke PostgreSQL...")
    df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://127.0.0.1:5432/ecommerce_db") \
        .option("driver", "org.postgresql.Driver") \
        .option("dbtable", "premium_clicks") \
        .option("user", "de_user") \
        .option("password", "de_password") \
        .mode("append") \
        .save()


def main():
    print("\n==========================================================")
    print("Menginisialisasi Sesi Spark (Engine Pemroses Data)...")
    print("==========================================================")

    # Inisialisasi Spark Session + Menyuntikkan package Kafka & Postgres Driver
    spark = SparkSession.builder \
        .master("local[2]") \
        .appName("EcommerceStreamProcessor") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.driver.host", "127.0.0.1") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    print("\n[OK] Menghubungkan ke Kafka Broker di 127.0.0.1:9092...")

    # 2. Membaca Aliran Stream dari Kafka Topic
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "127.0.0.1:9092") \
        .option("subscribe", "ecommerce-clicks") \
        .option("startingOffsets", "earliest") \
        .load()

    # 3. Definisikan Schema Data JSON sesuai Generator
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

    # 4. Transformasi Data: Mengubah Binary Kafka ke Struktur Tabel
    converted_df = kafka_df.selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), schema).alias("data")) \
        .select("data.*")

    # 5. Filter Data: Hanya mengambil produk bernilai tinggi (> 100.000)
    high_value_clicks = converted_df.filter(col("price") > 100000)

    print("[SYSTEM] Aliran Data Diaktifkan! Menunggu data masuk dari Kafka...\n")
    
    # 6. Jalankan Sink Streaming Menggunakan ForeachBatch menuju Postgres
    query = high_value_clicks.writeStream \
        .foreachBatch(write_to_postgres) \
        .option("checkpointLocation", "./checkpoint") \
        .start()

    query.awaitTermination()


if __name__ == "__main__":
    main()