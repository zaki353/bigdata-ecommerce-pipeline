import os
import sys
import urllib.request

# --- TRICK CORE: DOWNLOAD & LOCK REKAYASA HADOOP HOME ---
PROJECT_DIR = os.path.abspath(os.path.dirname(__file__))
HADOOP_DIR = os.path.join(PROJECT_DIR, "hadoop-env")
HADOOP_BIN = os.path.join(HADOOP_DIR, "bin")

if not os.path.exists(HADOOP_BIN):
    os.makedirs(HADOOP_BIN)

WINUTILS_EXE = os.path.join(HADOOP_BIN, "winutils.exe")
HADOOP_DLL = os.path.join(HADOOP_BIN, "hadoop.dll")

def download_file(urls, destination):
    for url in urls:
        try:
            print(f"[SYSTEM] Mencoba unduh {os.path.basename(destination)} dari {url}")
            urllib.request.urlretrieve(url, destination)
            print(f"[SYSTEM] Berhasil mengunduh {os.path.basename(destination)}")
            return True
        except Exception as e:
            print(f"[SYSTEM] Gagal mengunduh dari {url}: {e}")
    return False

if not os.path.exists(WINUTILS_EXE):
    download_file([
        "https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/winutils.exe",
        "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/winutils.exe"
    ], WINUTILS_EXE)

if not os.path.exists(HADOOP_DLL):
    download_file([
        "https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/hadoop.dll",
        "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/hadoop.dll"
    ], HADOOP_DLL)

os.environ["HADOOP_HOME"] = HADOOP_DIR
os.environ["HADOOP_COMMON_LIB_NATIVE_DIR"] = HADOOP_BIN
sys.path.append(HADOOP_BIN)
os.environ["PATH"] = HADOOP_BIN + os.pathsep + os.environ.get("PATH", "")
os.environ["JAVA_LIBRARY_PATH"] = HADOOP_BIN + os.pathsep + os.environ.get("JAVA_LIBRARY_PATH", "")

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["_JAVA_OPTIONS"] = "-Xms512m -Xmx1024m"
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window, count, sum
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


# 1. Fungsi Sink Khusus untuk Menyimpan Hasil Agregasi Window ke Tabel Baru
def write_aggregated_to_postgres(df, batch_id):
    print(f"[BATCH {batch_id}] Menyimpan ringkasan data per menit ke PostgreSQL...")
    df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://127.0.0.1:5432/ecommerce_db") \
        .option("driver", "org.postgresql.Driver") \
        .option("dbtable", "aggregated_premium_clicks") \
        .option("user", "de_user") \
        .option("password", "de_password") \
        .mode("append") \
        .save()


def main():
    print("\n==========================================================")
    print("Menginisialisasi Sesi Spark (Engine Pemroses Data)...")
    print("==========================================================")
    # ensure local ivy and spark temp dirs inside project to avoid Windows temp file locks
    IVY_DIR = os.path.join(PROJECT_DIR, "ivy_cache")
    SPARK_LOCAL_DIR = os.path.join(PROJECT_DIR, "spark_tmp")
    os.makedirs(IVY_DIR, exist_ok=True)
    os.makedirs(SPARK_LOCAL_DIR, exist_ok=True)

    spark = SparkSession.builder \
        .master("local[2]") \
        .appName("EcommerceStreamProcessor") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2,org.postgresql:postgresql:42.7.3") \
        .config("spark.jars.ivy", IVY_DIR) \
        .config("spark.local.dir", SPARK_LOCAL_DIR) \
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

    # 3. Definisikan Schema Data JSON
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

    # 4. Transformasi Data: Konversi Tipe Data Waktu ke Timestamp Asli
    converted_df = kafka_df.selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), schema).alias("data")) \
        .select("data.*") \
        .withColumn("event_time", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))

    # 5. Agregasi Tumbling Window: Hitung total transaksi & pendapatan produk premium per 1 menit
    aggregated_df = converted_df \
        .filter(col("price") > 100000) \
        .groupBy(
            window(col("event_time"), "1 minute"),
            col("product_name")
        ) \
        .agg(
            count("*").alias("total_klik"),
            sum("price").alias("total_pendapatan")
        ) \
        .select(
            col("window.start").cast("string").alias("window_start"),
            col("window.end").cast("string").alias("window_end"),
            col("product_name").alias("nama_produk"),
            col("total_klik"),
            col("total_pendapatan")
        )

    print("[SYSTEM] Engine Agregasi Windowing Aktif! Menunggu data...\n")
    
    # 6. Jalankan Sink Streaming dengan outputMode("update")
    query = aggregated_df.writeStream \
        .foreachBatch(write_aggregated_to_postgres) \
        .outputMode("update") \
        .option("checkpointLocation", "./checkpoint_agg") \
        .start()

    query.awaitTermination()


if __name__ == "__main__":
    main()