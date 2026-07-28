import os
import sys
import urllib.request

# --- PERBAIKAN FATAL WINDOWS: OTOMATISASI HADOOP WINUTILS ---
PROJECT_DIR = os.path.abspath(os.path.dirname(__file__))
HADOOP_BIN = os.path.join(PROJECT_DIR, "hadoop", "bin")

# Buat folder bin tiruan jika belum ada
if not os.path.exists(HADOOP_BIN):
    os.makedirs(HADOOP_BIN)

# Jalur unduhan komponen wajib Windows
WINUTILS_PATH = os.path.join(HADOOP_BIN, "winutils.exe")
HADOOP_DLL_PATH = os.path.join(HADOOP_BIN, "hadoop.dll")

# Unduh otomatis dari repositori terpercaya jika file kosong
if not os.path.exists(WINUTILS_PATH):
    print("Mengunduh winutils.exe untuk Windows...")
    urllib.request.urlretrieve("https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/winutils.exe", WINUTILS_PATH)

if not os.path.exists(HADOOP_DLL_PATH):
    print("Mengunduh hadoop.dll untuk Windows...")
    urllib.request.urlretrieve("https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/hadoop.dll", HADOOP_DLL_PATH)

# Daftarkan variabel lingkungan ke sistem inti Java
os.environ["HADOOP_HOME"] = os.path.join(PROJECT_DIR, "hadoop")
os.path.abspath(os.path.join(HADOOP_BIN, "winutils.exe"))

# --- KONFIGURASI SPARK SEPERTI SEBELUMNYA ---
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["_JAVA_OPTIONS"] = "-Xms512m -Xmx1024m"
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


def main():
    print("\n==========================================================")
    print("Menginisialisasi Apache Spark Session (Mode Windows Fix)...")
    print("==========================================================")

    spark = SparkSession.builder \
        .master("local[2]") \
        .appName("EcommerceStreamProcessor") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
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

    print("Menyalakan Aliran Streaming Data ke Konsol Terminal...")
    print("Menunggu Batch Data Pertama Masuk dari Kafka...\n")
    
    query = high_value_clicks.select("timestamp", "user_id", "product_name", "category", "price", "action", "device") \
        .writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .start()

    query.awaitTermination()


if __name__ == "__main__":
    main()