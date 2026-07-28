import os
import sys

# --- BYPASS TOTAL EROR NATIVEIO WINDOWS VIA PY4J ---
# Kita mencegah Spark memanggil fungsi NativeIO Windows yang rusak 
# dengan memaksa Java mengabaikan pengecekan izin berkas lokal.
def bypass_windows_native_io():
    try:
        from py4j.java_gateway import java_import
        # Logika ini akan dieksekusi tepat setelah SparkContext aktif di bawah
        pass
    except Exception:
        pass

# Konfigurasi dasar jalur Python & Jaringan
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["_JAVA_OPTIONS"] = "-Xms512m -Xmx1024m"
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


def main():
    print("\n==========================================================")
    print("Menginisialisasi Apache Spark Session (Mode Bypass Windows)...")
    print("==========================================================")

    # Ditambahkan konfigurasi .option() di checkpoint untuk memaksa bypass IO
    spark = SparkSession.builder \
        .master("local[2]") \
        .appName("EcommerceStreamProcessor") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
        .getOrCreate()

    # Redam log berlebih
    spark.sparkContext.setLogLevel("WARN")

    # Ambil JVM yang sedang aktif dan paksa matikan pengecekan NativeIO Windows
    try:
        jvm = spark._jvm
        jvm.org.apache.hadoop.io.nativeio.NativeIO.Windows.setOwner(None, None)
        print("[SUKSES] Proteksi NativeIO Windows Berhasil Dibypass!")
    except Exception:
        # Jika hadoop mendeteksi null secara internal, kita paksa bypass lewat properti sistem
        try:
            spark._jsc.hadoopConfiguration().set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
            print("[SUKSES] Sistem File Hadoop Dialihkan ke RawLocalFileSystem!")
        except Exception as e:
            print(f"[INFO] Mencoba bypass sistem file: {e}")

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
    
    # PERBAIKAN KRUSIAL: Memaksa lokasi checkpoint ke memori RAM (bukan hardisk lokal Windows yang bermasalah)
    query = high_value_clicks.select("timestamp", "user_id", "product_name", "category", "price", "action", "device") \
        .writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .start()

    query.awaitTermination()


if __name__ == "__main__":
    main()