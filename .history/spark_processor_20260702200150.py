import os
import sys
from pyspark.sql import SparkSession

# Memaksa PySpark menggunakan Python 3.11 yang aktif di virtual env
os.environ["PYSPARK_PYTHON"] = sys.executable

def main():
    print("\n" + "="*50)
    print("MENGUJI INISIALISASI SPARK MURNI LOKAL...")
    print("="*50)
    
    try:
        # Membuat session paling sederhana tanpa package eksternal/internet
        spark = SparkSession.builder \
            .master("local[*]") \
            .appName("TestSession") \
            .config("spark.driver.bindAddress", "127.0.0.1") \
            .getOrCreate()
            
        print("\n[SUCCESS]: Spark Session Berhasil Dibuat Bersegel Aman!")
        
        # Membuat tabel kecil di memori untuk tes output
        df = spark.createDataFrame([("Budi", 20), ("Andi", 25)], ["Nama", "Usia"])
        print("\nMenampilkan Tabel Tes:")
        df.show()
        
        spark.stop()
        print("="*50)
        print("TES SELESAI: Sistem Spark Lokal Anda Normal.")
        print("="*50)

    except Exception as e:
        print("\n[ERROR CRITICAL]: Spark gagal inisialisasi!")
        print(f"Detail Eror: {e}")

if __name__ == "__main__":
    main()