# 🛒 E-Commerce Big Data & Analytics Pipeline

![License](https://img.shields.io/badge/license-MIT-blue.svg)
![Python](https://img.shields.io/badge/Python-3.9+-yellow.svg)
![Apache Superset](https://img.shields.io/badge/Superset-BI-FD5765.svg)
![Docker](https://img.shields.io/badge/Docker-Containers-2496ED.svg)

> Proyek end-to-end data pipeline berbasis ekosistem Big Data untuk mengolah, mentransformasi, dan memvisualisasikan data transaksi e-commerce secara skalabel menggunakan Apache Superset.

---

## 📌 1. Project Overview & Business Problem

Dalam industri e-commerce, jutaan baris data transaksi dihasilkan setiap harinya. Mengolah data mentah (raw data) berukuran besar secara real-time atau batch menjadi tantangan tersendiri bagi tim bisnis untuk mengambil keputusan cepat.

Proyek ini bertujuan untuk membangun infrastruktur data pipeline yang efisien dari hulu (ingestion) hingga hilir (visualization). Hasil akhir dari proyek ini membantu stakeholder memahami:
* **Tren Penjualan & Revenue Growth:** Pemantauan Gross Merchandise Value (GMV) secara berkala.
* **Perilaku Pelanggan:** Identifikasi pola pembelian, repeat order rate, dan retensi.
* **Performa Produk:** Analisis kategori produk dengan penjualan tertinggi dan profit margin terbesar.

---

## 📐 2. Architecture & Tech Stack

Alur data diolah dari data mentah e-commerce hingga siap dikonsumsi di dashboard Apache Superset melalui arsitektur berikut:

![E-Commerce Big Data Architecture Pipeline](https://lh3.googleusercontent.com/d/1Xy8Gis7L6x_Sample_Pipeline_Image_Or_Local_Path)

### Stack Teknis yang Digunakan:

| Komponen | Teknologi | Deskripsi / Peran |
| :--- | :--- | :--- |
| **Data Ingestion** | Apache Kafka / Python Script | Mengambil data mentah dari source transaksi e-commerce. |
| **Data Processing** | Apache Spark (PySpark) / Pandas | Pembersihan data, transformasi schema, dan agregasi data besar. |
| **Data Storage / Lake** | Hadoop HDFS / Cloud Storage | Penyimpanan data terdistribusi untuk pengolahan skala besar. |
| **Data Warehouse** | ClickHouse / PostgreSQL | Database OLAP terstruktur untuk menangani kueri analitis cepat. |
| **Visualization / BI** | **Apache Superset** | Pembuatan dashboard analitis interaktif untuk pemangku kepentingan. |
| **Infrastructure** | Docker & Docker Compose | Kontainerisasi lingkungan agar aplikasi mudah dijalankan kembali (reproducible). |

---

## 📊 3. Apache Superset Dashboard Showcase

Berikut adalah contoh visualisasi dan metrik utama e-commerce yang ditampilkan dalam dashboard **Apache Superset**:

```text
+-----------------------------------------------------------------------+
|                         E-COMMERCE OVERVIEW                           |
+-------------------+--------------------+------------------------------+
|  TOTAL REVENUE    |   TOTAL ORDERS     |    AVG ORDER VALUE (AOV)     |
|   $1,250,000      |      45,210        |            $27.65            |
+-------------------+--------------------+------------------------------+
|                                                                       |
|  [ Chart: Monthly Sales Trend ]     [ Chart: Top Categories ]        |
|  Jan : =====                        1. Electronics  [35%]            |
|  Feb : =======                      2. Fashion      [25%]            |
|  Mar : ==========                   3. Home & Living[20%]            |
|                                                                       |
+-----------------------------------------------------------------------+
```

---

## 🚀 4. How to Run Locally

Ikuti petunjuk di bawah ini untuk menjalankan seluruh stack pipeline dan Apache Superset di lingkungan lokal kamu.

### Prasyarat (Prerequisites)
* **Docker** & **Docker Compose** terinstall di perangkat.
* **Git**
* RAM minimal 8 GB (direkomendasikan untuk menjalankan container Big Data).

### Langkah-Langkah Instalasi

1. **Clone Repositori Ini**
   * Perintah: `git clone https://github.com/zaki353/bigdata-ecommerce-pipeline.git`
   * Masuk folder: `cd bigdata-ecommerce-pipeline`

2. **Jalankan Environment via Docker**
   * Perintah: `docker-compose up -d`

3. **Akses Apache Superset**
   * Buka browser dan arahkan ke: `http://localhost:8088`
   * **Username:** `admin` | **Password:** `admin` (atau sesuaikan credential-mu)

4. **Jalankan Data Pipeline**
   * Perintah: `python scripts/run_pipeline.py`

---

## 📂 5. Repository Structure

Struktur folder dalam proyek ini tersusun sebagai berikut:


```text
bigdata-ecommerce-pipeline/
├── assets/
│   └── architecture.png      # Gambar arsitektur & diagram
├── config/
│   └── superset_config.py    # Konfigurasi Apache Superset
├── datasets/
│   └── raw_data.csv          # Sample data mentah e-commerce
├── scripts/
│   └── run_pipeline.py       # Script transformasi data
├── docker-compose.yml        # Konfigurasi container Docker
├── requirements.txt          # Dependensi library Python
└── README.md                 # Dokumentasi utama proyek
```

---

## 📬 Contact & Connect

Dibuat oleh **Zaki** – Jangan ragu untuk berdiskusi atau memberikan masukan!

* 💼 **LinkedIn:** [linkedin.com/in/zaki](https://linkedin.com)
* 🐙 **GitHub:** [@zaki353](https://github.com/zaki353)
* 📧 **Email:** emailkamu@example.com
