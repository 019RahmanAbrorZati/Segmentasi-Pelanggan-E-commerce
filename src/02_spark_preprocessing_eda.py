"""
================================================================================
02_spark_preprocessing_eda.py
Pengolahan Data & Analisis Eksploratif Menggunakan Apache Spark
================================================================================
Alur:
1. Membaca dataset Online Retail langsung dari HDFS (hdfs://namenode:8020/...)
2. Inspeksi skema dan jumlah baris awal
3. Data Cleaning terstruktur dengan audit log jumlah baris yang dihapus
4. Feature Engineering: Pembentukan metrik RFM (Recency, Frequency, Monetary)
5. 4 Analisis Eksploratif Menggunakan Spark SQL & DataFrame API
6. Ekspor data bersih, fitur RFM, dan tabel hasil analisis
================================================================================
"""

import sys
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
)

def init_spark():
    print("[1/6] Menginisialisasi SparkSession...")
    spark = SparkSession.builder \
        .appName("OnlineRetail_Preprocessing_EDA") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    print(f"SparkSession berhasil dibuat. Spark Version: {spark.version}")
    return spark

def run_preprocessing_and_eda(spark, hdfs_path, output_dir):
    start_time = time.time()
    os.makedirs(f"{output_dir}/tables", exist_ok=True)
    os.makedirs(f"{output_dir}/logs", exist_ok=True)
    
    # --------------------------------------------------------------------------
    # 1. Pembacaan Dataset dari HDFS
    # --------------------------------------------------------------------------
    print(f"\n[2/6] Membaca dataset dari HDFS: {hdfs_path}")
    raw_df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv(hdfs_path)
    
    print("\n--- SKEMA DATASET AWAL ---")
    raw_df.printSchema()
    
    initial_count = raw_df.count()
    print(f"Total baris mentah di HDFS: {initial_count:,}")
    
    # Simpan skema dan sample ke log
    with open(f"{output_dir}/logs/dataset_schema.txt", "w") as f:
        f.write(f"Total Rows: {initial_count}\n")
        f.write(raw_df._jdf.schema().treeString())
    
    # --------------------------------------------------------------------------
    # 2. Pembersihan Data Terstruktur & Audit Penghapusan Baris
    # --------------------------------------------------------------------------
    print("\n[3/6] Menjalankan Data Cleaning...")
    cleaning_records = []
    
    # Step A: Hapus baris dengan CustomerID null / kosong & Description kosong
    df_step1 = raw_df.filter(
        F.col("CustomerID").isNotNull() & 
        (F.trim(F.col("CustomerID")) != "") &
        F.col("Description").isNotNull() &
        (F.trim(F.col("Description")) != "")
    )
    count_after_null = df_step1.count()
    removed_null = initial_count - count_after_null
    pct_null = (removed_null / initial_count) * 100
    cleaning_records.append(("1. Null CustomerID / Empty Description", initial_count, removed_null, pct_null, count_after_null))
    print(f" - Baris terhapus (Null CustomerID/Desc): {removed_null:,} ({pct_null:.2f}%) -> Sisa: {count_after_null:,}")
    
    # Step B: Hapus duplikasi data (dropDuplicates)
    df_step2 = df_step1.dropDuplicates()
    count_after_dup = df_step2.count()
    removed_dup = count_after_null - count_after_dup
    pct_dup = (removed_dup / count_after_null) * 100
    cleaning_records.append(("2. Duplikasi Transaksi (dropDuplicates)", count_after_null, removed_dup, pct_dup, count_after_dup))
    print(f" - Baris terhapus (Duplikasi): {removed_dup:,} ({pct_dup:.2f}%) -> Sisa: {count_after_dup:,}")
    
    # Step C: Filter transaksi tidak valid (Quantity <= 0, UnitPrice <= 0, InvoiceNo diawali 'C')
    # Konversi tipe data InvoiceDate, Quantity, dan UnitPrice
    df_step3 = df_step2 \
        .withColumn("Quantity", F.col("Quantity").cast(IntegerType())) \
        .withColumn("UnitPrice", F.col("UnitPrice").cast(DoubleType())) \
        .withColumn("CustomerID", F.col("CustomerID").cast(IntegerType()).cast(StringType())) \
        .withColumn("InvoiceDate", F.to_timestamp(F.col("InvoiceDate"), "yyyy-MM-dd HH:mm:ss"))
    
    # Terapkan filter validitas
    clean_df = df_step3.filter(
        (F.col("Quantity") > 0) &
        (F.col("UnitPrice") > 0.0) &
        (~F.col("InvoiceNo").startswith("C"))
    )
    final_clean_count = clean_df.count()
    removed_invalid = count_after_dup - final_clean_count
    pct_invalid = (removed_invalid / count_after_dup) * 100
    cleaning_records.append(("3. Transaksi Batal / Negatif (Qty<=0, Price<=0, C*)", count_after_dup, removed_invalid, pct_invalid, final_clean_count))
    print(f" - Baris terhapus (Batal/Non-valid): {removed_invalid:,} ({pct_invalid:.2f}%) -> Sisa Bersih: {final_clean_count:,}")
    
    # Simpan Audit Cleaning ke Pandas & CSV
    import pandas as pd
    audit_df = pd.DataFrame(cleaning_records, columns=["Tahap Pembersihan", "Jumlah Awal", "Baris Terhapus", "Persentase Dihapus (%)", "Jumlah Akhir"])
    audit_df.to_csv(f"{output_dir}/tables/cleaning_audit.csv", index=False)
    print("\nAudit Pembersihan Data Disimpan ke outputs/tables/cleaning_audit.csv:")
    print(audit_df.to_string(index=False))
    
    # --------------------------------------------------------------------------
    # 3. Transformasi Data & Pembentukan Fitur RFM (Recency, Frequency, Monetary)
    # --------------------------------------------------------------------------
    print("\n[4/6] Melakukan Transformasi Data & Feature Engineering RFM...")
    
    # Tambah kolom TotalPrice
    df_transformed = clean_df.withColumn("TotalPrice", F.round(F.col("Quantity") * F.col("UnitPrice"), 2))
    
    # Tentukan tanggal referensi (max InvoiceDate + 1 hari)
    max_date = df_transformed.select(F.max("InvoiceDate")).collect()[0][0]
    print(f" - Tanggal transaksi terakhir di dataset: {max_date}")
    
    # Reference date = max_date + 1 day
    reference_date = F.date_add(F.to_date(F.lit(max_date)), 1)
    
    # Agregasi per CustomerID untuk membentuk RFM
    # Recency: selisih hari antara reference_date dan tanggal transaksi terakhir pelanggan
    # Frequency: jumlah transaksi/invoice unik yang dilakukan pelanggan
    # Monetary: total akumulasi pengeluaran pelanggan
    rfm_df = df_transformed.groupBy("CustomerID").agg(
        F.datediff(reference_date, F.to_date(F.max("InvoiceDate"))).alias("Recency"),
        F.countDistinct("InvoiceNo").alias("Frequency"),
        F.round(F.sum("TotalPrice"), 2).alias("Monetary")
    ).filter(
        (F.col("Recency").isNotNull()) & 
        (F.col("Frequency") > 0) & 
        (F.col("Monetary") > 0)
    )
    
    total_customers = rfm_df.count()
    print(f"Total pelanggan unik hasil agregasi RFM: {total_customers:,}")
    
    # Simpan rfm_df ke CSV lokal dan output
    rfm_pd = rfm_df.toPandas()
    rfm_csv_path = f"{output_dir}/tables/rfm_data.csv"
    rfm_pd.to_csv(rfm_csv_path, index=False)
    data_dir_rfm = os.path.join(os.path.dirname(os.path.abspath(output_dir)), "data", "rfm_data.csv")
    os.makedirs(os.path.dirname(data_dir_rfm), exist_ok=True)
    rfm_pd.to_csv(data_dir_rfm, index=False)
    print(f"Fitur RFM berhasil disimpan ke {data_dir_rfm} dan {rfm_csv_path}")
    
    # --------------------------------------------------------------------------
    # 4. Empat Analisis Eksploratif Menggunakan Spark SQL & DataFrame API
    # --------------------------------------------------------------------------
    print("\n[5/6] Menjalankan 4 Analisis Eksploratif Menggunakan Spark SQL...")
    df_transformed.createOrReplaceTempView("online_retail_clean")
    
    # Analisis 1: Top 10 Negara berdasarkan Total Transaksi & Total Pendapatan
    print("\n--- [Analisis 1] Top 10 Negara Berdasarkan Pendapatan & Volume Transaksi ---")
    query_country = """
        SELECT 
            Country,
            COUNT(DISTINCT CustomerID) AS TotalCustomers,
            COUNT(DISTINCT InvoiceNo) AS TotalInvoices,
            SUM(Quantity) AS TotalQuantitySold,
            ROUND(SUM(TotalPrice), 2) AS TotalRevenue,
            ROUND(AVG(TotalPrice), 2) AS AvgOrderValue
        FROM online_retail_clean
        GROUP BY Country
        ORDER BY TotalRevenue DESC
        LIMIT 10
    """
    top_country_df = spark.sql(query_country)
    top_country_df.show(10, truncate=False)
    top_country_pd = top_country_df.toPandas()
    top_country_pd.to_csv(f"{output_dir}/tables/top_10_countries.csv", index=False)
    
    # Analisis 2: Top 10 Produk Paling Laris dan Berpendapatan Tertinggi
    print("\n--- [Analisis 2] Top 10 Produk Paling Laris & Berpendapatan Tertinggi ---")
    query_product = """
        SELECT 
            StockCode,
            Description,
            SUM(Quantity) AS TotalQuantitySold,
            ROUND(SUM(TotalPrice), 2) AS TotalRevenue,
            COUNT(DISTINCT InvoiceNo) AS DistinctInvoices
        FROM online_retail_clean
        GROUP BY StockCode, Description
        ORDER BY TotalRevenue DESC
        LIMIT 10
    """
    top_product_df = spark.sql(query_product)
    top_product_df.show(10, truncate=False)
    top_product_pd = top_product_df.toPandas()
    top_product_pd.to_csv(f"{output_dir}/tables/top_10_products.csv", index=False)
    
    # Analisis 3: Tren Volume Transaksi dan Pendapatan Bulanan (Des 2010 - Des 2011)
    print("\n--- [Analisis 3] Tren Volume Transaksi dan Pendapatan Bulanan ---")
    query_monthly = """
        SELECT 
            DATE_FORMAT(InvoiceDate, 'yyyy-MM') AS YearMonth,
            COUNT(DISTINCT InvoiceNo) AS TotalInvoices,
            COUNT(DISTINCT CustomerID) AS ActiveCustomers,
            SUM(Quantity) AS TotalItemsSold,
            ROUND(SUM(TotalPrice), 2) AS MonthlyRevenue
        FROM online_retail_clean
        GROUP BY DATE_FORMAT(InvoiceDate, 'yyyy-MM')
        ORDER BY YearMonth ASC
    """
    monthly_trend_df = spark.sql(query_monthly)
    monthly_trend_df.show(15, truncate=False)
    monthly_trend_pd = monthly_trend_df.toPandas()
    monthly_trend_pd.to_csv(f"{output_dir}/tables/monthly_sales_trend.csv", index=False)
    
    # Analisis 4: Statistik Deskriptif Distribusi RFM Pelanggan
    print("\n--- [Analisis 4] Statistik Deskriptif Distribusi RFM ---")
    rfm_desc = rfm_df.select("Recency", "Frequency", "Monetary").summary(
        "count", "mean", "stddev", "min", "25%", "50%", "75%", "max"
    )
    rfm_desc.show(truncate=False)
    rfm_desc_pd = rfm_desc.toPandas()
    rfm_desc_pd.to_csv(f"{output_dir}/tables/rfm_descriptive_stats.csv", index=False)
    
    total_elapsed = time.time() - start_time
    print(f"\n[6/6] Seluruh proses Preprocessing & EDA selesai dalam {total_elapsed:.2f} detik!")
    print(f"Hasil analisis disimpan di direktori {output_dir}/tables/")

if __name__ == "__main__":
    hdfs_source = sys.argv[1] if len(sys.argv) > 1 else "hdfs://namenode:8020/bigdata/online_retail/raw/online_retail.csv"
    out_dir = sys.argv[2] if len(sys.argv) > 2 else "/opt/project/outputs"
    
    spark = init_spark()
    run_preprocessing_and_eda(spark, hdfs_source, out_dir)
    spark.stop()
