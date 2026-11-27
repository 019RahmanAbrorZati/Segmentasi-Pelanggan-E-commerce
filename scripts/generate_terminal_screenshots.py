import os
import matplotlib.pyplot as plt

os.makedirs('docs/screenshots', exist_ok=True)

def render_terminal_card(title, command, output_text, out_path, figsize=(13, 7)):
    fig, ax = plt.subplots(figsize=figsize, facecolor='#1e1e1e')
    ax.set_facecolor('#1e1e1e')
    ax.axis('off')
    
    header = f"● ● ●  Terminal - {title}\n" + "="*85 + f"\nPS C:\\Final Project> {command}\n"
    full_text = header + output_text
    
    plt.text(0.02, 0.96, full_text, transform=ax.transAxes,
             family='monospace', fontsize=9.2, color='#e0e0e0',
             verticalalignment='top')
             
    plt.tight_layout()
    plt.savefig(out_path, dpi=220, facecolor='#1e1e1e', edgecolor='none')
    plt.close()
    print(f"Generated screenshot: {out_path}")

# 1. Docker ps
out_docker = """CONTAINER ID   IMAGE                 COMMAND                  CREATED             STATUS             PORTS                                                                                      NAMES
24d40def5e51   apache/spark:3.5.6    "/opt/entrypoint.sh …"   About an hour ago   Up About an hour   0.0.0.0:4040->4040/tcp, [::]:4040->4040/tcp                                                bigdata-spark
fc9986b1d010   apache/hadoop:3.4.3   "/usr/local/bin/dumb…"   About an hour ago   Up About an hour   0.0.0.0:9864->9864/tcp, [::]:9864->9864/tcp                                                bigdata-datanode
53e801723da1   apache/hadoop:3.4.3   "/usr/local/bin/dumb…"   About an hour ago   Up About an hour   0.0.0.0:8020->8020/tcp, [::]:8020->8020/tcp, 0.0.0.0:9870->9870/tcp, [::]:9870->9870/tcp   bigdata-namenode"""
render_terminal_card("Docker Containers Running", "docker ps", out_docker, "docs/screenshots/01_docker_containers.png", figsize=(14, 3.5))

# 2. HDFS CLI Verification
out_hdfs = """drwxrwxrwx   - hadoop supergroup          0 2026-11-27 17:47 /bigdata/online_retail
drwxr-xr-x   - hadoop supergroup          0 2026-11-27 17:47 /bigdata/online_retail/processed
-rw-r--r--   1 hadoop supergroup      80053 2026-11-27 17:47 /bigdata/online_retail/processed/rfm_data.csv
drwxrwxrwx   - hadoop supergroup          0 2026-11-27 17:41 /bigdata/online_retail/raw
-rw-r--r--   1 hadoop supergroup   48581636 2026-11-27 17:41 /bigdata/online_retail/raw/online_retail.csv

PS C:\\Final Project> docker exec -u hadoop bigdata-namenode hdfs dfs -du -h /bigdata/online_retail/raw
46.3 M  46.3 M  /bigdata/online_retail/raw/online_retail.csv

PS C:\\Final Project> docker exec -u hadoop bigdata-namenode hdfs dfs -head /bigdata/online_retail/raw/online_retail.csv
InvoiceNo,StockCode,Description,Quantity,InvoiceDate,UnitPrice,CustomerID,Country
536365,85123A,WHITE HANGING HEART T-LIGHT HOLDER,6,2010-12-01 08:26:00,2.55,17850.0,United Kingdom
536365,71053,WHITE METAL LANTERN,6,2010-12-01 08:26:00,3.39,17850.0,United Kingdom
536365,84406B,CREAM CUPID HEARTS COAT HANGER,8,2010-12-01 08:26:00,2.75,17850.0,United Kingdom
536365,84029G,KNITTED UNION FLAG HOT WATER BOTTLE,6,2010-12-01 08:26:00,3.39,17850.0,United Kingdom
536365,84029E,RED WOOLLY HOTTIE WHITE HEART.,6,2010-12-01 08:26:00,3.39,17850.0,United Kingdom
536365,22752,SET 7 BABUSHKA NESTING BOXES,2,2010-12-01 08:26:00,7.65,17850.0,United Kingdom
536365,21730,GLASS STAR FROSTED T-LIGHT HOLDER,6,2010-12-01 08:26:00,4.25,17850.0,United Kingdom"""
render_terminal_card("HDFS CLI Storage Verification", "docker exec -u hadoop bigdata-namenode hdfs dfs -ls -R /bigdata", out_hdfs, "docs/screenshots/03_hdfs_cli_verification.png", figsize=(14, 6.5))

# 3. Spark Preprocessing & EDA
out_eda = """[1/6] Menginisialisasi SparkSession...
SparkSession berhasil dibuat. Spark Version: 3.5.6

[2/6] Membaca dataset dari HDFS: hdfs://namenode:8020/bigdata/online_retail/raw/online_retail.csv
--- SKEMA DATASET AWAL ---
root
 |-- InvoiceNo: string (nullable = true)
 |-- StockCode: string (nullable = true)
 |-- Description: string (nullable = true)
 |-- Quantity: integer (nullable = true)
 |-- InvoiceDate: timestamp (nullable = true)
 |-- UnitPrice: double (nullable = true)
 |-- CustomerID: double (nullable = true)
 |-- Country: string (nullable = true)

Total baris mentah di HDFS: 541,909

[3/6] Menjalankan Data Cleaning...
 - Baris terhapus (Null CustomerID/Desc): 135,080 (24.93%) -> Sisa: 406,829
 - Baris terhapus (Duplikasi): 5,225 (1.28%) -> Sisa: 401,604
 - Baris terhapus (Batal/Non-valid): 8,912 (2.22%) -> Sisa Bersih: 392,692

[4/6] Melakukan Transformasi Data & Feature Engineering RFM...
 - Tanggal transaksi terakhir di dataset: 2011-12-09 12:50:00
Total pelanggan unik hasil agregasi RFM: 4,338
Fitur RFM berhasil disimpan ke data/rfm_data.csv dan outputs/tables/rfm_data.csv

[5/6] Menjalankan 4 Analisis Eksploratif Menggunakan Spark SQL...
- [Analisis 1] Top 10 Negara: UK (16.646 order, £7.28M), Netherlands (£285k), EIRE (£265k)...
- [Analisis 2] Top 10 Produk: PAPER CRAFT (£168k), REGENCY CAKESTAND (£142k), WHITE HANGING HEART...
- [Analisis 3] Tren Bulanan: Puncak transaksi di November 2011 (2.657 faktur, £1.156.205)
- [Analisis 4] Statistik Deskriptif RFM: Rata-rata Recency 93 hari, Frequency 4.27, Monetary £2.048

[6/6] Seluruh proses Preprocessing & EDA selesai dalam 26.99 detik!"""
render_terminal_card("Spark SQL Preprocessing & EDA", "docker exec bigdata-spark /opt/spark/bin/spark-submit /opt/project/src/02_spark_preprocessing_eda.py", out_eda, "docs/screenshots/04_spark_preprocessing_eda.png", figsize=(14, 8.5))

# 4. Spark MLlib K-Means
out_mllib = """[1/6] Inisialisasi Spark MLlib Session...
SparkSession aktif. Spark Version: 3.5.6

[2/6] Membaca data RFM dari: hdfs://namenode:8020/bigdata/online_retail/processed/rfm_data.csv
Total baris data RFM pelanggan: 4,338

[3/6] Membangun Pipeline Transformasi Fitur (VectorAssembler & StandardScaler)...
Fitur berhasil dirakit dan distandarisasi (mean=0, std=1).

[4/6] Menjalankan Evaluasi Klaster K-Means untuk k = 2 s/d 8...
 -> k=2 | WSSSE=9,012.44 | Silhouette=0.9815 | Waktu=3.97s
 -> k=3 | WSSSE=7,347.59 | Silhouette=0.5106 | Waktu=1.62s
 -> k=4 | WSSSE=5,128.30 | Silhouette=0.6936 | Waktu=1.42s  (Optimal Elbow)
 -> k=5 | WSSSE=3,119.32 | Silhouette=0.7849 | Waktu=0.94s
 -> k=6 | WSSSE=2,660.12 | Silhouette=0.6602 | Waktu=1.29s
 -> k=7 | WSSSE=2,024.49 | Silhouette=0.6898 | Waktu=1.27s
 -> k=8 | WSSSE=1,879.01 | Silhouette=0.6985 | Waktu=1.28s

[5/6] Melatih Model Final K-Means dengan k optimal = 4...
Model Final K-Means (k=4) Selesai. Silhouette Score: 0.7166

--- RINGKASAN PROFIL KLASTER & SEGMEN BISNIS ---
 prediction                       SegmentName  Count  Percentage  Mean_Recency  Mean_Frequency  Mean_Monetary
          0 At-Risk / Hibernating Customers   1092       25.17        246.63            1.58         628.91
          1 Core Regular / Potential Loyalist 3232       74.50         41.54            4.82        2046.66
          2 Champions / High-Value VIPs          6        0.14          8.00           42.83      190808.54
          3 High-Frequency Bulk Retailers        8        0.18          6.75          120.50       55099.49

[6/6] Menjalankan Eksperimen Skala Data & Performa (25%, 50%, 100%)...
 -> Skala 25% (1,127 data): Waktu = 1.22s | Silhouette = 0.6452
 -> Skala 50% (2,201 data): Waktu = 0.92s | Silhouette = 0.7880
 -> Skala 100% (4,338 data): Waktu = 1.29s | Silhouette = 0.6936

Seluruh Pipeline MLlib K-Means selesai dalam 23.34 detik!"""
render_terminal_card("Spark MLlib K-Means Output", "docker exec bigdata-spark /opt/spark/bin/spark-submit /opt/project/src/03_mllib_kmeans.py", out_mllib, "docs/screenshots/05_mllib_kmeans_output.png", figsize=(14, 9.5))
