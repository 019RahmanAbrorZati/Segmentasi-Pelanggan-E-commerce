# Proyek Akhir Mata Kuliah Big Data
## Implementasi Algoritma K-Means pada Apache Spark untuk Segmentasi Pelanggan E-Commerce Berdasarkan Perilaku Transaksi Menggunakan Dataset Online Retail

### Identitas Kelompok:
**Kelompok 5 — Kelas TIA 2024**  
* **Program Studi:** S1 Teknik Informatika, Fakultas Teknik, Universitas Negeri Surabaya  
* **Mata Kuliah:** Big Data (Praktikum & Proyek Akhir)  
* **Tahun Akademik:** 2026/2027  

**Anggota Kelompok:**
1. **Muhamad Fauzan** — NIM: 24051204013
2. **Julian Esa Mahendra Putra** — NIM: 24051204018
3. **Rahman Abror Zati** — NIM: 24051204019
4. **Firmas Ferdiansya** — NIM: 24051204025
5. **Hafizh Luqmanul Hakim** — NIM: 25051204447

---

### Pembagian Kontribusi Anggota Kelompok
Berikut pembagian peran dan tanggung jawab anggota Kelompok 5 dalam pengerjaan proyek akhir ini:

| No | Nama Anggota | NIM | Peran Utama | Rincian Tanggung Jawab & Kontribusi |
| :---: | :--- | :---: | :--- | :--- |
| 1 | **Muhamad Fauzan** | 24051204013 | *Data Preprocessing & Spark SQL* | Merancang pipeline pembersihan data bertingkat di Apache Spark, penanganan missing values dan anomali, kalkulasi `TotalPrice`, serta eksekusi 4 analisis eksploratif menggunakan Spark SQL. |
| 2 | **Julian Esa Mahendra Putra** | 24051204018 | *Feature Engineering & RFM Modeling* | Menentukan tanggal referensi transaksi, merumuskan agregasi perilaku transaksi RFM (*Recency, Frequency, Monetary*) pada Spark DataFrame, serta pengujian konsistensi data RFM. |
| 3 | **Rahman Abror Zati** | 24051204019 | *Infrastruktur Big Data & HDFS* | Setup dan orkestrasi klaster Docker (Hadoop HDFS 3.4.3 & Spark 3.5.6), otomasi konversi XLSX ke CSV, pengelolaan hak akses superuser `hadoop`, upload file ke HDFS (`hdfs dfs -put`), dan verifikasi klaster. |
| 4 | **Firmas Ferdiansya** | 24051204025 | *Machine Learning & Spark MLlib* | Implementasi pipeline Spark MLlib (`VectorAssembler`, `StandardScaler`), evaluasi hyperparameter K-Means ($k=2$ s/d $8$) dengan WSSSE & Silhouette Score, pengujian eksperimen skalabilitas data, dan penentuan $k$ optimal. |
| 5 | **Hafizh Luqmanul Hakim** | 25051204447 | *Visualisasi Data & Dokumentasi Ilmiah* | Pembuatan skrip visualisasi publikasi resolusi tinggi (300 DPI) di Matplotlib/Seaborn, penyusunan draf artikel ilmiah lengkap format akademik, perumusan interpretasi bisnis segmen klaster, dan README. |

---

## 1. Ringkasan Arsitektur Proyek

Proyek ini mengimplementasikan alur pemrosesan data besar (*Big Data Pipeline*) secara terintegrasi dan *end-to-end* tanpa melibatkan NoSQL/MongoDB (fokus penuh pada HDFS dan Apache Spark):

```mermaid
flowchart LR
    A["Sumber Data Mentah<br/>(Online Retail.xlsx / CSV)"] --> B["HDFS Storage Layer<br/>(Hadoop 3.4.3 NameNode + DataNode)"]
    B --> C["Apache Spark Engine<br/>(PySpark DataFrame & Spark SQL)"]
    C --> D["Data Cleaning &<br/>Ekstraksi Fitur RFM"]
    D --> E["Spark MLlib Pipeline<br/>(VectorAssembler + StandardScaler + K-Means)"]
    E --> F["Evaluasi & Eksperimen<br/>(Elbow WSSSE & Silhouette Score)"]
    F --> G["Visualisasi Publikasi (300 DPI)<br/>& Draf Artikel Ilmiah"]
```

* **Penyimpanan Terdistribusi:** Apache Hadoop 3.4.3 (HDFS) dengan NameNode (`:9870`, `:8020`) dan DataNode (`:9864`).
* **Pemrosesan Terdistribusi:** Apache Spark 3.5.6 (PySpark, Spark SQL, Spark MLlib) dengan Web UI (`:4040`).
* **Lingkungan Kontainer:** Docker Desktop & Docker Compose di atas arsitektur WSL 2.

---

## 2. Struktur Direktori Proyek

```text
Final Project/
├── Online Retail.xlsx               # Dataset mentah sumber (541.909 baris)
├── README.md                        # Panduan teknis dan operasional proyek
├── data/
│   ├── online_retail.csv            # Hasil konversi XLSX -> CSV (46,33 MB)
│   ├── rfm_data.csv                 # Fitur agregasi RFM (4.338 pelanggan)
│   └── customer_segmented_rfm.csv   # Data pelanggan dengan label klaster final
├── docker/
│   ├── docker-compose.yml           # Konfigurasi klaster HDFS & Apache Spark
│   └── conf/
│       ├── core-site.xml            # Konfigurasi HDFS fs.defaultFS
│       └── hdfs-site.xml            # Konfigurasi replikasi dan direktori data
├── docs/
│   ├── draf_artikel_ilmiah.md       # Draf artikel ilmiah format publikasi lengkap
│   └── screenshots/                 # Tempat menyimpan bukti screenshot praktikum/eksekusi
├── outputs/
│   ├── figures/                     # 8 grafik visualisasi publikasi ilmiah (300 DPI)
│   │   ├── fig1_top_countries.png
│   │   ├── fig2_top_products.png
│   │   ├── fig3_monthly_trend.png
│   │   ├── fig4_elbow_silhouette.png
│   │   ├── fig5_data_scale_performance.png
│   │   ├── fig6_cluster_rfm_profiles.png
│   │   ├── fig7_rfm_scatter_distribution.png
│   │   └── fig8_cluster_distribution_pie.png
│   ├── logs/                        # Catatan log eksekusi resmi
│   │   ├── dataset_schema.txt
│   │   └── hdfs_upload_verification.log
│   └── tables/                      # Tabel CSV hasil agregasi Spark SQL & MLlib
│       ├── cleaning_audit.csv
│       ├── cluster_profiles.csv
│       ├── customer_segmented_rfm.csv
│       ├── data_scale_experiment.csv
│       ├── kmeans_evaluation_metrics.csv
│       ├── monthly_sales_trend.csv
│       ├── rfm_data.csv
│       ├── rfm_descriptive_stats.csv
│       ├── top_10_countries.csv
│       └── top_10_products.csv
├── scripts/
│   ├── 01_convert_to_csv.py         # Skrip Python konversi Excel ke CSV
│   ├── 01_prepare_and_hdfs.sh       # Skrip shell upload & verifikasi HDFS
│   └── verify_hdfs.sh               # Skrip shell inspeksi status DFSAdmin
└── src/
    ├── 02_spark_preprocessing_eda.py # Pembersihan, RFM, dan 4 Analisis Spark SQL
    ├── 03_mllib_kmeans.py           # Pipeline MLlib K-Means, Evaluasi k, dan Profiling
    └── 04_visualizations.py         # Skrip rendering 8 grafik publikasi (Matplotlib/Seaborn)
```

---

## 3. Prasyarat Sistem
* **Sistem Operasi:** Windows 10/11 (64-bit) dengan WSL 2 aktif.
* **Docker Desktop:** Versi 4.x atau yang lebih baru (pastikan Docker Engine dalam status *Running*).
* **Python Host:** Python 3.10+ dengan pustaka `pandas`, `openpyxl`, `matplotlib`, `seaborn`.

---

## 4. Panduan Eksekusi Langkah-demi-Langkah

### Langkah 1: Konversi Dataset Excel ke CSV
Konversi dilakukan agar dataset kompatibel penuh untuk dibaca secara streaming/chunk oleh Apache Spark:
```powershell
python scripts/01_convert_to_csv.py
```
*Hasil:* Terbentuk berkas `data/online_retail.csv` berukuran ~46,33 MB dengan 541.909 baris transaksi.

### Langkah 2: Menjalankan Cluster Docker Hadoop & Spark
Buka PowerShell dan masuk ke direktori `docker/`:
```powershell
cd docker
docker compose up -d
docker ps
```
Pastikan 3 kontainer berikut berstatus `Up`:
* `bigdata-namenode` (port 9870, 8020)
* `bigdata-datanode` (port 9864)
* `bigdata-spark` (port 4040)

### Langkah 3: Unggah Data ke HDFS & Verifikasi Penyimpanan
Salin dataset CSV ke NameNode dan unggah ke direktori terdistribusi HDFS:
```powershell
# Kembali ke direktori utama
cd ..

# Salin file ke kontainer NameNode
docker cp data/online_retail.csv bigdata-namenode:/tmp/online_retail.csv

# Buat direktori dan upload ke HDFS sebagai user hadoop
docker exec -u hadoop bigdata-namenode hdfs dfs -mkdir -p /bigdata/online_retail/raw
docker exec -u hadoop bigdata-namenode hdfs dfs -put -f /tmp/online_retail.csv /bigdata/online_retail/raw/

# Verifikasi penyimpanan
docker exec -u hadoop bigdata-namenode hdfs dfs -ls /bigdata/online_retail/raw
docker exec -u hadoop bigdata-namenode hdfs dfs -du -h /bigdata/online_retail/raw
docker exec -u hadoop bigdata-namenode bash -c "hdfs dfs -cat /bigdata/online_retail/raw/online_retail.csv | head -n 5"
```
*Log verifikasi tersimpan otomatis di:* `outputs/logs/hdfs_upload_verification.log`.

### Langkah 4: Pembersihan Data, RFM, dan Analisis Spark SQL
Jalankan modul pra-pemrosesan di dalam kontainer Spark:
```powershell
docker exec bigdata-spark /opt/spark/bin/spark-submit --master local[*] /opt/project/src/02_spark_preprocessing_eda.py hdfs://namenode:8020/bigdata/online_retail/raw/online_retail.csv /opt/project/outputs
```
*Hasil:*
* Pembersihan data memangkas 27,53% baris kotor, menyisakan 392.692 baris transaksi bersih.
* Agregasi menghasilkan 4.338 entitas pelanggan unik dengan fitur RFM.
* Menghasilkan tabel CSV di `outputs/tables/`: `cleaning_audit.csv`, `top_10_countries.csv`, `top_10_products.csv`, `monthly_sales_trend.csv`, `rfm_descriptive_stats.csv`, dan `rfm_data.csv`.

### Langkah 5: Pemodelan K-Means Menggunakan Spark MLlib
Unggah data RFM ke HDFS dan jalankan pemodelan K-Means:
```powershell
# Unggah hasil RFM ke HDFS processed
docker cp outputs/tables/rfm_data.csv bigdata-namenode:/tmp/rfm_data.csv
docker exec -u hadoop bigdata-namenode hdfs dfs -mkdir -p /bigdata/online_retail/processed
docker exec -u hadoop bigdata-namenode hdfs dfs -put -f /tmp/rfm_data.csv /bigdata/online_retail/processed/

# Eksekusi pipeline machine learning MLlib
docker exec bigdata-spark /opt/spark/bin/spark-submit --master local[*] /opt/project/src/03_mllib_kmeans.py hdfs://namenode:8020/bigdata/online_retail/processed/rfm_data.csv /opt/project/outputs
```
*Hasil:*
* Standardisasi fitur menggunakan `StandardScaler`.
* Evaluasi $k=2$ sampai $k=8$ dengan WSSSE dan Silhouette Score.
* Pemilihan model optimal pada $k=4$ (Silhouette Score: 0,7166).
* Eksperimen skala subset data (25%, 50%, 100%).
* Hasil disimpan di `outputs/tables/`: `kmeans_evaluation_metrics.csv`, `cluster_profiles.csv`, `data_scale_experiment.csv`, dan `customer_segmented_rfm.csv`.

### Langkah 6: Pembuatan Visualisasi Grafik Publikasi (300 DPI)
Jalankan skrip visualisasi pada environment host:
```powershell
python src/04_visualizations.py
```
*Hasil:* 8 grafik beresolusi tinggi (300 DPI) dibuat di folder `outputs/figures/`.

---

## 5. Ringkasan Hasil Segmentasi Bisnis ($k=4$)

| ID Klaster | Label Segmen Bisnis | Jumlah Pelanggan | Persentase | Rata-rata Recency | Rata-rata Frequency | Rata-rata Monetary | Rekomendasi Strategi |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **0** | **At-Risk / Hibernating** | 1.092 | 25,17% | 246,63 hari | 1,58 order | £628,91 | *Win-back campaign*, kupon reaktivasi, survei kepuasan. |
| **1** | **Core Regular / Potential** | 3.232 | 74,50% | 41,54 hari | 4,82 order | £2.046,66 | Program loyalitas poin, *cross-selling*, *free shipping threshold*. |
| **2** | **Champions / Ultra High-Value** | 6 | 0,14% | 8,00 hari | 42,83 order | £190.808,54 | *Dedicated Account Manager*, diskon kontrak B2B, logistik VIP. |
| **3** | **High-Frequency Bulk Retailers**| 8 | 0,18% | 6,75 hari | 120,50 order | £55.099,49 | Otomatisasi pemesanan berkala (API order), kredit tempo grosir. |

---

## 6. Panduan Menaruh Screenshot Bukti Eksekusi

Untuk kebutuhan penyusunan laporan akhir praktikum atau lampiran artikel, simpan tangkapan layar (*screenshot*) pada direktori `docs/screenshots/`:

1. **`docs/screenshots/01_docker_containers.png`**  
   * Bukti output perintah PowerShell `docker ps` yang menunjukkan kontainer `bigdata-namenode`, `bigdata-datanode`, dan `bigdata-spark` berjalan aktif.
2. **`docs/screenshots/02_hdfs_web_ui.png`**  
   * Buka browser dan akses Web UI Hadoop NameNode: `http://localhost:9870`. Ambil tangkapan layar tab *Overview* (kapasitas DFS) dan menu *Utilities -> Browse the file system* pada path `/bigdata/online_retail/raw/`.
3. **`docs/screenshots/03_hdfs_cli_verification.png`**  
   * Bukti eksekusi CLI `hdfs dfs -ls /bigdata/online_retail/raw`, `hdfs dfs -du -h`, dan cuplikan data `hdfs dfs -cat | head -n 5`.
4. **`docs/screenshots/04_spark_ui_jobs.png`**  
   * Buka browser dan akses Spark Web UI: `http://localhost:4040` saat skrip Spark berjalan, menunjukkan daftar *Jobs*, *Stages*, dan *Storage*.
5. **`docs/screenshots/05_mllib_kmeans_output.png`**  
   * Tangkapan layar terminal yang menampilkan tabel evaluasi metrik $k=2$ s/d $8$ (WSSSE & Silhouette), profil 4 klaster, dan hasil eksperimen skala data.
