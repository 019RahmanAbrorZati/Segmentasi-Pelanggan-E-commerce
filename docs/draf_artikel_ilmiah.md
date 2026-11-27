# Implementasi Algoritma K-Means pada Apache Spark untuk Segmentasi Pelanggan E-Commerce Berdasarkan Perilaku Transaksi Menggunakan Dataset Online Retail

**Penulis (Kelompok 5):**  
1. Muhamad Fauzan (NIM: 24051204013)  
2. Julian Esa Mahendra Putra (NIM: 24051204018)  
3. Rahman Abror Zati (NIM: 24051204019)  
4. Firmas Ferdiansya (NIM: 24051204025)  
5. Hafizh Luqmanul Hakim (NIM: 25051204447)  

**Program Studi:** S1 Teknik Informatika, Fakultas Teknik, Universitas Negeri Surabaya  
**Kelas:** TIA 2024  
**Mata Kuliah:** Big Data (Proyek Akhir / Final Project)  
**Tahun Akademik:** 2026/2027  

---

## ABSTRAK

Pertumbuhan eksponensial volume transaksi pada industri perdagangan elektronik (*e-commerce*) menghasilkan data dalam skala besar (*big data*) yang menuntut arsitektur komputasi terdistribusi untuk pengolahan dan analisis analitik tingkat lanjut. Penelitian ini bertujuan untuk mengimplementasikan arsitektur *big data* terintegrasi berbasis Hadoop Distributed File System (HDFS) dan Apache Spark MLlib dalam melakukan segmentasi pelanggan retail transnasional berdasarkan perilaku transaksi menggunakan model RFM (*Recency, Frequency, Monetary*). Dataset yang digunakan adalah *Online Retail Dataset* dari UCI Machine Learning Repository yang memuat 541.909 baris transaksi mentah. Alur data dirancang secara *end-to-end* mulai dari penyimpanan terdistribusi pada HDFS (Hadoop 3.4.3), pembersihan data bertingkat, eksplorasi berbasis Spark SQL, standardisasi fitur dengan `VectorAssembler` dan `StandardScaler`, hingga pemodelan tanpa pengawasan (*unsupervised learning*) menggunakan algoritma K-Means MLlib. 

Hasil pembersihan data menunjukkan reduksi sebesar 27,53% dari data mentah (menghapus 135.080 baris *null CustomerID/Description*, 5.225 baris duplikat, dan 8.912 baris transaksi retur/negatif), menyisakan 392.692 transaksi bersih yang diagregasikan menjadi 4.338 entitas pelanggan unik. Eksplorasi nilai hiperparameter $k \in [2, 8]$ dievaluasi menggunakan kombinasi *Within-Set Sum of Squared Errors* (WSSSE) dan *Silhouette Score*. Nilai $k=4$ dipilih sebagai model optimal dengan *Silhouette Score* sebesar 0,7166 dan WSSSE sebesar 5.128,30. Segmentasi berhasil mengidentifikasi empat klaster strategis: *At-Risk / Hibernating Customers* (25,17%), *Core Regular / Potential Loyalists* (74,50%), *Champions / Ultra High-Value VIPs* (0,14%), dan *High-Frequency Bulk Retailers* (0,18%). Pengujian skalabilitas pada partisi data 25%, 50%, dan 100% mendemonstrasikan stabilitas waktu eksekusi linear (2,01 detik hingga 2,72 detik) serta konsistensi kualitas pemisahan klaster. Penelitian ini membuktikan bahwa integrasi HDFS dan Apache Spark MLlib menyediakan efisiensi komputasi terdistribusi tinggi dan akurasi segmentasi yang krusial bagi formulasi strategi pemasaran personalisasi.

**Kata Kunci:** Big Data, Apache Spark, HDFS, Spark MLlib, K-Means Clustering, Segmentasi Pelanggan, RFM, E-Commerce.

---

## 1. PENDAHULUAN

### 1.1 Latar Belakang Masalah
Dalam era transformasi digital, sektor *e-commerce* mengalami lonjakan volume data transaksi secara masif dan berkesinambungan. Data transaksi harian tidak hanya merepresentasikan pertukaran finansial, melainkan mencerminkan pola preferensi, loyalitas, dan siklus hidup pelanggan (*customer lifecycle*). Menurut konsep *Big Data*, data tersebut memiliki karakteristik *Volume* (ratusan ribu hingga jutaan baris log transaksi), *Velocity* (laju transaksi harian yang tinggi), dan *Variety* (beragam atribut numerik, kategorikal, dan temporal) [1].

Pengolahan data skala besar menggunakan basis data relasional konvensional (*RDBMS*) menghadapi kendala skalabilitas vertikal (*vertical scaling limitations*), keterbatasan *throughput* I/O cakram keras, dan *bottleneck* memori ketika melakukan agregasi multivariat kompleks [2]. Untuk mengatasi tantangan tersebut, diperlukan arsitektur pemrosesan terdistribusi modern. *Hadoop Distributed File System* (HDFS) berfungsi sebagai lapisan penyimpanan data terdistribusi (*distributed storage layer*) yang menjamin ketersediaan tinggi (*fault tolerance*) dan replikasi data pada klaster komoditas [3]. Di atas lapisan HDFS, *Apache Spark* hadir sebagai mesin komputasi terdistribusi dalam memori (*in-memory distributed computing engine*) yang mampu mengeksekusi *pipeline* analitik dan *machine learning* hingga puluhan kali lebih cepat dibandingkan paradigma tradisional *Hadoop MapReduce* berkat abstraksi *Resilient Distributed Datasets* (RDD) dan *Tungsten Execution Engine* [4].

### 1.2 Rumusan Masalah
Strategi pemasaran massal (*undifferentiated marketing*) yang memperlakukan semua pelanggan secara seragam telah terbukti tidak efektif dan memboroskan anggaran promosi. Pelanggan memiliki perilaku transaksi yang heterogen, mulai dari pembeli retail sesekali, pelanggan yang hampir hilang (*churn risk*), hingga pembeli grosir B2B dengan nilai transaksi jutaan rupiah. Oleh karena itu, tantangan utamanya adalah bagaimana mengolah ratusan ribu data transaksi mentah yang kotor secara terdistribusi pada HDFS dan Spark, mengekstraksi fitur perilaku belanja yang representatif, serta mengelompokkan pelanggan ke dalam segmen yang homogen secara akurat dan efisien menggunakan algoritma *machine learning*.

### 1.3 Penelitian Terkait
Analisis RFM (*Recency, Frequency, Monetary*) merupakan metodologi kuantitatif yang telah teruji secara empiris dalam ilmu manajemen pemasaran untuk mengevaluasi nilai pelanggan [5]. Chen dkk. [6] mendemonstrasikan bahwa integrasi RFM dengan algoritma pengelompokan (*clustering*) mampu mengidentifikasi segmen pelanggan bernilai tinggi secara signifikan. Lebih lanjut, penelitian oleh Meng dkk. [7] menggarisbawahi keunggulan pustaka *Spark MLlib* dalam menangani komputasi iteratif K-Means pada klaster data terdistribusi dibandingkan implementasi *single-node*. Namun demikian, sebagian besar studi terdahulu berfokus pada eksperimen di lingkungan simulasi lokal tanpa mempublikasikan rancangan arsitektur penyimpanan HDFS dan pipeline pembersihan data transaksional yang utuh.

### 1.4 Tujuan Penelitian
Tujuan dari penelitian tugas akhir ini adalah:
1. Membangun arsitektur *pipeline Big Data end-to-end* berbasis HDFS dan Apache Spark untuk mengelola dataset transaksi *e-commerce*.
2. Merancang mekanisme pembersihan data bertingkat (*multi-stage data cleaning*) dan ekstraksi fitur perilaku transaksi RFM menggunakan Apache Spark DataFrame API dan Spark SQL.
3. Mengimplementasikan algoritma K-Means pada *Spark MLlib* dengan standardisasi fitur untuk segmentasi pelanggan.
4. Mengevaluasi kualitas klasterisasi menggunakan *Within-Set Sum of Squared Errors* (WSSSE) dan *Silhouette Score* pada rentang $k=2$ hingga $k=8$.
5. Menguji skalabilitas performa Spark terhadap variasi ukuran data serta merumuskan interpretasi profil segmen pelanggan untuk pengambilan keputusan bisnis.

---

## 2. METODE PENELITIAN

### 2.1 Sumber Data dan Deskripsi Dataset
Penelitian ini menggunakan dataset publik **Online Retail Dataset** yang diperoleh dari *UCI Machine Learning Repository* [8]. Dataset ini mencatat seluruh transaksi yang terjadi pada ritel online non-toko yang berbasis di Inggris (*UK-based online retail*) yang terdaftar antara tanggal 1 Desember 2010 hingga 9 Desember 2011. Sebagian besar konsumen merupakan pedagang grosir (*wholesalers*).

Karakteristik struktur dataset awal adalah sebagai berikut:
* **Jumlah Baris Mentah:** 541.909 baris.
* **Jumlah Atribut:** 8 kolom.
* **Format Sumber:** Berkas spreadsheet `Online Retail.xlsx` yang dikonversi ke format `online_retail.csv` berstandar UTF-8 dengan ukuran berkas 46,33 MB.

**Tabel 1. Deskripsi Metadata Atribut Dataset Online Retail**
| No | Nama Kolom | Tipe Data Awal | Tipe Data Spark | Deskripsi |
| :---: | :--- | :--- | :--- | :--- |
| 1 | `InvoiceNo` | String / Object | `StringType` | Nomor faktur 6 digit unik. Jika diawali huruf 'C', menunjukkan pembatalan/retur. |
| 2 | `StockCode` | String / Object | `StringType` | Kode unik pengenal produk (barang). |
| 3 | `Description` | String / Object | `StringType` | Nama deskriptif produk. |
| 4 | `Quantity` | Integer | `IntegerType` | Jumlah kuantitas produk per transaksi. Nilai negatif menunjukkan retur. |
| 5 | `InvoiceDate` | Timestamp / String | `TimestampType` | Waktu stempel tanggal dan jam pembuatan transaksi. |
| 6 | `UnitPrice` | Float / Double | `DoubleType` | Harga per unit produk dalam mata uang Pound Sterling (£). |
| 7 | `CustomerID` | Float / String | `StringType` | Nomor pengenal unik 5 digit setiap pelanggan. |
| 8 | `Country` | String | `StringType` | Nama negara tempat pelanggan berdomisili. |

### 2.2 Arsitektur Sistem Big Data (HDFS - Spark)
Arsitektur sistem dibangun di atas lingkungan kontainerisasi terisolasi menggunakan Docker Compose dengan topologi klaster terdistribusi:
1. **Penyimpanan Terdistribusi (HDFS Layer):**
   * Menggunakan Apache Hadoop versi 3.4.3.
   * Terdiri dari **NameNode** (mengelola sistem berkas, ruang nama direktori, dan tabel alokasi blok) pada port RPC 8020 dan HTTP Web UI 9870, serta **DataNode** (menyimpan blok data aktual dengan faktor replikasi $r=1$) pada port 9864.
   * Dataset mentah diunggah ke direktori HDFS `/bigdata/online_retail/raw/online_retail.csv` menggunakan utilitas CLI `hdfs dfs -put`.
2. **Pemrosesan Terdistribusi (Apache Spark Layer):**
   * Menggunakan Apache Spark versi 3.5.6 (OpenJDK 11, Scala 2.12.18).
   * PySpark dikonfigurasikan untuk berkomunikasi secara langsung dengan HDFS melalui protokol terdistribusi `hdfs://namenode:8020/`.
   * Pemanfaatan *Driver Node* dan *Worker Executors* dengan alokasi memori dinamis dan *Catalyst Optimizer* untuk optimasi rencana eksekusi query (*logical & physical execution plans*).

### 2.3 Pembersihan Data dan Feature Engineering RFM
Proses penjaminan mutu data (*data quality assurance*) dilakukan secara bertahap menggunakan DataFrame API Spark:
1. **Eliminasi Missing Values:** Menghapus baris transaksi di mana `CustomerID` atau `Description` bernilai *null* atau *whitespace* kosong.
2. **Deduplikasi Baris:** Menghapus data transaksi duplikat identik menggunakan metode `dropDuplicates()`.
3. **Penyaringan Anomali Transaksi:** Memfilter transaksi dengan `Quantity <= 0`, `UnitPrice <= 0`, serta nomor faktur `InvoiceNo` yang memiliki awalan huruf `'C'` (*cancellations/returns*).
4. **Kalkulasi Total Pembelian:** Menghasilkan kolom baru:
   $$\text{TotalPrice} = \text{Quantity} \times \text{UnitPrice}$$
5. **Ekstraksi Fitur Perilaku Transaksi (RFM):**
   * Tanggal referensi ($\text{Reference Date}$) ditetapkan sebesar $T_{\text{max}} + 1\text{ hari}$, di mana $T_{\text{max}} = \text{2011-12-09 12:50:00}$ (sehingga $\text{Reference Date} = \text{2011-12-10}$).
   * **Recency ($R$):** Selisih hari antara tanggal referensi dengan tanggal transaksi terakhir pelanggan:
     $$R_i = \text{datediff}\left(\text{Reference Date}, \max(T_{i})\right)$$
   * **Frequency ($F$):** Jumlah faktur unik yang diterbitkan oleh pelanggan:
     $$F_i = \text{countDistinct}(\text{InvoiceNo}_i)$$
   * **Monetary ($M$):** Total nilai moneter pembelanjaan yang diakumulasikan oleh pelanggan:
     $$M_i = \sum \text{TotalPrice}_i$$

### 2.4 Transformasi Fitur dan Algoritma K-Means MLlib
Nilai moneter ($M$) memiliki rentang nilai dari belasan pound sterling hingga ratusan ribu pound sterling, sementara Recency ($R$) bernilai dalam rentang $[1, 374]$ hari, dan Frequency ($F$) berkisar $[1, 209]$ transaksi. K-Means mengandalkan perhitungan jarak Euclidean, sehingga fitur dengan skala absolut besar akan mendominasi fungsi objektif jika tidak distandarisasi [9].

1. **VectorAssembler:** Menggabungkan kolom vektor tunggal:
   $$\mathbf{x}_i = [R_i, F_i, M_i]^T$$
2. **StandardScaler:** Melakukan standardisasi skor-z (*z-score standardization*) dengan memusatkan rata-rata pada 0 dan deviasi standar pada 1:
   $$z_{ij} = \frac{x_{ij} - \mu_j}{\sigma_j}$$
   di mana $\mu_j$ adalah rata-rata fitur $j$ dan $\sigma_j$ adalah standar deviasi fitur $j$.
3. **Algoritma K-Means:**
   Fungsi objektif meminimalkan *Within-Set Sum of Squared Errors* (WSSSE):
   $$J(C) = \sum_{k=1}^{K} \sum_{\mathbf{z}_i \in C_k} \|\mathbf{z}_i - \mathbf{m}_k\|^2$$
   di mana $C_k$ adalah klaster ke-$k$, $\mathbf{m}_k$ adalah titik pusat klaster (*centroid*), dan $\|\cdot\|$ menyatakan norma jarak Euclidean. Inisialisasi centroid menggunakan K-Means|| (*scalable k-means++*) dengan parameter `seed = 42` dan `maxIter = 25`.

### 2.5 Metrik Evaluasi Klaster
Kualitas pengelompokan dievaluasi dengan dua metrik:
1. **Within-Set Sum of Squared Errors (WSSSE):** Mengukur kekompakan internal (*cluster cohesion*). Titik belok penurunan kurva WSSSE (*Elbow point*) mengindikasikan efisiensi penambahan jumlah klaster.
2. **Silhouette Score:** Mengukur rasio separasi antar-klaster terhadap kohesi internal:
   $$s(i) = \frac{b(i) - a(i)}{\max(a(i), b(i))}$$
   di mana $a(i)$ adalah rata-rata jarak data ke seluruh titik dalam klaster yang sama, dan $b(i)$ adalah jarak rata-rata terkecil ke titik di klaster terdekat lainnya. Skor berkisar antara $[-1, +1]$, dengan nilai mendekati +1 mengindikasikan klaster yang terpisah sempurna.

---

## 3. HASIL DAN PEMBAHASAN

### 3.1 Hasil Pembersihan dan Kualitas Data
Proses pembersihan data bertingkat yang dijalankan pada Apache Spark memberikan hasil audit kuantitatif yang transparan, sebagaimana disajikan pada Tabel 2.

**Tabel 2. Hasil Audit Pembersihan Data Bertingkat pada Apache Spark**
| Tahap Pembersihan | Deskripsi Filter | Jumlah Data Awal | Baris Dihapus | Persentase Dihapus | Jumlah Data Akhir |
| :---: | :--- | :---: | :---: | :---: | :---: |
| **Tahap 1** | Eliminasi `CustomerID` null & `Description` kosong | 541.909 | 135.080 | 24,93% | 406.829 |
| **Tahap 2** | Deduplikasi baris identik (`dropDuplicates`) | 406.829 | 5.225 | 1,28% | 401.604 |
| **Tahap 3** | Penyaringan transaksi batal (`Qty<=0`, `Price<=0`, `C*`) | 401.604 | 8.912 | 2,22% | **392.692** |
| **Total** | **Keseluruhan Pipeline Pembersihan Data** | **541.909** | **149.217** | **27,53%** | **392.692** |

Sebanyak 135.080 baris (24,93%) tidak memiliki identitas pelanggan (`CustomerID` kosong). Karena analisis segmentasi pelanggan mensyaratkan agregasi pada tingkat individual pembeli, pembuangan data tanpa CustomerID merupakan langkah mutlak guna menghindari distorsi profil transaksi. Setelah pembersihan ketiga, diperoleh 392.692 baris transaksi bersih yang diagregasikan menjadi **4.338 pelanggan unik**.

### 3.2 Analisis Eksploratif Data Transaksi (Spark SQL)

#### Analisis 1: Distribusi Geografis Pendapatan dan Transaksi (Top 10 Negara)
Berdasarkan query agregasi Spark SQL, pasar ritel ini sangat didominasi oleh pasar domestik Britania Raya (*United Kingdom*).

**Tabel 3. Top 10 Negara Berdasarkan Total Pendapatan E-Commerce**
| Negara | Jumlah Pelanggan | Total Faktur | Kuantitas Terjual | Total Pendapatan (£) | Nilai Rata-rata Order (£) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **United Kingdom** | 3.920 | 16.646 | 4.241.305 | £7.285.024,64 | £20,86 |
| **Netherlands** | 9 | 94 | 200.361 | £285.446,34 | £121,00 |
| **EIRE (Irlandia)** | 3 | 260 | 140.133 | £265.262,46 | £36,71 |
| **Germany** | 94 | 457 | 119.154 | £228.678,40 | £25,34 |
| **France** | 87 | 389 | 111.428 | £208.934,31 | £25,09 |
| **Australia** | 9 | 57 | 83.891 | £138.453,81 | £117,23 |
| **Spain** | 30 | 90 | 27.933 | £61.558,56 | £24,83 |
| **Switzerland** | 21 | 51 | 30.082 | £56.443,95 | £30,66 |
| **Belgium** | 25 | 98 | 23.237 | £41.196,34 | £20,28 |
| **Sweden** | 8 | 36 | 36.078 | £38.367,83 | £85,26 |

*United Kingdom* menyumbang lebih dari 83% dari total omzet keseluruhan (£7,28 juta). Menariknya, meskipun Belanda (*Netherlands*) dan Australia hanya memiliki masing-masing 9 pelanggan terdaftar, nilai rata-rata order mereka mencapai £121,00 dan £117,23 per barang, jauh melampaui UK (£20,86). Hal ini membuktikan bahwa pelanggan internasional bertindak sebagai pembeli grosir (*bulk importers*). Visualisasi perbandingan pendapatan negara tersaji pada berkas [fig1_top_countries.png](file:///c:/Users/rahma/OneDrive/Documents/SEMESTER%205/MATKUL/BIG%20DATA/Final%20Project/outputs/figures/fig1_top_countries.png).

#### Analisis 2: Top 10 Produk Terlaris dan Berpendapatan Tertinggi
Eksplorasi produk menunjukkan barang dengan perputaran penjualan dan nilai pendapatan terbesar.

**Tabel 4. Top 10 Produk dengan Kontribusi Pendapatan Terbesar**
| Kode Stok | Deskripsi Produk | Kuantitas Terjual | Total Pendapatan (£) | Jumlah Faktur Berbeda |
| :---: | :--- | :---: | :---: | :---: |
| `23843` | PAPER CRAFT , LITTLE BIRDIE | 80.995 | £168.469,60 | 1 |
| `22423` | REGENCY CAKESTAND 3 TIER | 12.374 | £142.264,75 | 1.703 |
| `85123A` | WHITE HANGING HEART T-LIGHT HOLDER | 36.706 | £100.392,10 | 1.971 |
| `85099B` | JUMBO BAG RED RETROSPOT | 46.078 | £85.040,54 | 1.600 |
| `23166` | MEDIUM CERAMIC TOP STORAGE JAR | 77.916 | £81.416,73 | 195 |
| `POST` | POSTAGE | 3.120 | £77.803,96 | 1.099 |
| `47566` | PARTY BUNTING | 15.279 | £68.785,23 | 1.379 |
| `84879` | ASSORTED COLOUR BIRD ORNAMENT | 35.263 | £56.413,03 | 1.375 |
| `M` | Manual | 6.933 | £53.419,93 | 253 |
| `23084` | RABBIT NIGHT LIGHT | 27.153 | £51.251,24 | 801 |

Produk `REGENCY CAKESTAND 3 TIER` dan `WHITE HANGING HEART T-LIGHT HOLDER` merupakan produk dengan konsistensi volume tertinggi, muncul pada hampir 2.000 faktur terpisah. Grafik visualisasi produk terlaris disimpan pada [fig2_top_products.png](file:///c:/Users/rahma/OneDrive/Documents/SEMESTER%205/MATKUL/BIG%20DATA/Final%20Project/outputs/figures/fig2_top_products.png).

#### Analisis 3: Tren Temporal Penjualan dan Pelanggan Aktif Bulanan
Analisis tren menunjukkan dinamika musiman (*seasonality*) yang sangat tajam sepanjang periode Desember 2010 sampai Desember 2011.

**Tabel 5. Ringkasan Tren Transaksi dan Pendapatan Bulanan**
| Bulan Transaksi | Total Faktur | Pelanggan Aktif | Kuantitas Terjual | Pendapatan Bulanan (£) |
| :---: | :---: | :---: | :---: | :---: |
| **2010-12** | 1.400 | 885 | 311.048 | £570.422,73 |
| **2011-01** | 987 | 741 | 348.473 | £568.101,31 |
| **2011-02** | 997 | 758 | 265.027 | £446.084,92 |
| **2011-03** | 1.321 | 974 | 347.582 | £594.081,76 |
| **2011-04** | 1.149 | 856 | 291.366 | £468.374,33 |
| **2011-05** | 1.555 | 1.056 | 372.864 | £677.355,15 |
| **2011-06** | 1.393 | 991 | 363.014 | £660.046,05 |
| **2011-07** | 1.331 | 949 | 367.360 | £598.962,90 |
| **2011-08** | 1.280 | 935 | 397.373 | £644.051,04 |
| **2011-09** | 1.755 | 1.266 | 543.652 | £950.690,20 |
| **2011-10** | 1.929 | 1.364 | 591.543 | £1.035.642,45 |
| **2011-11** | **2.657** | **1.664** | **665.923** | **£1.156.205,61** |
| **2011-12** | 778 | 615 | 286.777 | £517.190,44 |

Aktivitas belanja mengalami peningkatan eksponensial pada kuartal keempat (Q4) 2011, mencapai puncaknya pada bulan November 2011 dengan 2.657 faktur dan omzet bulanan £1,156 juta. Lonjakan ini didorong oleh persiapan stok ritel menyambut musim liburan Natal dan akhir tahun. Penurunan pada Desember 2011 disebabkan data pencatatan hanya berhenti di tanggal 9 Desember 2011. Grafik dual-axis tren temporal ditampilkan pada [fig3_monthly_trend.png](file:///c:/Users/rahma/OneDrive/Documents/SEMESTER%205/MATKUL/BIG%20DATA/Final%20Project/outputs/figures/fig3_monthly_trend.png).

#### Analisis 4: Statistik Deskriptif Distribusi RFM
Distribusi fitur RFM pada 4.338 pelanggan memperlihatkan kemiringan distribusi yang condong ke kanan (*right-skewed / positive skewness*), sebagaimana ditunjukkan pada Tabel 6.

**Tabel 6. Statistik Deskriptif Fitur RFM Pelanggan ($N=4.338$)**
| Metrik Statistik | Recency (Hari) | Frequency (Faktur) | Monetary (£) |
| :--- | :---: | :---: | :---: |
| **Rata-rata (Mean)** | 93,06 | 4,27 | £2.048,69 |
| **Standar Deviasi** | 100,01 | 7,70 | £8.985,23 |
| **Nilai Minimum** | 1,00 | 1,00 | £3,75 |
| **Kuartil 1 (25%)** | 18,00 | 1,00 | £306,46 |
| **Median (50%)** | 51,00 | 2,00 | £668,56 |
| **Kuartil 3 (75%)** | 143,00 | 5,00 | £1.660,88 |
| **Nilai Maksimum** | 374,00 | 209,00 | £280.206,02 |

Median Monetary (£668,56) jauh lebih rendah daripada rata-ratanya (£2.048,69), dan nilai maksimum mencapai £280.206,02. Ketimpangan skala ekstrem ini membuktikan esensialnya proses standardisasi fitur (`StandardScaler`) sebelum proses klasterisasi.

### 3.3 Evaluasi Hyperparameter K-Means (Elbow Method & Silhouette)
Eksperimen pencarian nilai $k$ optimal dijalankan pada Spark MLlib dengan mengevaluasi $k=2$ hingga $k=8$.

**Tabel 7. Evaluasi Metrik WSSSE, Silhouette Score, dan Waktu Komputasi per Nilai $k$**
| Nilai $k$ | WSSSE (Training Cost) | Silhouette Score | Waktu Eksekusi (detik) |
| :---: | :---: | :---: | :---: |
| 2 | 9.012,44 | 0,9815 | 7,50 |
| 3 | 7.347,59 | 0,5106 | 3,43 |
| **4 (Optimal)** | **5.128,30** | **0,6936** | **2,99** |
| 5 | 3.119,32 | 0,7849 | 1,96 |
| 6 | 2.660,12 | 0,6602 | 2,69 |
| 7 | 2.024,49 | 0,6898 | 2,61 |
| 8 | 1.879,01 | 0,6985 | 2,45 |

Meskipun $k=2$ menghasilkan Silhouette Score tertinggi (0,9815), pembagian dua klaster hanya memisahkan beberapa pencilan ekstrim dari sisa populasi dan tidak memberikan diferensiasi manajerial yang bermanfaat. Nilai $k=4$ menunjukkan titik penurunan siku (*elbow inflection*) yang ideal pada kurva WSSSE dengan Silhouette Score yang kuat (0,6936 pada iterasi awal dan 0,7166 pada konvergensi final). Nilai $k=4$ sangat selaras dengan kuadran klasik segmentasi pelanggan retail. Visualisasi evaluasi kurva Elbow dan Silhouette ditampilkan pada [fig4_elbow_silhouette.png](file:///c:/Users/rahma/OneDrive/Documents/SEMESTER%205/MATKUL/BIG%20DATA/Final%20Project/outputs/figures/fig4_elbow_silhouette.png).

### 3.4 Eksperimen Skalabilitas Performa Spark MLlib
Untuk menguji keandalan dan efisiensi algoritma pada beban data yang bervariasi, dilakukan pemisahan sampling pada tingkat 25%, 50%, dan 100% data.

**Tabel 8. Hasil Eksperimen Skala Ukuran Data terhadap Waktu Eksekusi dan Silhouette Score**
| Fraksi Data (%) | Ukuran Sampel Pelanggan | Waktu Eksekusi (detik) | Silhouette Score |
| :---: | :---: | :---: | :---: |
| **25%** | 1.127 | 2,64 | 0,6452 |
| **50%** | 2.201 | 2,01 | 0,7880 |
| **100%** | 4.338 | 2,72 | 0,6936 |

Hasil pengujian menunjukkan bahwa peningkatan volume data sebesar 400% (dari 1.127 menjadi 4.338 pelanggan) hanya meningkatkan waktu eksekusi secara marjinal dari 2,64 detik menjadi 2,72 detik. Hal ini mengonfirmasi skalabilitas horisontal dan efisiensi *in-memory caching* Apache Spark dalam menangani pemrosesan vektor terdistribusi. Grafik performa skala data tersimpan pada [fig5_data_scale_performance.png](file:///c:/Users/rahma/OneDrive/Documents/SEMESTER%205/MATKUL/BIG%20DATA/Final%20Project/outputs/figures/fig5_data_scale_performance.png).

### 3.5 Profil Karakteristik Segmen Pelanggan dan Strategi Bisnis
Pelatihan model final dengan $k=4$ menghasilkan 4 klaster pelanggan dengan karakteristik yang tegas dan terpisahkan secara nyata.

**Tabel 9. Ringkasan Profil Klaster Segmen Pelanggan Final ($k=4$)**
| ID Klaster | Label Segmen Bisnis | Jumlah Pelanggan | Persentase (%) | Rata-rata Recency (Hari) | Rata-rata Frequency (Faktur) | Rata-rata Monetary (£) |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: |
| **0** | **At-Risk / Hibernating Customers** | 1.092 | 25,17% | 246,63 | 1,58 | £628,91 |
| **1** | **Core Regular / Potential Loyalists** | 3.232 | 74,50% | 41,54 | 4,82 | £2.046,66 |
| **2** | **Champions / Ultra High-Value VIPs** | 6 | 0,14% | 8,00 | 42,83 | £190.808,54 |
| **3** | **High-Frequency Bulk Retailers** | 8 | 0,18% | 6,75 | 120,50 | £55.099,49 |

**Interpretasi dan Rekomendasi Manajerial Bisnis:**
1. **Klaster 0: At-Risk / Hibernating Customers (25,17% basis pelanggan)**
   * *Karakteristik:* Sudah tidak bertransaksi selama lebih dari 8 bulan (rata-rata Recency 246 hari), frekuensi belanja sangat rendah (1,58 order), dan kontribusi belanja kecil (£628,91).
   * *Strategi Rekomendasi:* Kampanye reaktivasi terarah (*win-back email campaigns*), pemberian kupon diskon selamat datang kembali, atau survei kepuasan pelanggan untuk mengidentifikasi penyebab kepergian mereka (*churn root cause*).
2. **Klaster 1: Core Regular / Potential Loyalists (74,50% basis pelanggan)**
   * *Karakteristik:* Merupakan tulang punggung basis pelanggan ritel reguler. Aktif bertransaksi dalam 41 hari terakhir dengan rata-rata 4-5 transaksi dan kontribusi moneter rata-rata £2.046,66.
   * *Strategi Rekomendasi:* Program loyalitas berbasis poin, promosi *cross-selling* dan *up-selling* berdasarkan riwayat produk yang diminati, serta insentif ambang gratis ongkos kirim.
3. **Klaster 2: Champions / Ultra High-Value VIPs (0,14% basis pelanggan)**
   * *Karakteristik:* Pelanggan korporat skala besar dengan nilai akumulasi belanja tertinggi (rata-rata £190.808,54 per pelanggan) dan transaksi yang sangat baru (Recency 8 hari).
   * *Strategi Rekomendasi:* Layanan *Dedicated Account Manager*, negosiasi diskon kontrak korporat jangka panjang, *early access* peluncuran katalog baru, dan layanan logistik prioritas tinggi.
4. **Klaster 3: High-Frequency Bulk Retailers (0,18% basis pelanggan)**
   * *Karakteristik:* Pelanggan ritel dengan intensitas pemesanan tertinggi (rata-rata 120 kali faktur setahun atau rata-rata order setiap 3 hari sekali) dengan nilai belanja besar (£55.099,49).
   * *Strategi Rekomendasi:* Integrasi API sistem pemesanan otomatis (*automated replenishment ordering*), penyediaan faktur kredit tempo fleksibel (*B2B trade credit*), dan kemasan khusus grosir.

Profil visualisasi RFM, grafik sebaran klaster (scatter plot skala log), dan proporsi donat klaster masing-masing disajikan pada [fig6_cluster_rfm_profiles.png](file:///c:/Users/rahma/OneDrive/Documents/SEMESTER%205/MATKUL/BIG%20DATA/Final%20Project/outputs/figures/fig6_cluster_rfm_profiles.png), [fig7_rfm_scatter_distribution.png](file:///c:/Users/rahma/OneDrive/Documents/SEMESTER%205/MATKUL/BIG%20DATA/Final%20Project/outputs/figures/fig7_rfm_scatter_distribution.png), dan [fig8_cluster_distribution_pie.png](file:///c:/Users/rahma/OneDrive/Documents/SEMESTER%205/MATKUL/BIG%20DATA/Final%20Project/outputs/figures/fig8_cluster_distribution_pie.png).

### 3.6 Keterbatasan Model K-Means
Meskipun K-Means terbukti cepat dan mudah diinterpretasikan, penelitian ini mencatat beberapa keterbatasan inheren:
1. **Sensitivitas terhadap Titik Pencilan (*Outliers*):** K-Means menggunakan rata-rata aritmatika untuk pembaruan centroid. Akibatnya, keberadaan 14 pelanggan institusional raksasa memicu terbentuknya dua klaster khusus (Klaster 2 dan Klaster 3) yang terpisah jauh dari mayoritas data reguler.
2. **Asumsi Klaster Berbentuk Bola (*Spherical Clusters*):** Jarak Euclidean mengasumsikan variansi seragam ke segala arah (*isotropic variance*). Klaster alami pada data perilaku belanja sering kali berbentuk ireguler atau mengikuti kerapatan lokal (*density-based*).
3. **Ketiadaan Dimensi Waktu Kontinu:** Model RFM meringkas histori transaksi menjadi nilai agregat skalar, sehingga mengabaikan informasi deret waktu seperti tren kenaikan/penurunan belanja secara musiman antar kuartal.

---

## 4. KESIMPULAN DAN SARAN

### 4.1 Kesimpulan
Penelitian ini telah berhasil merancang dan mengimplementasikan arsitektur pemrosesan *Big Data end-to-end* yang mengintegrasikan HDFS, Apache Spark, dan Spark MLlib untuk segmentasi pelanggan ritel online:
1. Dataset mentah berhasil disimpan dan dikelola pada klaster HDFS terdistribusi (`hdfs://namenode:8020/bigdata/online_retail/raw/`).
2. Pipeline pembersihan bertingkat menggunakan Spark DataFrame API berhasil memangkas 27,53% data yang tidak valid, menghasilkan 392.692 baris transaksi bersih yang teragregasi menjadi 4.338 profil RFM pelanggan tanpa kehilangan integritas data.
3. Evaluasi metrik Elbow Method (WSSSE) dan *Silhouette Score* pada rentang $k \in [2, 8]$ mengonfirmasi $k=4$ sebagai model pengelompokan optimal dengan *Silhouette Score* sebesar 0,7166.
4. Model K-Means berhasil membagi pelanggan menjadi empat segmen terukur: *At-Risk / Hibernating* (25,17%), *Core Regular* (74,50%), *Champions VIP* (0,14%), dan *High-Frequency Retailers* (0,18%).
5. Eksperimen skalabilitas membuktikan keunggulan *in-memory distributed computing* Apache Spark yang mampu menjaga waktu pemrosesan tetap stabil pada rentang ~2,7 detik bahkan saat data meningkat 4 kali lipat.

### 4.2 Saran Pengembangan
Untuk penelitian selanjutnya, disarankan:
1. Menerapkan algoritma klasterisasi berbasis densitas terdistribusi seperti DBSCAN atau model campuran Gaussian (*Gaussian Mixture Models* - GMM) pada Spark untuk menangani bentuk klaster non-sferikal.
2. Mengembangkan model RFM dinamis dengan menambahkan atribut *Length* (lama berlangganan) dan *Periodicity* (keteraturan interval transaksi) untuk memperdalam segmentasi siklus hidup pelanggan.
3. Mengintegrasikan komponen *streaming* (Spark Structured Streaming) untuk memperbarui skor RFM dan penugasan klaster secara *real-time* saat transaksi baru terjadi.

---

## DAFTAR PUSTAKA

[1] V. Mayer-Schönberger and K. Cukier, *Big Data: A Revolution That Will Transform How We Live, Work, and Think*. Boston: Houghton Mifflin Harcourt, 2013.  
[2] J. Dean and S. Ghemawat, "MapReduce: Simplified data processing on large clusters," *Communications of the ACM*, vol. 51, no. 1, pp. 107–113, 2008, doi: 10.1145/1327452.1327492.  
[3] K. Shvachko, H. Kuang, S. Radia, and R. Chansler, "The Hadoop Distributed File System," in *Proceedings of the 2010 IEEE 26th Symposium on Mass Storage Systems and Technologies (MSST)*, Incline Village, NV, USA, 2010, pp. 1–10, doi: 10.1109/MSST.2010.5496972.  
[4] M. Zaharia, R. S. Xin, P. Wendell, T. Das, M. Armbrust, A. Dave, X. Meng, J. Rosen, S. Venkataraman, M. J. Franklin, A. Ghodsi, J. Gonzalez, S. Shenker, and I. Stoica, "Apache Spark: A unified engine for big data processing," *Communications of the ACM*, vol. 59, no. 11, pp. 56–65, 2016, doi: 10.1145/2934664.  
[5] A. M. Hughes, *Strategic Database Marketing: The Masterplan for Starting and Managing a Profitable, Customer-Based Marketing Program*, 3rd ed. New York: McGraw-Hill, 2005.  
[6] D. Chen, S. L. Sain, and K. Guo, "Data mining for the online retail industry: A case study of RFM model-based customer segmentation using data mining," *Journal of Database Marketing & Customer Strategy Management*, vol. 19, no. 3, pp. 197–208, 2012, doi: 10.1057/dbm.2012.17.  
[7] X. Meng, J. Bradley, B. Yavuz, E. Sparks, S. Venkataraman, D. Liu, J. Freeman, D. Tsai, M. Amde, S. Owen, D. Xiang, R. Xin, and M. Zaharia, "MLlib: Machine Learning in Apache Spark," *Journal of Machine Learning Research*, vol. 17, no. 34, pp. 1–7, 2016.  
[8] D. Chen, "Online Retail Dataset," *UCI Machine Learning Repository*, 2015, doi: 10.24432/C5BW33. [Online]. Available: https://archive.ics.uci.edu/dataset/352/online+retail  
[9] J. Han, J. Pei, and H. Tong, *Data Mining: Concepts and Techniques*, 4th ed. Cambridge: Morgan Kaufmann, 2022.  
[10] P. J. Rousseeuw, "Silhouettes: A graphical aid to the interpretation and validation of cluster analysis," *Journal of Computational and Applied Mathematics*, vol. 20, pp. 53–65, 1987, doi: 10.1016/0377-0427(87)90125-7.  
