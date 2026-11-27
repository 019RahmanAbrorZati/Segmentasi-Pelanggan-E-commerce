#!/bin/bash
# ==============================================================================
# Script 01: Persiapan dan Unggah Dataset ke HDFS
# ==============================================================================

set -e

HDFS_DIR="/bigdata/online_retail/raw"
LOCAL_CSV="/opt/project/data/online_retail.csv"
LOG_DIR="/opt/project/outputs/logs"

mkdir -p "$LOG_DIR"
LOG_FILE="$LOG_DIR/hdfs_upload_verification.log"

echo "=================================================================" | tee "$LOG_FILE"
echo "  MEMULAI PROSES PERSIAPAN & UPLOAD KE HADOOP HDFS" | tee -a "$LOG_FILE"
echo "  Waktu: $(date)" | tee -a "$LOG_FILE"
echo "=================================================================" | tee -a "$LOG_FILE"

# 1. Pastikan NameNode siap dan keluar dari safemode
echo "[1/4] Memeriksa status HDFS NameNode..." | tee -a "$LOG_FILE"
hdfs dfsadmin -safemode get | tee -a "$LOG_FILE"
hdfs dfsadmin -safemode wait | tee -a "$LOG_FILE"

# 2. Buat direktori target di HDFS
echo "[2/4] Membuat direktori di HDFS: $HDFS_DIR" | tee -a "$LOG_FILE"
hdfs dfs -mkdir -p "$HDFS_DIR"
echo "Direktori $HDFS_DIR berhasil disiapkan." | tee -a "$LOG_FILE"

# 3. Upload file ke HDFS
echo "[3/4] Mengunggah $LOCAL_CSV ke $HDFS_DIR/ ..." | tee -a "$LOG_FILE"
hdfs dfs -put -f "$LOCAL_CSV" "$HDFS_DIR/"
echo "Upload file ke HDFS selesai." | tee -a "$LOG_FILE"

# 4. Verifikasi file di HDFS
echo "[4/4] Verifikasi penyimpanan di HDFS:" | tee -a "$LOG_FILE"
echo "--- Daftar File (hdfs dfs -ls) ---" | tee -a "$LOG_FILE"
hdfs dfs -ls "$HDFS_DIR" | tee -a "$LOG_FILE"

echo "--- Ukuran File (hdfs dfs -du -h) ---" | tee -a "$LOG_FILE"
hdfs dfs -du -h "$HDFS_DIR" | tee -a "$LOG_FILE"

echo "--- Cuplikan 5 Baris Pertama File di HDFS (hdfs dfs -cat | head -n 5) ---" | tee -a "$LOG_FILE"
hdfs dfs -cat "$HDFS_DIR/online_retail.csv" | head -n 5 | tee -a "$LOG_FILE"

echo "=================================================================" | tee -a "$LOG_FILE"
echo "  VERIFIKASI HDFS BERHASIL DISIMPAN KE: $LOG_FILE" | tee -a "$LOG_FILE"
echo "=================================================================" | tee -a "$LOG_FILE"
