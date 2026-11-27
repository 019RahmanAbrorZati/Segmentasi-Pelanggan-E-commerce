#!/bin/bash
# ==============================================================================
# Script Verifikasi Tambahan Status Cluster HDFS & DataNode
# ==============================================================================

HDFS_DIR="/bigdata/online_retail/raw"
LOG_DIR="/opt/project/outputs/logs"
mkdir -p "$LOG_DIR"
VERIFY_LOG="$LOG_DIR/hdfs_cluster_report.log"

echo "=== HDFS DFSADMIN REPORT ===" | tee "$VERIFY_LOG"
hdfs dfsadmin -report | tee -a "$VERIFY_LOG"

echo "=== HDFS FILE STATUS ===" | tee -a "$VERIFY_LOG"
hdfs dfs -ls -R /bigdata | tee -a "$VERIFY_LOG"
hdfs dfs -stat "File: %n, Size: %b bytes, Block size: %o, Replication: %r" "$HDFS_DIR/online_retail.csv" | tee -a "$VERIFY_LOG"
