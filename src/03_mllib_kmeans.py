"""
================================================================================
03_mllib_kmeans.py
Segmentasi Pelanggan Menggunakan Apache Spark MLlib (K-Means Clustering)
================================================================================
Alur:
1. Membaca data RFM pelanggan hasil preprocessing Spark
2. Feature Transformation (VectorAssembler) & Feature Scaling (StandardScaler)
3. Evaluasi hyperparameter k = 2 s/d 8 (Elbow Method / WSSSE & Silhouette Score)
4. Pelatihan Model Final K-Means dengan k optimal
5. Eksperimen Skala Data & Performa (25%, 50%, 100% data)
6. Pembuatan Profil Klaster & Interpretasi Segmen Bisnis
7. Ekspor seluruh metrik, tabel profil segmen, dan data berlabel klaster
================================================================================
"""

import sys
import os
import time
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator

def init_spark():
    print("[1/6] Inisialisasi Spark MLlib Session...")
    spark = SparkSession.builder \
        .appName("OnlineRetail_CustomerSegmentation_KMeans") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    print(f"SparkSession aktif. Spark Version: {spark.version}")
    return spark

def run_kmeans_pipeline(spark, rfm_csv_path, output_dir):
    total_start = time.time()
    os.makedirs(f"{output_dir}/tables", exist_ok=True)
    os.makedirs(f"{output_dir}/logs", exist_ok=True)
    
    # --------------------------------------------------------------------------
    # 1. Baca Data RFM
    # --------------------------------------------------------------------------
    if not rfm_csv_path.startswith("hdfs://") and not rfm_csv_path.startswith("file://"):
        rfm_csv_path = f"file://{os.path.abspath(rfm_csv_path)}"
        
    print(f"\n[2/6] Membaca data RFM dari: {rfm_csv_path}")
    rfm_df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv(rfm_csv_path)
    
    total_customers = rfm_df.count()
    print(f"Total baris data RFM pelanggan: {total_customers:,}")
    rfm_df.show(5, truncate=False)
    
    # --------------------------------------------------------------------------
    # 2. Feature Assembly & Scaling
    # --------------------------------------------------------------------------
    print("\n[3/6] Membangun Pipeline Transformasi Fitur (VectorAssembler & StandardScaler)...")
    feature_cols = ["Recency", "Frequency", "Monetary"]
    
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="rawFeatures")
    assembled_df = assembler.transform(rfm_df)
    
    # Standardisasi fitur (z-score scaling: mean=0, std=1)
    # Monetary bernilai hingga puluhan ribu sementara Recency ratusan dan Frequency satuan
    scaler = StandardScaler(
        inputCol="rawFeatures", 
        outputCol="features", 
        withStd=True, 
        withMean=True
    )
    scaler_model = scaler.fit(assembled_df)
    scaled_df = scaler_model.transform(assembled_df).cache()
    print("Fitur berhasil dirakit dan distandarisasi (mean=0, std=1).")
    
    # --------------------------------------------------------------------------
    # 3. Evaluasi Nilai k (k = 2 s/d 8) - Elbow Method & Silhouette Score
    # --------------------------------------------------------------------------
    print("\n[4/6] Menjalankan Evaluasi Klaster K-Means untuk k = 2 s/d 8...")
    k_range = list(range(2, 9))
    eval_metrics = []
    
    evaluator = ClusteringEvaluator(
        predictionCol="prediction", 
        featuresCol="features", 
        metricName="silhouette", 
        distanceMeasure="squaredEuclidean"
    )
    
    for k in k_range:
        t0 = time.time()
        kmeans = KMeans(
            featuresCol="features", 
            predictionCol="prediction", 
            k=k, 
            seed=42, 
            maxIter=20
        )
        model = kmeans.fit(scaled_df)
        predictions = model.transform(scaled_df)
        
        # WSSSE (Training Cost)
        wssse = model.summary.trainingCost
        # Silhouette Score
        silhouette = evaluator.evaluate(predictions)
        elapsed = time.time() - t0
        
        eval_metrics.append({
            "k": k,
            "WSSSE": round(wssse, 2),
            "SilhouetteScore": round(silhouette, 4),
            "ExecutionTimeSec": round(elapsed, 2)
        })
        print(f" -> k={k} | WSSSE={wssse:,.2f} | Silhouette={silhouette:.4f} | Waktu={elapsed:.2f}s")
    
    eval_metrics_df = pd.DataFrame(eval_metrics)
    eval_metrics_df.to_csv(f"{output_dir}/tables/kmeans_evaluation_metrics.csv", index=False)
    print("\nTabel Evaluasi Metrik Disimpan ke outputs/tables/kmeans_evaluation_metrics.csv:")
    print(eval_metrics_df.to_string(index=False))
    
    # --------------------------------------------------------------------------
    # 4. Pelatihan Model Final (k Optimal)
    # --------------------------------------------------------------------------
    # Berdasarkan evaluasi bisnis RFM dan kurva silhouette/elbow, k=4 adalah segmen standar
    optimal_k = 4
    print(f"\n[5/6] Melatih Model Final K-Means dengan k optimal = {optimal_k}...")
    final_kmeans = KMeans(
        featuresCol="features", 
        predictionCol="prediction", 
        k=optimal_k, 
        seed=42, 
        maxIter=25
    )
    final_model = final_kmeans.fit(scaled_df)
    final_predictions = final_model.transform(scaled_df).cache()
    
    final_silhouette = evaluator.evaluate(final_predictions)
    print(f"Model Final K-Means (k={optimal_k}) Selesai. Silhouette Score: {final_silhouette:.4f}")
    
    # Simpan hasil klaster pelanggan
    pred_export = final_predictions.select("CustomerID", "Recency", "Frequency", "Monetary", "prediction")
    pred_pd = pred_export.toPandas()
    
    # Analisis Profil Klaster
    cluster_stats = pred_pd.groupby("prediction").agg(
        Count=("CustomerID", "count"),
        Mean_Recency=("Recency", "mean"),
        Mean_Frequency=("Frequency", "mean"),
        Mean_Monetary=("Monetary", "mean"),
        Min_Recency=("Recency", "min"),
        Max_Recency=("Recency", "max"),
        Min_Frequency=("Frequency", "min"),
        Max_Frequency=("Frequency", "max"),
        Min_Monetary=("Monetary", "min"),
        Max_Monetary=("Monetary", "max")
    ).reset_index()
    
    cluster_stats["Percentage"] = (cluster_stats["Count"] / total_customers) * 100
    
    # Berikan nama segmen bisnis berdasarkan karakteristik nilai rata-rata R, F, M
    # Aturan penetapan segmen:
    # 1. R rendah, F tinggi, M tinggi -> Champions / Loyal High-Value
    # 2. R rendah-sedang, F sedang, M sedang -> Potential Loyalists
    # 3. R tinggi, F sedang, M sedang -> At Risk / Churn Risk
    # 4. R tinggi, F rendah, M rendah -> Hibernating / Lost Low-Value
    def assign_segment(row):
        r, f, m = row["Mean_Recency"], row["Mean_Frequency"], row["Mean_Monetary"]
        if m > cluster_stats["Mean_Monetary"].mean() and f > cluster_stats["Mean_Frequency"].mean():
            return "Champions / High-Value Loyalists"
        elif r < cluster_stats["Mean_Recency"].mean() and m >= cluster_stats["Mean_Monetary"].median():
            return "Potential Loyalists"
        elif r > cluster_stats["Mean_Recency"].mean() and m > cluster_stats["Mean_Monetary"].median():
            return "At-Risk Customers"
        else:
            return "Hibernating / Low-Value Customers"
            
    cluster_stats["SegmentName"] = cluster_stats.apply(assign_segment, axis=1)
    
    # Map nama segmen ke dataframe pelanggan
    segment_mapping = dict(zip(cluster_stats["prediction"], cluster_stats["SegmentName"]))
    pred_pd["SegmentName"] = pred_pd["prediction"].map(segment_mapping)
    
    # Simpan hasil prediksi berlabel
    pred_pd.to_csv(f"{output_dir}/tables/customer_segmented_rfm.csv", index=False)
    local_data_path = os.path.join(os.path.dirname(os.path.abspath(output_dir)), "data", "customer_segmented_rfm.csv")
    os.makedirs(os.path.dirname(local_data_path), exist_ok=True)
    pred_pd.to_csv(local_data_path, index=False)
    
    # Format cluster profile untuk publikasi
    profile_pub = cluster_stats[[
        "prediction", "SegmentName", "Count", "Percentage", 
        "Mean_Recency", "Mean_Frequency", "Mean_Monetary"
    ]].round(2)
    profile_pub.to_csv(f"{output_dir}/tables/cluster_profiles.csv", index=False)
    
    print("\n--- RINGKASAN PROFIL KLASTER & SEGMEN BISNIS ---")
    print(profile_pub.to_string(index=False))
    
    # --------------------------------------------------------------------------
    # 5. Eksperimen Skala Data & Performa (25%, 50%, 100%)
    # --------------------------------------------------------------------------
    print("\n[6/6] Menjalankan Eksperimen Skala Data & Performa (25%, 50%, 100%)...")
    fractions = [0.25, 0.50, 1.0]
    scale_results = []
    
    for frac in fractions:
        t_start = time.time()
        sub_df = scaled_df.sample(withReplacement=False, fraction=frac, seed=42).cache()
        sub_count = sub_df.count()
        
        km_scale = KMeans(
            featuresCol="features", 
            predictionCol="prediction", 
            k=optimal_k, 
            seed=42, 
            maxIter=20
        )
        model_scale = km_scale.fit(sub_df)
        pred_sub = model_scale.transform(sub_df)
        sub_silhouette = evaluator.evaluate(pred_sub)
        t_elapsed = time.time() - t_start
        
        scale_results.append({
            "DataFraction": f"{int(frac*100)}%",
            "CustomerCount": sub_count,
            "ExecutionTimeSec": round(t_elapsed, 2),
            "SilhouetteScore": round(sub_silhouette, 4)
        })
        print(f" -> Skala {int(frac*100)}% ({sub_count:,} data): Waktu = {t_elapsed:.2f}s | Silhouette = {sub_silhouette:.4f}")
    
    scale_df = pd.DataFrame(scale_results)
    scale_df.to_csv(f"{output_dir}/tables/data_scale_experiment.csv", index=False)
    print("\nTabel Eksperimen Skala Data Disimpan ke outputs/tables/data_scale_experiment.csv:")
    print(scale_df.to_string(index=False))
    
    total_time = time.time() - total_start
    print(f"\nSeluruh Pipeline MLlib K-Means selesai dalam {total_time:.2f} detik!")

if __name__ == "__main__":
    rfm_path = sys.argv[1] if len(sys.argv) > 1 else "hdfs://namenode:8020/bigdata/online_retail/processed/rfm_data.csv"
    out_dir = sys.argv[2] if len(sys.argv) > 2 else "/opt/project/outputs"
    
    spark = init_spark()
    run_kmeans_pipeline(spark, rfm_path, out_dir)
    spark.stop()
