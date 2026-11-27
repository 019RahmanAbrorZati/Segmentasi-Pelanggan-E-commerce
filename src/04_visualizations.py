"""
================================================================================
04_visualizations.py
Visualisasi Grafik Publikasi Ilmiah & Analisis Hasil Proyek Akhir Big Data
================================================================================
Menghasilkan 8 grafik publikasi (300 DPI) di folder outputs/figures/:
1. fig1_top_countries.png          : Top 10 Negara (Total Pendapatan & Jumlah Order)
2. fig2_top_products.png           : Top 10 Produk (Pendapatan & Kuantitas Terjual)
3. fig3_monthly_trend.png          : Tren Penjualan & Pelanggan Aktif Bulanan
4. fig4_elbow_silhouette.png       : Evaluasi Hyperparameter k (Elbow Method & Silhouette)
5. fig5_data_scale_performance.png : Evaluasi Skalabilitas Waktu & Skor pada 25%, 50%, 100%
6. fig6_cluster_rfm_profiles.png   : Profil Perbandingan Nilai R, F, M per Klaster Segmen
7. fig7_rfm_scatter_distribution.png: Scatter Plot Distribusi Klaster (Recency vs Monetary)
8. fig8_cluster_distribution_pie.png: Proporsi Distribusi Jumlah Pelanggan per Segmen
================================================================================
"""

import os
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns

# Atur gaya visualisasi standar ilmiah (IEEE/Elsevier style)
plt.rcParams['font.sans-serif'] = 'DejaVu Sans'
plt.rcParams['axes.edgecolor'] = '#333333'
plt.rcParams['axes.linewidth'] = 0.8
plt.rcParams['grid.color'] = '#E0E0E0'
plt.rcParams['grid.linestyle'] = '--'
plt.rcParams['grid.alpha'] = 0.7

COLORS = ['#1f77b4', '#ff7f0e', '#2ca02c', '#d62728', '#9467bd', '#8c564b', '#e377c2']
CLUSTER_COLORS = {'Champions / High-Value Loyalists': '#2ca02c', 
                  'Potential Loyalists': '#1f77b4', 
                  'At-Risk Customers': '#ff7f0e', 
                  'Hibernating / Low-Value Customers': '#d62728'}

def make_figures(tables_dir="outputs/tables", out_dir="outputs/figures"):
    os.makedirs(out_dir, exist_ok=True)
    print(f"Membaca data tabel dari {tables_dir} dan membuat grafik ke {out_dir}...")
    
    # --------------------------------------------------------------------------
    # 1. Top 10 Negara (fig1_top_countries.png)
    # --------------------------------------------------------------------------
    path_country = os.path.join(tables_dir, "top_10_countries.csv")
    if os.path.exists(path_country):
        df_c = pd.read_csv(path_country)
        fig, ax1 = plt.subplots(figsize=(10, 6))
        
        y_pos = np.arange(len(df_c))
        # Exclude UK or show UK with break / log scale if dominating, or show all
        bars = ax1.barh(y_pos, df_c['TotalRevenue'] / 1e3, color='#1f77b4', alpha=0.85, edgecolor='black', height=0.6)
        ax1.set_yticks(y_pos)
        ax1.set_yticklabels(df_c['Country'], fontsize=11)
        ax1.invert_yaxis()
        ax1.set_xlabel('Total Pendapatan (Ribu GBP / £k)', fontsize=12, fontweight='bold', labelpad=10)
        ax1.set_title('Top 10 Negara Berdasarkan Total Pendapatan E-Commerce', fontsize=14, fontweight='bold', pad=15)
        ax1.grid(axis='x', linestyle='--', alpha=0.6)
        
        # Tambahkan label angka di ujung bar
        for bar in bars:
            width = bar.get_width()
            ax1.text(width + max(df_c['TotalRevenue']/1e3)*0.01, bar.get_y() + bar.get_height()/2,
                     f"£{width:,.1f}k", ha='left', va='center', fontsize=9, fontweight='semibold')
                     
        plt.tight_layout()
        plt.savefig(os.path.join(out_dir, "fig1_top_countries.png"), dpi=300)
        plt.close()
        print(" -> fig1_top_countries.png tersimpan.")

    # --------------------------------------------------------------------------
    # 2. Top 10 Produk (fig2_top_products.png)
    # --------------------------------------------------------------------------
    path_prod = os.path.join(tables_dir, "top_10_products.csv")
    if os.path.exists(path_prod):
        df_p = pd.read_csv(path_prod)
        fig, ax = plt.subplots(figsize=(11, 6))
        
        # Truncate description for readability
        df_p['ShortDesc'] = df_p['Description'].apply(lambda x: str(x)[:28] + '...' if len(str(x)) > 28 else str(x))
        y_pos = np.arange(len(df_p))
        
        bars = ax.barh(y_pos, df_p['TotalRevenue'] / 1e3, color='#2ca02c', alpha=0.85, edgecolor='black', height=0.6)
        ax.set_yticks(y_pos)
        ax.set_yticklabels(df_p['ShortDesc'], fontsize=10)
        ax.invert_yaxis()
        ax.set_xlabel('Total Pendapatan (Ribu GBP / £k)', fontsize=12, fontweight='bold', labelpad=10)
        ax.set_title('Top 10 Produk Terlaris Berdasarkan Total Pendapatan', fontsize=14, fontweight='bold', pad=15)
        ax.grid(axis='x', linestyle='--', alpha=0.6)
        
        for bar, qty in zip(bars, df_p['TotalQuantitySold']):
            width = bar.get_width()
            ax.text(width + max(df_p['TotalRevenue']/1e3)*0.01, bar.get_y() + bar.get_height()/2,
                     f"£{width:,.1f}k ({qty:,} pcs)", ha='left', va='center', fontsize=9)
                     
        plt.tight_layout()
        plt.savefig(os.path.join(out_dir, "fig2_top_products.png"), dpi=300)
        plt.close()
        print(" -> fig2_top_products.png tersimpan.")

    # --------------------------------------------------------------------------
    # 3. Tren Bulanan (fig3_monthly_trend.png)
    # --------------------------------------------------------------------------
    path_trend = os.path.join(tables_dir, "monthly_sales_trend.csv")
    if os.path.exists(path_trend):
        df_t = pd.read_csv(path_trend)
        fig, ax1 = plt.subplots(figsize=(11, 5.5))
        
        x = range(len(df_t))
        color_rev = '#1f77b4'
        color_cust = '#d62728'
        
        # Revenue bar
        bars = ax1.bar(x, df_t['MonthlyRevenue'] / 1e3, color=color_rev, alpha=0.7, width=0.5, label='Pendapatan (£k)')
        ax1.set_ylabel('Total Pendapatan Bulanan (£k)', color=color_rev, fontsize=12, fontweight='bold')
        ax1.tick_params(axis='y', labelcolor=color_rev)
        ax1.set_xticks(x)
        ax1.set_xticklabels(df_t['YearMonth'], rotation=45, ha='right', fontsize=10)
        ax1.grid(axis='y', linestyle='--', alpha=0.5)
        
        # Active customer line
        ax2 = ax1.twinx()
        line = ax2.plot(x, df_t['ActiveCustomers'], color=color_cust, marker='o', linewidth=2.5, markersize=7, label='Pelanggan Aktif')
        ax2.set_ylabel('Jumlah Pelanggan Aktif Unik', color=color_cust, fontsize=12, fontweight='bold')
        ax2.tick_params(axis='y', labelcolor=color_cust)
        ax2.grid(False)
        
        plt.title('Tren Volume Transaksi, Pendapatan, dan Pelanggan Aktif Bulanan (2010-2011)', fontsize=13, fontweight='bold', pad=15)
        fig.tight_layout()
        plt.savefig(os.path.join(out_dir, "fig3_monthly_trend.png"), dpi=300)
        plt.close()
        print(" -> fig3_monthly_trend.png tersimpan.")

    # --------------------------------------------------------------------------
    # 4. Evaluasi Elbow Method & Silhouette Score (fig4_elbow_silhouette.png)
    # --------------------------------------------------------------------------
    path_eval = os.path.join(tables_dir, "kmeans_evaluation_metrics.csv")
    if os.path.exists(path_eval):
        df_e = pd.read_csv(path_eval)
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5))
        
        # Panel kiri: Elbow Curve (WSSSE vs k)
        ax1.plot(df_e['k'], df_e['WSSSE'], marker='o', color='#1f77b4', linewidth=2.2, markersize=8)
        # Highlight k=4
        if 4 in df_e['k'].values:
            wssse_4 = df_e.loc[df_e['k'] == 4, 'WSSSE'].values[0]
            ax1.scatter([4], [wssse_4], color='#d62728', s=150, zorder=5, label='Elbow Optimal (k=4)')
            ax1.annotate('k=4 (Titik Siku)', xy=(4, wssse_4), xytext=(4.3, wssse_4 + 800),
                         arrowprops=dict(facecolor='#d62728', arrowstyle='->', lw=1.5),
                         fontsize=10, fontweight='bold', color='#d62728')
        ax1.set_xlabel('Jumlah Klaster (k)', fontsize=11, fontweight='bold')
        ax1.set_ylabel('WSSSE (Within-Set Sum of Squared Errors)', fontsize=11, fontweight='bold')
        ax1.set_title('(a) Elbow Method: WSSSE vs k', fontsize=12, fontweight='bold')
        ax1.set_xticks(df_e['k'])
        ax1.grid(True, linestyle='--', alpha=0.6)
        ax1.legend(loc='upper right')
        
        # Panel kanan: Silhouette Score vs k
        ax2.plot(df_e['k'], df_e['SilhouetteScore'], marker='s', color='#2ca02c', linewidth=2.2, markersize=8)
        if 4 in df_e['k'].values:
            sil_4 = df_e.loc[df_e['k'] == 4, 'SilhouetteScore'].values[0]
            ax2.scatter([4], [sil_4], color='#d62728', s=150, zorder=5, label=f'k=4 (Skor = {sil_4:.4f})')
        ax2.set_xlabel('Jumlah Klaster (k)', fontsize=11, fontweight='bold')
        ax2.set_ylabel('Silhouette Score', fontsize=11, fontweight='bold')
        ax2.set_title('(b) Evaluasi Kualitas Klaster: Silhouette Score vs k', fontsize=12, fontweight='bold')
        ax2.set_xticks(df_e['k'])
        ax2.grid(True, linestyle='--', alpha=0.6)
        ax2.legend(loc='lower right')
        
        plt.suptitle('Evaluasi Penentuan Hyperparameter Klaster K-Means Optimal pada Spark MLlib', fontsize=14, fontweight='bold', y=1.02)
        plt.tight_layout()
        plt.savefig(os.path.join(out_dir, "fig4_elbow_silhouette.png"), dpi=300)
        plt.close()
        print(" -> fig4_elbow_silhouette.png tersimpan.")

    # --------------------------------------------------------------------------
    # 5. Eksperimen Skala Data & Performa (fig5_data_scale_performance.png)
    # --------------------------------------------------------------------------
    path_scale = os.path.join(tables_dir, "data_scale_experiment.csv")
    if os.path.exists(path_scale):
        df_s = pd.read_csv(path_scale)
        fig, ax1 = plt.subplots(figsize=(8, 5))
        
        x = range(len(df_s))
        color_time = '#ff7f0e'
        color_sil = '#1f77b4'
        
        # Time bar
        bars = ax1.bar(x, df_s['ExecutionTimeSec'], color=color_time, alpha=0.75, width=0.4, label='Waktu Pelatihan (detik)')
        ax1.set_ylabel('Waktu Eksekusi (detik)', color=color_time, fontsize=11, fontweight='bold')
        ax1.tick_params(axis='y', labelcolor=color_time)
        ax1.set_xticks(x)
        ax1.set_xticklabels([f"{r['DataFraction']} ({r['CustomerCount']:,} data)" for _, r in df_s.iterrows()], fontsize=10)
        ax1.set_xlabel('Skala Ukuran Subset Data Pelanggan', fontsize=11, fontweight='bold', labelpad=10)
        ax1.grid(axis='y', linestyle='--', alpha=0.5)
        
        for bar in bars:
            height = bar.get_height()
            ax1.text(bar.get_x() + bar.get_width()/2., height + 0.05,
                     f"{height:.2f}s", ha='center', va='bottom', fontsize=10, fontweight='semibold')
                     
        # Silhouette line
        ax2 = ax1.twinx()
        ax2.plot(x, df_s['SilhouetteScore'], color=color_sil, marker='D', linewidth=2.5, markersize=8, label='Silhouette Score')
        ax2.set_ylabel('Silhouette Score', color=color_sil, fontsize=11, fontweight='bold')
        ax2.tick_params(axis='y', labelcolor=color_sil)
        ax2.set_ylim(0, 1.0)
        ax2.grid(False)
        
        for i, val in enumerate(df_s['SilhouetteScore']):
            ax2.text(i, val + 0.04, f"{val:.4f}", ha='center', va='bottom', fontsize=9, color=color_sil, fontweight='bold')
            
        plt.title('Eksperimen Skalabilitas Performa Spark MLlib (Waktu Eksekusi & Silhouette)', fontsize=12, fontweight='bold', pad=15)
        fig.tight_layout()
        plt.savefig(os.path.join(out_dir, "fig5_data_scale_performance.png"), dpi=300)
        plt.close()
        print(" -> fig5_data_scale_performance.png tersimpan.")

    # --------------------------------------------------------------------------
    # 6. Profil RFM per Klaster (fig6_cluster_rfm_profiles.png)
    # --------------------------------------------------------------------------
    path_prof = os.path.join(tables_dir, "cluster_profiles.csv")
    if os.path.exists(path_prof):
        df_pr = pd.read_csv(path_prof)
        fig, axes = plt.subplots(1, 3, figsize=(15, 5))
        
        metrics = [('Mean_Recency', 'Rata-rata Recency (Hari - Lebih rendah lebih baik)', '#1f77b4'),
                   ('Mean_Frequency', 'Rata-rata Frequency (Jumlah Invoice Unik)', '#2ca02c'),
                   ('Mean_Monetary', 'Rata-rata Monetary (Total Pengeluaran £)', '#d62728')]
                   
        for ax, (col, title, c) in zip(axes, metrics):
            bars = ax.bar(df_pr['prediction'].astype(str), df_pr[col], color=c, alpha=0.8, edgecolor='black', width=0.5)
            ax.set_title(title, fontsize=11, fontweight='bold', pad=10)
            ax.set_xlabel('Klaster ID', fontsize=10, fontweight='bold')
            ax.grid(axis='y', linestyle='--', alpha=0.5)
            
            for bar in bars:
                height = bar.get_height()
                ax.text(bar.get_x() + bar.get_width()/2., height * 1.02,
                        f"{height:,.1f}", ha='center', va='bottom', fontsize=9, fontweight='semibold')
                        
        plt.suptitle('Profil Karakteristik Rata-rata RFM (Recency, Frequency, Monetary) per Klaster', fontsize=13, fontweight='bold', y=1.02)
        plt.tight_layout()
        plt.savefig(os.path.join(out_dir, "fig6_cluster_rfm_profiles.png"), dpi=300)
        plt.close()
        print(" -> fig6_cluster_rfm_profiles.png tersimpan.")

    # --------------------------------------------------------------------------
    # 7. Scatter Plot Distribusi Klaster (fig7_rfm_scatter_distribution.png)
    # --------------------------------------------------------------------------
    path_seg = os.path.join(tables_dir, "customer_segmented_rfm.csv")
    if os.path.exists(path_seg):
        df_seg = pd.read_csv(path_seg)
        fig, ax = plt.subplots(figsize=(10, 6.5))
        
        # Plot dengan log scale pada Monetary agar sebaran pelanggan terlihat jelas
        palette = sns.color_palette("tab10", n_colors=df_seg['prediction'].nunique())
        sns.scatterplot(
            data=df_seg,
            x='Recency',
            y='Monetary',
            hue='SegmentName',
            palette='Set1',
            alpha=0.65,
            s=40,
            ax=ax
        )
        ax.set_yscale('log')
        ax.set_xlabel('Recency (Hari Sejak Transaksi Terakhir)', fontsize=12, fontweight='bold')
        ax.set_ylabel('Monetary (Total Pengeluaran £ - Skala Logaritmik)', fontsize=12, fontweight='bold')
        ax.set_title('Distribusi Segmen Pelanggan Berdasarkan Recency dan Monetary (K-Means, k=4)', fontsize=13, fontweight='bold', pad=15)
        ax.grid(True, which="both", ls="--", alpha=0.5)
        ax.legend(title='Segmen Pelanggan', title_fontsize='11', loc='upper right', frameon=True)
        
        plt.tight_layout()
        plt.savefig(os.path.join(out_dir, "fig7_rfm_scatter_distribution.png"), dpi=300)
        plt.close()
        print(" -> fig7_rfm_scatter_distribution.png tersimpan.")

    # --------------------------------------------------------------------------
    # 8. Donut Chart Distribusi Pelanggan (fig8_cluster_distribution_pie.png)
    # --------------------------------------------------------------------------
    if os.path.exists(path_prof):
        df_pr = pd.read_csv(path_prof)
        fig, ax = plt.subplots(figsize=(8, 6.5))
        
        wedges, texts, autotexts = ax.pie(
            df_pr['Count'],
            labels=df_pr['SegmentName'],
            autopct='%1.1f%%',
            startangle=140,
            colors=sns.color_palette('Set2', len(df_pr)),
            wedgeprops=dict(width=0.45, edgecolor='white', linewidth=2),
            pctdistance=0.75
        )
        for t in texts:
            t.set_fontsize(10)
            t.set_fontweight('semibold')
        for at in autotexts:
            at.set_fontsize(10)
            at.set_color('black')
            at.set_fontweight('bold')
            
        ax.set_title('Proporsi Distribusi Basis Pelanggan Berdasarkan Segmen K-Means (k=4)', fontsize=12, fontweight='bold', pad=15)
        plt.tight_layout()
        plt.savefig(os.path.join(out_dir, "fig8_cluster_distribution_pie.png"), dpi=300)
        plt.close()
        print(" -> fig8_cluster_distribution_pie.png tersimpan.")

if __name__ == "__main__":
    make_figures()
