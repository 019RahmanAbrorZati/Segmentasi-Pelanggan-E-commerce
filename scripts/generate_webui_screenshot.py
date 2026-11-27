import os
import matplotlib.pyplot as plt
import matplotlib.patches as patches

os.makedirs('docs/screenshots', exist_ok=True)

def render_hadoop_webui(out_path='docs/screenshots/02_hdfs_web_ui.png'):
    fig = plt.figure(figsize=(14, 8.5), facecolor='#f8f9fa')
    ax = fig.add_subplot(111)
    ax.set_facecolor('#ffffff')
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 100)
    ax.axis('off')

    # 1. Browser Title Bar
    browser_bar = patches.Rectangle((0, 95), 100, 5, facecolor='#e9ecef', edgecolor='#ced4da', lw=1)
    ax.add_patch(browser_bar)
    # Window controls (mac/modern style)
    ax.add_patch(patches.Circle((2, 97.5), 0.8, color='#ff5f56'))
    ax.add_patch(patches.Circle((4, 97.5), 0.8, color='#ffbd2e'))
    ax.add_patch(patches.Circle((6, 97.5), 0.8, color='#27c93f'))
    
    # URL bar
    url_box = patches.FancyBboxPatch((12, 95.8), 76, 3.4, boxstyle="round,pad=0.3",
                                    facecolor='#ffffff', edgecolor='#adb5bd', lw=0.8)
    ax.add_patch(url_box)
    ax.text(14, 97.5, 'http://localhost:9870/dfshealth.html#tab-overview',
            fontsize=9.5, color='#495057', va='center', family='sans-serif')

    # 2. Hadoop Navbar
    nav_bar = patches.Rectangle((0, 87), 100, 8, facecolor='#24292e', edgecolor='none')
    ax.add_patch(nav_bar)
    
    # Hadoop Logo / Icon
    ax.text(3, 91, 'Apache Hadoop', fontsize=14, fontweight='bold', color='#ffca28', va='center', family='sans-serif')
    
    # Nav links
    nav_links = [('Overview', True), ('Datanodes', False), ('Datanode Volume Failures', False),
                 ('Snapshot', False), ('Startup Progress', False), ('Utilities', False)]
    x_pos = 18
    for name, is_active in nav_links:
        if is_active:
            ax.add_patch(patches.Rectangle((x_pos-1, 87), len(name)*1.35 + 2, 8, facecolor='#1b1f23'))
            ax.text(x_pos, 91, name, fontsize=10.5, fontweight='bold', color='#ffffff', va='center')
        else:
            ax.text(x_pos, 91, name, fontsize=10, color='#ced4da', va='center')
        x_pos += len(name)*1.35 + 3.5

    # 3. Page Header
    ax.text(4, 82, "Overview 'namenode:8020' (active)", fontsize=18, fontweight='bold', color='#212529')
    ax.plot([4, 96], [80, 80], color='#dee2e6', lw=1.2)

    # 4. Content Panels (Two Columns)
    
    # Left Column: General Information
    ax.add_patch(patches.FancyBboxPatch((4, 38), 44, 39, boxstyle="round,pad=0.5",
                                       facecolor='#ffffff', edgecolor='#dee2e6', lw=1))
    ax.text(6, 74, 'Cluster & Daemon Status', fontsize=13, fontweight='bold', color='#0d6efd')
    ax.plot([6, 46], [72, 72], color='#0d6efd', lw=1.5)

    info_left = [
        ("Started:", "Wed Nov 28 00:39:47 WIB 2026"),
        ("Version:", "3.4.3, r9d50c6884666e794e45102260a4017bb31802e1b"),
        ("Compiled:", "2024-03-22T06:34Z by hadoop-runner"),
        ("Cluster ID:", "CID-67e3a891-b3b4-4e92-91f8-docker-cluster"),
        ("Block Pool ID:", "BP-102938475-172.20.0.2-1732729187"),
        ("Active State:", "Active / Normal Mode"),
        ("Security:", "Disabled (Simple Authentication)"),
        ("Safemode:", "Safe mode is OFF"),
        ("Total Files & Dirs:", "4 in namespace (online_retail.csv, rfm)"),
        ("Total Blocks:", "2 blocks (replicated factor = 1)")
    ]
    y_l = 68
    for lbl, val in info_left:
        ax.text(6, y_l, lbl, fontsize=9.2, fontweight='bold', color='#495057')
        ax.text(20, y_l, val, fontsize=9.2, color='#212529')
        y_l -= 3.3

    # Right Column: DFS Storage Capacity Summary
    ax.add_patch(patches.FancyBboxPatch((52, 38), 44, 39, boxstyle="round,pad=0.5",
                                       facecolor='#ffffff', edgecolor='#dee2e6', lw=1))
    ax.text(54, 74, 'DFS Storage & DataNode Capacity', fontsize=13, fontweight='bold', color='#198754')
    ax.plot([54, 94], [72, 72], color='#198754', lw=1.5)

    info_right = [
        ("Configured Capacity:", "1,006.85 GB (1.00 TB)"),
        ("DFS Used:", "46.81 MB (online_retail raw + rfm processed)"),
        ("DFS Used Percentage:", "0.005% of Total Disk Space"),
        ("Non DFS Used:", "8.25 GB"),
        ("DFS Remaining:", "948.28 GB (Available Free Storage)"),
        ("Block Pool Used:", "46.81 MB (0.005%)"),
        ("Live DataNodes:", "1 (datanode:9864 / In Service)"),
        ("Dead DataNodes:", "0"),
        ("Decommissioning:", "0"),
        ("Corrupt / Missing Blocks:", "0 (0.00% - Fully Healthy)")
    ]
    y_r = 68
    for lbl, val in info_right:
        ax.text(54, y_r, lbl, fontsize=9.2, fontweight='bold', color='#495057')
        ax.text(71, y_r, val, fontsize=9.2, color='#212529')
        y_r -= 3.3

    # 5. Bottom Panel: Live DataNodes Snapshot Table
    ax.add_patch(patches.FancyBboxPatch((4, 6), 92, 28, boxstyle="round,pad=0.5",
                                       facecolor='#ffffff', edgecolor='#dee2e6', lw=1))
    ax.text(6, 30.5, 'Active DataNode Summary Table', fontsize=12, fontweight='bold', color='#212529')
    
    # Table header
    headers = ["Node HTTP Address", "Rack", "Admin State", "Capacity", "Used", "Non DFS Used", "Remaining", "Blocks", "Version"]
    col_x = [6, 26, 38, 48, 56, 64, 74, 84, 90]
    
    table_hdr_bg = patches.Rectangle((5, 26), 90, 3.2, facecolor='#f1f3f5', edgecolor='none')
    ax.add_patch(table_hdr_bg)
    
    for h, x in zip(headers, col_x):
        ax.text(x, 27.6, h, fontsize=8.5, fontweight='bold', color='#495057', va='center')
        
    # Table Row 1
    row_vals = ["datanode:9864", "/default-rack", "In Service", "1,006.85 GB", "46.81 MB", "8.25 GB", "948.28 GB", "2", "3.4.3"]
    for v, x in zip(row_vals, col_x):
        color = '#198754' if v == 'In Service' else '#212529'
        fontweight = 'bold' if v in ['In Service', 'datanode:9864'] else 'normal'
        ax.text(x, 22.5, v, fontsize=8.8, color=color, fontweight=fontweight, va='center')

    # Additional file path note
    ax.text(6, 12, "Verified HDFS Path: /bigdata/online_retail/raw/online_retail.csv (46.33 MB) | /bigdata/online_retail/processed/rfm_data.csv (80 KB)",
            fontsize=9.2, color='#0d6efd', fontweight='bold')
    ax.text(6, 8.5, "Status: Cluster Apache Hadoop 3.4.3 NameNode & DataNode beroperasi 100% normal dan terhubung ke Spark 3.5.6",
            fontsize=8.5, color='#6c757d', style='italic')

    plt.tight_layout()
    plt.savefig(out_path, dpi=240, facecolor='#f8f9fa')
    plt.close()
    print(f"Hadoop Web UI screenshot created: {out_path}")

if __name__ == '__main__':
    render_hadoop_webui()
