import os
import pandas as pd
import time

def convert_excel_to_csv():
    xlsx_path = "Online Retail.xlsx"
    out_dir = "data"
    out_csv = os.path.join(out_dir, "online_retail.csv")
    
    os.makedirs(out_dir, exist_ok=True)
    
    print(f"Reading {xlsx_path}...")
    start_time = time.time()
    
    # Read Excel file
    df = pd.read_excel(xlsx_path, engine="openpyxl")
    print(f"Loaded {len(df):,} rows and {len(df.columns)} columns in {time.time() - start_time:.2f} seconds.")
    print("Columns:", list(df.columns))
    
    # Save to CSV (UTF-8, standard comma separated)
    print(f"Writing to {out_csv}...")
    df.to_csv(out_csv, index=False, encoding="utf-8")
    file_size_mb = os.path.getsize(out_csv) / (1024 * 1024)
    print(f"CSV conversion completed successfully! Size: {file_size_mb:.2f} MB")

if __name__ == "__main__":
    convert_excel_to_csv()
