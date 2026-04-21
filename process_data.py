import os
import re
import polars as pl
from concurrent.futures import ProcessPoolExecutor
from sqlalchemy import create_engine
from dotenv import load_dotenv
import shutil

# Load environment variables
load_dotenv()

TEMP_DIR = "temp_data"

def get_sorted_files(directory):
    files = []
    for root, _, filenames in os.walk(directory):
        for f in filenames:
            if f.endswith(('.xlsx', '.xlsb')):
                files.append(os.path.join(root, f))
    
    def extract_date_info(filepath):
        filename = os.path.basename(filepath).lower()
        months = ['jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec']
        month_idx = 99
        day_num = 99
        
        for i, m in enumerate(months):
            if m in filename:
                month_idx = i + 1
                break
        
        day_match = re.search(r'(\d+)', filename)
        if day_match:
            day_num = int(day_match.group(1))
        
        # Handle range cases
        date_ranges = {
            '1-2': 1, '3-4': 3, '5-6': 5, '7-8': 7, '9-10': 9,
            '11-12': 11, '13-14': 13, '15-16': 15, '17-18': 17, '19-20': 19,
            '21-22': 21, '23-24': 23, '25-26': 25, '27-28': 27
        }
        for r, d in date_ranges.items():
            if r in filename:
                day_num = d
                break

        return (month_idx, day_num, filepath)

    return sorted(files, key=extract_date_info)

def process_single_file(args):
    filepath, required_cols, temp_output = args
    try:
        # Calamine is extremely fast for Excel
        df = pl.read_excel(filepath, engine="calamine")
        
        # Select required columns, handling missing ones with nulls
        cols_in_df = [c for c in required_cols if c in df.columns]
        df_selected = df.select(cols_in_df)
        
        # Add missing columns
        for c in required_cols:
            if c not in df_selected.columns:
                df_selected = df_selected.with_columns(pl.lit(None).alias(c))
        
        # Ensure correct order and types
        df_selected = df_selected.select(required_cols)
        
        # Save to temp parquet
        df_selected.write_parquet(temp_output)
        return True
    except Exception as e:
        print(f"Error processing {filepath}: {e}")
        return False

def run_pipeline():
    crm_cols = ['3rd Party Trxn. ID', '3rd party Trxn. Amount', 'Actual Sales Price', 'COD Service Fee', 'Declared Price', 'Declared Value', 'Exception Reason', 'Final Sales Price', 'Forward Delivery Status', 'MRP', 'Manifestation Time', 'Order Amount', 'Order Number', 'Ordered Qty', 'Payment Method', 'QC Exception Qty', 'RTO Qty', 'Refund Amount Item Level', 'Refund Status', 'Reverse AWB Item Level', 'Reverse Pickup Status', 'SKU ID', 'SKU IDs', 'Shipment Weight', 'Shipping Time', 'Unit Price', 'Warehouse Received Qty', 'Warehouse Received Qty Item Level', 'loyalty Points Credited In INR']
    wms_cols = ['Declared Price', 'Declared Value', 'MRP', 'Manifestation Time', 'Order Amount', 'Order Number', 'Ordered Qty', 'SKU ID', 'Shipment Weight', 'Shipping Time']
    hsn_cols = ['order_sn', 'sale_sku_id']

    systems = {
        'crm': {
            'dir': os.path.join('data', 'CRM, WH & HSN', 'Updated CRM Data'),
            'cols': crm_cols,
            'output': 'crm_data.parquet'
        },
        'wms': {
            'dir': os.path.join('data', 'CRM, WH & HSN', 'WMS Data'),
            'cols': wms_cols,
            'output': 'wms_data.parquet'
        },
        'hsn': {
            'dir': os.path.join('data', 'CRM, WH & HSN', 'HSN dashboard data'),
            'cols': hsn_cols,
            'output': 'hsn_data.parquet'
        }
    }

    if os.path.exists(TEMP_DIR):
        shutil.rmtree(TEMP_DIR)
    os.makedirs(TEMP_DIR)

    for name, config in systems.items():
        print(f"--- Processing {name.upper()} ---")
        files = get_sorted_files(config['dir'])
        tasks = []
        temp_files = []

        for i, f in enumerate(files):
            temp_output = os.path.join(TEMP_DIR, f"{name}_temp_{i}.parquet")
            tasks.append((f, config['cols'], temp_output))
            temp_files.append(temp_output)

        # Parallel Execution with worker limit (Memory safe)
        print(f"Starting parallel extraction for {len(tasks)} files...")
        with ProcessPoolExecutor(max_workers=4) as executor:
            results = list(executor.map(process_single_file, tasks))
        
        # Check if we have temp files to merge
        valid_temp_files = [tf for tf, success in zip(temp_files, results) if success]
        
        if valid_temp_files:
            print(f"Merging {len(valid_temp_files)} files into {config['output']}...")
            # Use Lazy API to concatenate without loading everything at once
            # Note: pl.collect_all might still hit RAM, but for 32GB it should be fine.
            # Even better: iterate and append if needed, but pl.concat on lazy frames is efficient.
            lazy_frames = [pl.scan_parquet(tf) for tf in valid_temp_files]
            final_df = pl.concat(lazy_frames).collect()
            final_df.write_parquet(config['output'])
            print(f"Saved {config['output']}")
        else:
            print(f"No valid files processed for {name}")

def upload_to_postgres():
    db_uri = os.getenv('DB_URI') or os.getenv('DB_URL')
    if not db_uri:
        print("DB_URI or DB_URL environment variable not found.")
        return
    
    engine = create_engine(db_uri)
    
    for parquet_file in ['crm_data.parquet', 'wms_data.parquet', 'hsn_data.parquet']:
        if os.path.exists(parquet_file):
            table_name = os.path.splitext(parquet_file)[0]
            print(f"Uploading {parquet_file} to Postgres table '{table_name}'...")
            
            # Read in chunks and upload to be memory safe
            # Polars doesn't have a direct to_sql, so we convert to pandas in chunks or just use pandas reader
            import pandas as pd
            
            # Using pandas to read the parquet in chunks for DB upload
            # Actually, with 16GB free, we can likely load the whole merged dataframe if it's not billions of rows.
            # But let's be safe and use a chunked approach.
            df = pl.read_parquet(parquet_file)
            # Rename columns for Postgres compatibility
            new_cols = {c: c.replace(' ', '_').replace('.', '').lower() for c in df.columns}
            df = df.rename(new_cols)
            
            # Convert to pandas and upload
            # We'll use a chunksize in to_sql
            pandas_df = df.to_pandas()
            pandas_df.to_sql(table_name, engine, if_exists='replace', index=False, chunksize=10000)
            print(f"  Successfully uploaded to {table_name}")

if __name__ == "__main__":
    run_pipeline()
    upload_to_postgres()
    # Clean up
    if os.path.exists(TEMP_DIR):
        shutil.rmtree(TEMP_DIR)
