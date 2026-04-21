# /// script
# dependencies = [
#   "pandas",
#   "sqlalchemy",
#   "psycopg2-binary",
#   "python-dotenv",
#   "openpyxl"
# ]
# ///

import os
import glob
import pandas as pd
from sqlalchemy import create_engine
from dotenv import load_dotenv

def clean_column_names(columns):
    """Clean column names and handle duplicates."""
    cleaned = []
    for col in columns:
        if not isinstance(col, str):
            col = str(col)
        new_col = col.strip().lower().replace(" ", "_").replace("(", "").replace(")", "").replace("-", "_").replace(".", "_")
        cleaned.append(new_col)
    
    # Handle duplicates by appending _1, _2, etc.
    final_cols = []
    counts = {}
    for col in cleaned:
        if col in counts:
            counts[col] += 1
            final_cols.append(f"{col}_{counts[col]}")
        else:
            counts[col] = 0
            final_cols.append(col)
    return final_cols

def ingest_data():
    # Use SQLite for faster local ingestion
    db_uri = "sqlite:///data.db"
    print(f"Using database: {db_uri}")

    # Create SQLAlchemy engine
    engine = create_engine(db_uri)

    # Table mapping: {directory_name: table_name}
    mapping = {
        "HSN dashboard data": "hsn_data",
        "Updated CRM Data": "crm_data",
        "WMS Data": "wh_data"
    }

    base_path = os.path.join("data", "CRM, WH & HSN")

    for dir_name, table_name in mapping.items():
        search_path = os.path.join(base_path, dir_name, "**", "*.xlsx")
        files = glob.glob(search_path, recursive=True)
        
        print(f"Found {len(files)} files for {dir_name}. Ingesting into table: {table_name}")
        
        # Track if it's the first file for this table to handle replacement
        is_first_file = True
        
        for file_path in files:
            print(f"  Processing: {file_path}")
            try:
                # Read Excel file
                # Pandas will infer types correctly based on the data
                df = pd.read_excel(file_path, engine='openpyxl')
                
                if df.empty:
                    print(f"    Skipping empty file: {file_path}")
                    continue
                
                # Clean column names
                df.columns = clean_column_names(df.columns)
                
                # Ingest into PostgreSQL
                # Use 'replace' for the first file to clear existing data, then 'append'
                mode = 'replace' if is_first_file else 'append'
                df.to_sql(table_name, engine, if_exists=mode, index=False, chunksize=10000)
                print(f"    Successfully ingested {len(df)} rows (mode: {mode}).")
                is_first_file = False
            except Exception as e:
                print(f"    Error processing {file_path}: {e}")

    print("Data ingestion complete.")

if __name__ == "__main__":
    ingest_data()
