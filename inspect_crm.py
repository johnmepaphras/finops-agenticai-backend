import pandas as pd
file_path = r"data\CRM, WH & HSN\Updated CRM Data\Feb 2026 - updated\320260401125931CG 1-2 Feb.xlsx"
df = pd.read_excel(file_path, engine='openpyxl')
print("Original Columns:")
print(df.columns.tolist())

def clean_column_name(col):
    if not isinstance(col, str):
        col = str(col)
    return col.strip().lower().replace(" ", "_").replace("(", "").replace(")", "").replace("-", "_").replace(".", "_")

cleaned = [clean_column_name(col) for col in df.columns]
print("\nCleaned Columns:")
print(cleaned)

from collections import Counter
counts = Counter(cleaned)
duplicates = [item for item, count in counts.items() if count > 1]
print("\nDuplicates:")
print(duplicates)
