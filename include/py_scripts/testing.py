import os
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parent.parent  #Project root: E:\depi\Depi_ecommerce
print(PROJECT_ROOT)
DB_PATH = PROJECT_ROOT / "data" / "ecommerce.duckdb"
print(DB_PATH)
print("_"*20)
RAW_PATH = PROJECT_ROOT / "data" / "raw_data"
print(RAW_PATH)
def get_folder_files_dict(folder_path):
    path = Path(folder_path)
    
    # Ensure the path exists and is a directory
    if not path.exists():
        print(f"The path '{folder_path}' does not exist.")
       

    if not path.is_dir():
        print(f"The path '{folder_path}' is not a directory.")
        

    # Create a dictionary mapping the folder name to a list of its files
    files_dict = {
        "raw_" + file.name.removesuffix(".csv"): RAW_PATH / file.name for file in path.iterdir() if file.is_file()
        }
    return files_dict

tables = get_folder_files_dict(RAW_PATH)

print(tables)
