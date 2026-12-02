import pyodbc
import pandas as pd
from pymongo import MongoClient, UpdateOne
from bson import ObjectId
import pyarrow.parquet as pq
import pyarrow as pa
from tqdm import tqdm
import concurrent.futures
import math

# Tamaño del chunk para reducir el número de operaciones de E/S
CHUNK_SIZE = 10000

def fetch_data_from_sql_server(offset, chunk_size):
    conn_string = 'DRIVER={SQL Server};SERVER=192.168.2.72;DATABASE=vegaallnesrep;UID=Test10;PWD=Peru2023'
    query = f"""
        SELECT 
        d.PKID AS ID_Vega, d.IDDistrito AS IDDistrito, d.IDProvincia AS IDProvincia, 
        d.IDDepartamento AS IDDepartamento, d.IDPersona AS IDPersona, RTRIM(d.Descripcion) AS Descripcion, 
        d.DireccionPrincipal, RTRIM(d.Sucursal) AS Sucursal, d.ID2, d.Activo 
    FROM 
        Direccion d 
    ORDER BY d.PKID ASC
    OFFSET {offset} ROWS FETCH NEXT {chunk_size} ROWS ONLY
    """
    
    with pyodbc.connect(conn_string) as conn:
        df = pd.read_sql(query, conn)
    return df

def format_row(row):
    return {
        'ID_Vega': int(row['ID_Vega']) if pd.notna(row['ID_Vega']) else None,
        'IDDistrito': int(row['IDDistrito']) if pd.notna(row['IDDistrito']) else None,
        'IDProvincia': int(row['IDProvincia']) if pd.notna(row['IDProvincia']) else None,
        'IDDepartamento': int(row['IDDepartamento']) if pd.notna(row['IDDepartamento']) else None,
        'IDPersona': int(row['IDPersona']) if pd.notna(row['IDPersona']) else None,
        'Descripcion': str(row['Descripcion']) if pd.notna(row['Descripcion']) else None,
        'DireccionPrincipal': str(row['DireccionPrincipal']) if pd.notna(row['DireccionPrincipal']) else None,
        'Sucursal': str(row['Sucursal']) if pd.notna(row['Sucursal']) else None,
        'ID2': int(row['ID2']) if pd.notna(row['ID2']) else None,
        'Activo': bool(row['Activo']) if pd.notna(row['Activo']) else None
     
    }

def process_chunk(chunk):
    client = MongoClient('mongodb://192.168.2.49:27018/')
    db = client['tradde-nestle']
    collection = db['direccion']
    
    bulk_operations = []
    for _, row in chunk.iterrows():
        formatted_doc = format_row(row)
        bulk_operations.append(
            UpdateOne(
                {'ID_Vega': formatted_doc['ID_Vega']},
                {'$set': formatted_doc},
                upsert=True
            )
        )
    
    result = collection.bulk_write(bulk_operations, ordered=False)
    
    return result.upserted_count, result.modified_count

def run_etl():
    offset = 0
    total_rows = 350000  # Ajusta el total según la estimación
    
    inserted_count = 0
    modified_count = 0
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
        futures = []
        
        while offset < total_rows:
            df_chunk = fetch_data_from_sql_server(offset, CHUNK_SIZE)
            if not df_chunk.empty:
                futures.append(executor.submit(process_chunk, df_chunk))
                offset += CHUNK_SIZE
            else:
                break
        
        for future in tqdm(concurrent.futures.as_completed(futures), total=len(futures), desc="Processing chunks"):
            ins, mod = future.result()
            inserted_count += ins
            modified_count += mod

    print(f"ETL process completed. Inserted: {inserted_count}, Modified: {modified_count}")

if __name__ == '__main__':
    print("Starting ETL process...")
    run_etl()
    print("ETL process completed.")