import pyodbc
import pandas as pd
from pymongo import MongoClient, InsertOne
from bson import ObjectId
import pyarrow.parquet as pq
import pyarrow as pa
from tqdm import tqdm
import concurrent.futures
import math
from pymongo.errors import OperationFailure

# Tamaño del chunk para reducir el número de operaciones de E/S
CHUNK_SIZE = 10000

def fetch_data_from_sql_server(offset, chunk_size):
    conn_string = 'DRIVER={SQL Server};SERVER=192.168.2.16;DATABASE=VegaTiendas;UID=Test10;PWD=Peru2023'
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

def process_chunk(chunk, temp_collection):
    bulk_operations = [
        InsertOne(format_row(row)) for _, row in chunk.iterrows()
    ]
    
    result = temp_collection.bulk_write(bulk_operations, ordered=False)
    
    return result.inserted_count

def create_indexes(collection):
    for column in collection.find_one().keys():
        if column != '_id':
            collection.create_index(column)
    print("Indexes created for all columns.")

def safe_rename_collection(db, old_name, new_name):
    try:
        # Intentar eliminar la colección existente
        db[new_name].drop()
        print(f"Existing collection '{new_name}' dropped successfully.")
    except OperationFailure:
        print(f"No existing collection '{new_name}' found to drop.")
    
    try:
        # Ahora intentamos renombrar
        db[old_name].rename(new_name)
        print(f"Collection '{old_name}' renamed to '{new_name}' successfully.")
    except OperationFailure as e:
        print(f"Error renaming collection: {e}")
        raise

def run_etl():
    client = MongoClient('mongodb://192.168.2.49:27021/')
    db = client['tradde-vega-tiendas']
    temp_collection_name = 'direccion_temp'
    final_collection_name = 'direccion'
    
    # Eliminar la colección temporal si existe
    db.drop_collection(temp_collection_name)
    print(f"Temporary collection '{temp_collection_name}' dropped (if it existed).")
    
    temp_collection = db[temp_collection_name]
    
    offset = 0
    inserted_count = 0
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
        futures = []
        
        while True:
            df_chunk = fetch_data_from_sql_server(offset, CHUNK_SIZE)
            if df_chunk.empty:
                break
            
            futures.append(executor.submit(process_chunk, df_chunk, temp_collection))
            offset += CHUNK_SIZE
        
        for future in tqdm(concurrent.futures.as_completed(futures), total=len(futures), desc="Processing chunks"):
            inserted_count += future.result()
    
    print(f"ETL process completed. Inserted: {inserted_count}")
    
    # Crear índices en la colección temporal
    create_indexes(temp_collection)
    
    # Renombrar la colección temporal a la original
    safe_rename_collection(db, temp_collection_name, final_collection_name)
    
    print("ETL process fully completed.")

if __name__ == '__main__':
    print("Starting ETL process...")
    run_etl()
    print("ETL process completed.")