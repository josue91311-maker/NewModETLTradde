import pyodbc
import pandas as pd
from pymongo import MongoClient, InsertOne
from bson import ObjectId
import pyarrow.parquet as pq
import pyarrow as pa
from tqdm import tqdm
import concurrent.futures
import math
import time
from pymongo.errors import OperationFailure

# Reducimos el tamaño del chunk para disminuir la carga en el servidor
CHUNK_SIZE = 5000

def fetch_data_from_sql_server(offset, chunk_size):
    conn_string = 'DRIVER={SQL Server};SERVER=192.168.2.16;DATABASE=Digalimenta41;UID=Test10;PWD=Peru2023'
    query = f"""
       SELECT 
        d.IDZonaReparto AS IDZonaReparto, D.Longitud, D.Latitud, D.IDFormatoDireccion, D.Nro, D.Manzana, D.Lote, D.Cuadra, 
        D.Km, D.Interior, D.Referencia, D.IDTipoVia, D.IDTipoInterior, D.IDTipoVivienda, D.IDTipoUrbanizacion, D.IDVia, 
        D.IDVivienda, D.IDUrbanizacion, rtrim(D.Codigo) as Codigo, D.PKID as ID_Vega
    FROM 
        DireccionCliente D
    ORDER BY D.PKID

    OFFSET {offset} ROWS FETCH NEXT {chunk_size} ROWS ONLY
    """
    
    with pyodbc.connect(conn_string) as conn:
        df = pd.read_sql(query, conn)
    return df

def format_row(row):
    return {k: v if pd.notna(v) else None for k, v in row.items()}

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
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    temp_collection_name = 'Direccion_cliente_temp'
    final_collection_name = 'Direccion_cliente'
    
    # Eliminar la colección temporal si existe
    db.drop_collection(temp_collection_name)
    print(f"Temporary collection '{temp_collection_name}' dropped (if it existed).")
    
    temp_collection = db[temp_collection_name]
    
    offset = 0
    inserted_count = 0
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as executor:
        futures = []
        
        while True:
            df_chunk = fetch_data_from_sql_server(offset, CHUNK_SIZE)
            if df_chunk.empty:
                break
            
            futures.append(executor.submit(process_chunk, df_chunk, temp_collection))
            offset += CHUNK_SIZE
            
            # Añadimos una pausa para no sobrecargar el servidor
            time.sleep(1)
        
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