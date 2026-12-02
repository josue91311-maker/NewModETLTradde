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
    conn_string = 'DRIVER={SQL Server};SERVER=192.168.2.16;DATABASE=digalimenta41;UID=Test10;PWD=Peru2023'
    query = f"""
    SELECT  
        p.IDTipoTercero as IDTipoTercero, 
        p.IDTipoDocIdentidad AS IDTipoDocIdentidad, 
        RTRIM(P.Email) AS Email, 
        RTRIM(P.Web) AS Web, 
        RTRIM(P.Observacion) AS Observacion,
        RTRIM(P.DocIdentidad) AS DocIdentidad, 
        RTRIM(P.Codigo) AS Codigo, 
        RTRIM(P.Nombre) AS Nombre,
        RTRIM(P.ApellidoPaterno) AS ApellidoPaterno, 
        RTRIM(P.ApellidoMaterno) AS ApellidoMaterno, 
        RTRIM(P.PrimerNombre) AS PrimerNombre,
        RTRIM(P.SegundoNombre) AS SegundoNombre, 
        P.Descriptivo, 
        P.Activo, 
        P.Extranjero, 
        P.CuentaBancaria, 
        P.FechaAniversario,
        P.FechaCumpleaños, 
        p.IDDireccionPrincipal AS IDDireccionPrincipal, 
        P.ExceptuadoDePercepcion,
        P.PKID as ID_Vega
    FROM 
        Persona P 
        INNER JOIN cliente c on p.PKID=c.PKID
    ORDER BY P.PKID
    OFFSET {offset} ROWS FETCH NEXT {chunk_size} ROWS ONLY
    """
    
    with pyodbc.connect(conn_string) as conn:
        df = pd.read_sql(query, conn)
    return df

def format_row(row):
    return {
        'IDTipoTercero': int(row['IDTipoTercero']) if pd.notna(row['IDTipoTercero']) else None,
        'IDTipoDocIdentidad': int(row['IDTipoDocIdentidad']) if pd.notna(row['IDTipoDocIdentidad']) else None,
        'Email': str(row['Email']) if pd.notna(row['Email']) else None,
        'Web': str(row['Web']) if pd.notna(row['Web']) else None,
        'Observacion': str(row['Observacion']) if pd.notna(row['Observacion']) else None,
        'DocIdentidad': str(row['DocIdentidad']) if pd.notna(row['DocIdentidad']) else None,
        'Codigo': str(row['Codigo']) if pd.notna(row['Codigo']) else None,
        'Nombre': str(row['Nombre']) if pd.notna(row['Nombre']) else None,
        'ApellidoPaterno': str(row['ApellidoPaterno']) if pd.notna(row['ApellidoPaterno']) else None,
        'ApellidoMaterno': str(row['ApellidoMaterno']) if pd.notna(row['ApellidoMaterno']) else None,
        'PrimerNombre': str(row['PrimerNombre']) if pd.notna(row['PrimerNombre']) else None,
        'SegundoNombre': str(row['SegundoNombre']) if pd.notna(row['SegundoNombre']) else None,
        'Descriptivo': bool(row['Descriptivo']) if pd.notna(row['Descriptivo']) else None,
        'Activo': bool(row['Activo']) if pd.notna(row['Activo']) else None,
        'Extranjero': bool(row['Extranjero']) if pd.notna(row['Extranjero']) else None,
        'CuentaBancaria': str(row['CuentaBancaria']) if pd.notna(row['CuentaBancaria']) else None,
        'FechaAniversario': str(row['FechaAniversario']) if pd.notna(row['FechaAniversario']) else None,
        'FechaCumpleaños': str(row['FechaCumpleaños']) if pd.notna(row['FechaCumpleaños']) else None,
        'IDDireccionPrincipal': int(row['IDDireccionPrincipal']) if pd.notna(row['IDDireccionPrincipal']) else None,
        'ExceptuadoDePercepcion': bool(row['ExceptuadoDePercepcion']) if pd.notna(row['ExceptuadoDePercepcion']) else None,
        'ID_Vega': int(row['ID_Vega']) if pd.notna(row['ID_Vega']) else None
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
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    temp_collection_name = 'master_persona_temp'
    final_collection_name = 'master_persona'
    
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