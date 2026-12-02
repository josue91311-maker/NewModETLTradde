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

def process_chunk(chunk):
    client = MongoClient('mongodb://192.168.2.49:27018/')
    db = client['tradde-nestle']
    collection = db['master_persona']
    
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
