import pyodbc
import pandas as pd
from tqdm import tqdm
import concurrent.futures
from pymongo import MongoClient, UpdateOne  # Add this line

# Tamaño del chunk para reducir el número de operaciones de E/S
CHUNK_SIZE = 10000

def fetch_data_from_sql_server(offset, chunk_size):
    conn_string = 'DRIVER={SQL Server};SERVER=192.168.2.72;DATABASE=vegaallnesrep;UID=Test10;PWD=Peru2023'
    query = f"""
    SELECT 
        c.PKID AS PKID, c.IDCategoriaCliente AS IDCategoriaCliente, 1 AS IDCategoriaCliente2, c.DiasCredito, 
        c.CreditoContado, c.InhabilitadoBonificacion, c.InhabilitadoDescuento, C.IDTipoCliente AS IDTipoCliente, 
        c.Campo1, c.Campo2, c.Campo3, c.Campo4, 0 AS IDMigrado, 0 AS IDPanalero, 0 AS IDVerificacion, 
        0 AS IDPlanamiento, c.Corporativo, c.IDClienteCorporativo, cc.Descripcion AS 'Caracteristica4', 
        cc2.Descripcion AS 'Caracteristica27', c20.Descripcion AS 'Caracteristica20', 
        c21.Descripcion AS 'Caracteristica21', c22.Descripcion AS 'Caracteristica22', 
        c23.Descripcion AS 'Caracteristica23', c24.Descripcion AS 'Caracteristica24', 
        c25.Descripcion AS 'Caracteristica25', c26.Descripcion AS 'Caracteristica26', 
        c28.Descripcion AS 'Caracteristica28', c29.Descripcion AS 'Caracteristica29', 
        c30.Descripcion AS 'Caracteristica30' 
    FROM 
        Cliente C 
        INNER JOIN PERSONA P ON C.PKID = P.PKID 
        INNER JOIN Caracteristica cc ON cc.PKID = C.IDCaracteristica4 
        INNER JOIN Caracteristica cc2 ON cc2.PKID = C.IDCaracteristica27 
        INNER JOIN Caracteristica c20 ON c20.PKID = C.IDCaracteristica20 
        INNER JOIN Caracteristica c21 ON c21.PKID = C.IDCaracteristica21 
        INNER JOIN Caracteristica c22 ON c22.PKID = C.IDCaracteristica22 
        INNER JOIN Caracteristica c23 ON c23.PKID = C.IDCaracteristica23 
        INNER JOIN Caracteristica c24 ON c24.PKID = C.IDCaracteristica24 
        INNER JOIN Caracteristica c25 ON c25.PKID = C.IDCaracteristica25 
        INNER JOIN Caracteristica c26 ON c26.PKID = C.IDCaracteristica26 
        INNER JOIN Caracteristica c28 ON c28.PKID = C.IDCaracteristica28 
        INNER JOIN Caracteristica c29 ON c29.PKID = C.IDCaracteristica29 
        INNER JOIN Caracteristica c30 ON c30.PKID = C.IDCaracteristica30
    ORDER BY c.PKID
    OFFSET {offset} ROWS FETCH NEXT {chunk_size} ROWS ONLY
    """
    
    with pyodbc.connect(conn_string) as conn:
        df = pd.read_sql(query, conn)
    return df

def format_row(row):
    return {
        'PKID': int(row['PKID']) if pd.notna(row['PKID']) else None,
        'IDCategoriaCliente': int(row['IDCategoriaCliente']) if pd.notna(row['IDCategoriaCliente']) else None,
        'IDCategoriaCliente2': int(row['IDCategoriaCliente2']) if pd.notna(row['IDCategoriaCliente2']) else None,
        'DiasCredito': int(row['DiasCredito']) if pd.notna(row['DiasCredito']) else None,
        'CreditoContado': bool(row['CreditoContado']) if pd.notna(row['CreditoContado']) else None,
        'InhabilitadoBonificacion': bool(row['InhabilitadoBonificacion']) if pd.notna(row['InhabilitadoBonificacion']) else None,
        'InhabilitadoDescuento': bool(row['InhabilitadoDescuento']) if pd.notna(row['InhabilitadoDescuento']) else None,
        'IDTipoCliente': int(row['IDTipoCliente']) if pd.notna(row['IDTipoCliente']) else None,
        'Campo1': str(row['Campo1'])[:255] if pd.notna(row['Campo1']) else None,
        'Campo2': str(row['Campo2'])[:255] if pd.notna(row['Campo2']) else None,
        'Campo3': str(row['Campo3'])[:255] if pd.notna(row['Campo3']) else None,
        'Campo4': str(row['Campo4'])[:255] if pd.notna(row['Campo4']) else None,
        'IDMigrado': int(row['IDMigrado']) if pd.notna(row['IDMigrado']) else None,
        'IDPanalero': int(row['IDPanalero']) if pd.notna(row['IDPanalero']) else None,
        'IDVerificacion': int(row['IDVerificacion']) if pd.notna(row['IDVerificacion']) else None,
        'IDPlanamiento': int(row['IDPlanamiento']) if pd.notna(row['IDPlanamiento']) else None,
        'Corporativo': bool(row['Corporativo']) if pd.notna(row['Corporativo']) else None,
        'IDClienteCorporativo': int(row['IDClienteCorporativo']) if pd.notna(row['IDClienteCorporativo']) else None,
        'Caracteristica4': str(row['Caracteristica4'])[:255] if pd.notna(row['Caracteristica4']) else None,
        'Caracteristica27': str(row['Caracteristica27'])[:255] if pd.notna(row['Caracteristica27']) else None,
        'Caracteristica20': str(row['Caracteristica20'])[:255] if pd.notna(row['Caracteristica20']) else None,
        'Caracteristica21': str(row['Caracteristica21'])[:255] if pd.notna(row['Caracteristica21']) else None,
        'Caracteristica22': str(row['Caracteristica22'])[:255] if pd.notna(row['Caracteristica22']) else None,
        'Caracteristica23': str(row['Caracteristica23'])[:255] if pd.notna(row['Caracteristica23']) else None,
        'Caracteristica24': str(row['Caracteristica24'])[:255] if pd.notna(row['Caracteristica24']) else None,
        'Caracteristica25': str(row['Caracteristica25'])[:255] if pd.notna(row['Caracteristica25']) else None,
        'Caracteristica26': str(row['Caracteristica26'])[:255] if pd.notna(row['Caracteristica26']) else None,
        'Caracteristica28': str(row['Caracteristica28'])[:255] if pd.notna(row['Caracteristica28']) else None,
        'Caracteristica29': str(row['Caracteristica29'])[:255] if pd.notna(row['Caracteristica29']) else None,
        'Caracteristica30': str(row['Caracteristica30'])[:255] if pd.notna(row['Caracteristica30']) else None
    }

def process_chunk(chunk):
    client = MongoClient('mongodb://192.168.2.49:27018/')
    db = client['tradde-nestle']
    collection = db['cliente']
    
    bulk_operations = []
    for _, row in chunk.iterrows():
        formatted_doc = format_row(row)
        bulk_operations.append(
            UpdateOne(
                {'PKID': formatted_doc['PKID']},
                {'$set': formatted_doc},
                upsert=True
            )
        )
    
    result = collection.bulk_write(bulk_operations, ordered=False)
    
    return result.upserted_count, result.modified_count

def run_etl():
    offset = 0
    total_rows = 250000  # Ajusta el total según la estimación
    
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
