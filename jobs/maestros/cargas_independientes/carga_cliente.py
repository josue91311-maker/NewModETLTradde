import pyodbc
import pandas as pd
from tqdm import tqdm
import concurrent.futures
from pymongo import MongoClient, InsertOne
from pymongo.errors import OperationFailure

# Tamaño del chunk para reducir el número de operaciones de E/S
CHUNK_SIZE = 10000

def fetch_data_from_sql_server(offset, chunk_size):
    conn_string = 'DRIVER={SQL Server};SERVER=192.168.2.16;DATABASE=digalimenta41;UID=Test10;PWD=Peru2023'
    query = f"""
    SELECT 
        c.PKID AS PKID, c.IDCategoriaCliente AS IDCategoriaCliente, 1 AS IDCategoriaCliente2, c.DiasCredito, 
        c.CreditoContado, c.InhabilitadoBonificacion, c.InhabilitadoDescuento, C.IDTipoCliente AS IDTipoCliente, 
        c.Campo1, c.Campo2, c.Campo3, c.Campo4, 0 AS IDMigrado, 0 AS IDPanalero, 0 AS IDVerificacion, 
        0 AS IDPlanamiento, c.Corporativo, c.IDClienteCorporativo, cc.PKID AS 'ClienteCaracteristica4', 
        cc2.PKID AS 'ClienteCaracteristica27', c20.PKID AS 'ClienteCaracteristica20', 
        c21.PKID AS 'ClienteCaracteristica21', c22.PKID AS 'ClienteCaracteristica22', 
        c23.PKID AS 'ClienteCaracteristica23', c24.PKID AS 'ClienteCaracteristica24', 
        c25.PKID AS 'ClienteCaracteristica25', c26.PKID AS 'ClienteCaracteristica26', 
        c28.PKID AS 'ClienteCaracteristica28', c29.PKID AS 'ClienteCaracteristica29', 
        c30.PKID AS 'ClienteCaracteristica30' , cc.Descripcion AS 'Caracteristica4', 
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
        'ClienteCaracteristica4': str(row['ClienteCaracteristica4'])[:255] if pd.notna(row['ClienteCaracteristica4']) else None,
        'ClienteCaracteristica27': str(row['ClienteCaracteristica27'])[:255] if pd.notna(row['ClienteCaracteristica27']) else None,
        'ClienteCaracteristica20': str(row['ClienteCaracteristica20'])[:255] if pd.notna(row['ClienteCaracteristica20']) else None,
        'ClienteCaracteristica21': str(row['ClienteCaracteristica21'])[:255] if pd.notna(row['ClienteCaracteristica21']) else None,
        'ClienteCaracteristica22': str(row['ClienteCaracteristica22'])[:255] if pd.notna(row['ClienteCaracteristica22']) else None,
        'ClienteCaracteristica23': str(row['ClienteCaracteristica23'])[:255] if pd.notna(row['ClienteCaracteristica23']) else None,
        'ClienteCaracteristica24': str(row['ClienteCaracteristica24'])[:255] if pd.notna(row['ClienteCaracteristica24']) else None,
        'ClienteCaracteristica25': str(row['ClienteCaracteristica25'])[:255] if pd.notna(row['ClienteCaracteristica25']) else None,
        'ClienteCaracteristica26': str(row['ClienteCaracteristica26'])[:255] if pd.notna(row['ClienteCaracteristica26']) else None,
        'ClienteCaracteristica28': str(row['ClienteCaracteristica28'])[:255] if pd.notna(row['ClienteCaracteristica28']) else None,
        'ClienteCaracteristica29': str(row['ClienteCaracteristica29'])[:255] if pd.notna(row['ClienteCaracteristica29']) else None,
        'ClienteCaracteristica30': str(row['ClienteCaracteristica30'])[:255] if pd.notna(row['ClienteCaracteristica30']) else None,
        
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
    temp_collection_name = 'cliente_temp'
    final_collection_name = 'cliente'
    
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