import pyodbc
import pandas as pd
from pymongo import MongoClient, InsertOne
from datetime import datetime
from tqdm import tqdm
import concurrent.futures
import time
from pymongo.errors import OperationFailure

# Configuración
CHUNK_SIZE = 5000
MAX_WORKERS = 3
MONGODB_URI = 'mongodb://192.168.2.49:27020/'
DB_NAME = 'tradde-mixtos'
TEMP_COLLECTION_NAME = 'Mercaderia_A_temp'
FINAL_COLLECTION_NAME = 'Mercaderia_A'
SQL_CONNECTION_STRING = 'DRIVER={SQL Server};SERVER=192.168.2.16;DATABASE=digalimenta41;UID=Test10;PWD=Peru2023'
NOMBRE_APP = 'MercaderiaETL'

def obtener_datos_sql(offset, chunk_size):
    query = f"""
    SELECT TOP {chunk_size}
        RTRIM(CodigoFabrica) AS CodigoFabrica, StockMinimo, StockMaximo, NivelReposicion,
        p.IDMarca as IDMarca, p.IDProveedor AS IDProveedor, ISNULL(p.IDCaracteristica4,0) as IDSubProveedor,
        RTRIM(p.OBSERVACION) as Observacion, EsINAFECTO, Agrupacion, GestionaStock, 1 as IDCategoria,
        ps.IDClaseProductoServicio as IDLinea, 1 as IDMundo, ps.IDUnidadBase as IDUnidadBase,
        ps.IDUnidadReferencia as IDUnidadReferencia, RTRIM(ps.Codigo) as Codigo,
        RTRIM(ps.CodigoAfinidad) as CodigoAfinidad, RTRIM(ps.Descripcion) as Descripcion, ps.Activo,
        ps.CodigoAfinidad2, ps.IDTipoProductoServicio as IDTipoMercaderia,
        ps.DescripcionResumida, ps.CodigoProductoSunat, p.PKID as ID_Vega
    FROM dbo.producto p 
    INNER JOIN dbo.productoservicio ps ON p.pkid = ps.pkid 
    WHERE p.PKID > {offset}
    ORDER BY p.PKID
    """
    
    with pyodbc.connect(SQL_CONNECTION_STRING) as conn:
        return pd.read_sql(query, conn)

def formatear_documento(fila):
    return {
        "ID_Vega": fila.ID_Vega,
        "CodigoFabrica": str(fila.CodigoFabrica),
        "StockMinimo": float(fila.StockMinimo),
        "StockMaximo": float(fila.StockMaximo) if fila.StockMaximo is not None else None,
        "NivelReposicion": float(fila.NivelReposicion),
        "IDMarca": int(fila.IDMarca),
        "IDProveedor": int(fila.IDProveedor),
        "IDSubProveedor": int(fila.IDSubProveedor),
        "Observacion": str(fila.Observacion),
        "EsINAFECTO": bool(fila.EsINAFECTO),
        "Agrupacion": bool(fila.Agrupacion),
        "GestionaStock": bool(fila.GestionaStock),
        "IDCategoria": int(fila.IDCategoria),
        "IDLinea": int(fila.IDLinea),
        "IDMundo": int(fila.IDMundo),
        "IDUnidadBase": int(fila.IDUnidadBase),
        "IDUnidadReferencia": int(fila.IDUnidadReferencia),
        "Codigo": str(fila.Codigo),
        "CodigoAfinidad": str(fila.CodigoAfinidad),
        "Descripcion": str(fila.Descripcion),
        "Activo": bool(fila.Activo),
        "CodigoAfinidad2": str(fila.CodigoAfinidad2),
        "IDTipoMercaderia": int(fila.IDTipoMercaderia),
        "DescripcionResumida": str(fila.DescripcionResumida),
        "CodigoProductoSunat": str(fila.CodigoProductoSunat),
    }

def procesar_chunk(chunk, coleccion):
    operaciones_bulk = [
        InsertOne(formatear_documento(fila)) for _, fila in chunk.iterrows()
    ]
    
    resultado = coleccion.bulk_write(operaciones_bulk, ordered=False)
    return resultado.inserted_count

def crear_indices(coleccion):
    coleccion.create_index("ID_Vega", unique=True)
    print("Índice creado para ID_Vega.")

def renombrar_coleccion_seguro(db, nombre_antiguo, nombre_nuevo):
    try:
        db[nombre_nuevo].drop()
        print(f"Colección existente '{nombre_nuevo}' eliminada con éxito.")
    except OperationFailure:
        print(f"No se encontró una colección existente '{nombre_nuevo}' para eliminar.")
    
    try:
        db[nombre_antiguo].rename(nombre_nuevo)
        print(f"Colección '{nombre_antiguo}' renombrada a '{nombre_nuevo}' con éxito.")
    except OperationFailure as e:
        print(f"Error al renombrar la colección: {e}")
        raise

def registrar_auditoria(nombre_app, inicio, fin, duracion, resultado, error=None):
    client = MongoClient(MONGODB_URI)
    db = client['audit']
    collection = db['ejecuciones']
    
    documento = {
        "nombre_app": nombre_app,
        "inicio_ejecucion": inicio,
        "fin_ejecucion": fin,
        "duracion": duracion,
        "resultado": resultado,
        "error": error
    }
    
    collection.update_one(
        {"nombre_app": nombre_app},
        {"$set": documento},
        upsert=True
    )
    
    client.close()

def generar_csv_Mercaderia():
    print("Comenzando la ejecución del script para la vista Mercadería...")
    
    client = MongoClient(MONGODB_URI)
    db = client[DB_NAME]
    coleccion_temp = db[TEMP_COLLECTION_NAME]
    
    inicio_ejecucion = datetime.now()
    docs_insertados = 0
    
    try:
        # Eliminar la colección temporal si existe
        db.drop_collection(TEMP_COLLECTION_NAME)
        print(f"Colección temporal '{TEMP_COLLECTION_NAME}' eliminada (si existía).")
        
        crear_indices(coleccion_temp)
        
        offset = 0
        with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = []
            
            while True:
                df_chunk = obtener_datos_sql(offset, CHUNK_SIZE)
                if df_chunk.empty:
                    break
                
                futures.append(executor.submit(procesar_chunk, df_chunk, coleccion_temp))
                offset = df_chunk['ID_Vega'].max()
                
                time.sleep(1)  # Prevenir sobrecarga del servidor
            
            for future in tqdm(concurrent.futures.as_completed(futures), total=len(futures), desc="Procesando chunks"):
                docs_insertados += future.result()
        
        mensaje = f"Script ejecutado exitosamente. Se insertaron {docs_insertados} documentos."
        print(mensaje)
        
        # Renombrar la colección temporal a la final
        renombrar_coleccion_seguro(db, TEMP_COLLECTION_NAME, FINAL_COLLECTION_NAME)
        
        fin_ejecucion = datetime.now()
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()
        registrar_auditoria(NOMBRE_APP, inicio_ejecucion, fin_ejecucion, duracion, "Éxito")
        
        return docs_insertados
    
    except Exception as e:
        fin_ejecucion = datetime.now()
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()
        registrar_auditoria(NOMBRE_APP, inicio_ejecucion, fin_ejecucion, duracion, "Error", str(e))
        raise
    
    finally:
        client.close()

if __name__ == '__main__':
    print("Iniciando proceso ETL de Mercadería...")
    generar_csv_Mercaderia()
    print("Proceso ETL de Mercadería completado.")