import pyodbc
import pandas as pd
from pymongo import MongoClient
from datetime import datetime
import logging
from typing import Dict
from prefect import flow, get_run_logger

# ======================================================
# CONFIGURACION
# ======================================================

# SQL SERVER
SQL_SERVER = "192.168.2.16"
SQL_DATABASE = "digalimenta41"
SQL_USER = "Test10"
SQL_PASSWORD = "Peru2023"

CONN_STR = (
    "DRIVER={ODBC Driver 17 for SQL Server};"
    f"SERVER={SQL_SERVER};"
    f"DATABASE={SQL_DATABASE};"
    f"UID={SQL_USER};"
    f"PWD={SQL_PASSWORD}"
)

# MONGO
MONGO_URI = "mongodb://192.168.2.49:27020"
MONGO_DB = "tradde-mixtos"
MONGO_COLLECTION = "VegaVentaHoyTraddeNew"
MONGO_COLLECTION_TEMP = "VegaVentaHoyTraddeNew_temp"

# ======================================================
# CONFIGURACION LOGGING
# ======================================================

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('etl_ventas_hoy.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


# ======================================================
# QUERY SQL
# ======================================================

SQL_QUERY = """


	WITH forcellave as (
	select  PKIDcp,PKIDForce from Radar_Force_cp WITH (nolock) 

	)

	     SELECT 
		        cliente.PKID AS IDPersona,
       Producto.PKID AS IDProducto,
       rtrim( ps.codigo) AS CodProducto,
       rtrim(ps.descripcion) as Producto,
      cp.Fecha AS fecha,
       ItemCp.ValorVenta AS venta 
		 ,isnull(fl.PKIDForce,'') as llave
		 
		 
		 
		
     FROM dbo.Cp WITH (nolock) INNER JOIN  
     dbo.Persona AS Cliente WITH (nolock) ON Cliente.PKID = dbo.Cp.IDPersona INNER JOIN  
     dbo.ItemCp WITH (nolock) ON dbo.Cp.PKID = dbo.ItemCp.IDCp INNER JOIN  
     dbo.ItemProducto WITH (nolock) ON dbo.ItemCp.PKID = dbo.ItemProducto.PKID INNER JOIN  
     dbo.Producto WITH (nolock) ON dbo.ItemProducto.IDProducto = dbo.Producto.PKID  
     INNER JOIN ProductoServicio ps WITH (nolock) ON producto.PKID=ps.PKID  
     inner join dbo.VegaDescuentoProducto WITH (nolock) ON ps.PKID=VegaDescuentoProducto.IDProducto  
	 left join forcellave fl on fl.PKIDcp=cp.PKID
    WHERE   (cast(cp.Fecha as date) = cast(getdate() as date))   
    --AND (itemcp.Anulado = 0)   
    and (cp.Anulado = 0)  
    and (cp.IDTipoAsociado ='864')  
    AND (ItemCp.Bonificacion = 0) -- and (itemcp.EsItemAgrupacion=0)  


"""


# ======================================================
# EXTRACT
# ======================================================

def extract_from_sql_server() -> pd.DataFrame:
    try:
        logger.info("Iniciando conexión a SQL Server...")

        with pyodbc.connect(CONN_STR) as conn:
            df = pd.read_sql(SQL_QUERY, conn)

        logger.info(f"Datos extraídos exitosamente: {len(df)} registros")
        logger.info(f"Columnas: {list(df.columns)}")

        return df

    except pyodbc.Error as e:
        logger.error(f"Error en conexión SQL Server: {e}")
        raise
    except Exception as e:
        logger.error(f"Error inesperado en extract: {e}")
        raise


# ======================================================
# TRANSFORM
# ======================================================

def transform_data(df: pd.DataFrame) -> pd.DataFrame:
    try:
        logger.info("Iniciando transformación de datos...")

        df_transform = df.copy()

        df_transform['fecha'] = pd.to_datetime(df_transform['fecha'], format='%Y-%m-%d')
        df_transform['IDPersona'] = df_transform['IDPersona'].astype('int64')
        df_transform['IDProducto'] = df_transform['IDProducto'].astype('int64')
        df_transform['venta'] = pd.to_numeric(df_transform['venta'], errors='coerce').fillna(0).round(2)
        df_transform['CodProducto'] = df_transform['CodProducto'].str.strip()
        df_transform['Producto'] = df_transform['Producto'].str.strip()
        df_transform['llave'] = df_transform['llave'].str.strip()
        df_transform['fecha_carga'] = datetime.now()

        logger.info(f"Transformación completada: {len(df_transform)} registros")

        return df_transform

    except Exception as e:
        logger.error(f"Error en transformación: {e}")
        raise


# ======================================================
# LOAD - SWAP ATOMICO CON COLECCION TEMPORAL
# ======================================================

def load_to_mongodb(df: pd.DataFrame) -> Dict:
    try:
        logger.info("Conectando a MongoDB...")

        client = MongoClient(MONGO_URI)
        db = client[MONGO_DB]

        # Paso 1: Insertar en colección temporal
        logger.info(f"Insertando datos en colección temporal '{MONGO_COLLECTION_TEMP}'...")
        temp_col = db[MONGO_COLLECTION_TEMP]
        temp_col.drop()

        records = df.to_dict('records')

        if records:
            insert_result = temp_col.insert_many(records)
            logger.info(f"Insertados en temporal: {len(insert_result.inserted_ids)} registros")
        else:
            logger.warning("No hay registros para insertar")
            client.close()
            return {'insertados': 0, 'estado': 'sin_datos'}

        # Paso 2: Renombrar colección principal a backup transitorio y temporal a principal
        logger.info("Realizando swap de colecciones...")

        MONGO_COLLECTION_OLD = MONGO_COLLECTION + "_old"

        # Si existe la colección principal, renombrarla a _old
        if MONGO_COLLECTION in db.list_collection_names():
            db[MONGO_COLLECTION].rename(MONGO_COLLECTION_OLD)
            logger.info(f"Colección '{MONGO_COLLECTION}' renombrada a '{MONGO_COLLECTION_OLD}'")

        # Renombrar temporal a principal
        db[MONGO_COLLECTION_TEMP].rename(MONGO_COLLECTION)
        logger.info(f"Colección temporal renombrada a '{MONGO_COLLECTION}'")

        # Paso 3: Eliminar la colección _old
        if MONGO_COLLECTION_OLD in db.list_collection_names():
            db[MONGO_COLLECTION_OLD].drop()
            logger.info(f"Colección antigua '{MONGO_COLLECTION_OLD}' eliminada")

        total_docs = db[MONGO_COLLECTION].count_documents({})
        stats = {
            'insertados': len(insert_result.inserted_ids),
            'total_coleccion': total_docs,
            'fecha_ejecucion': datetime.now()
        }

        logger.info(f"✓ Carga completada: {stats}")
        client.close()
        return stats

    except Exception as e:
        logger.error(f"✗ Error en carga a MongoDB: {e}")
        raise


# ======================================================
# PIPELINE ETL COMPLETO
# ======================================================
@flow(name="DataTraddeHoy", log_prints=True)
def run_etl() -> Dict:

    try:
        # detectar si estamos dentro de Prefect
        try:
            logger_prefect = get_run_logger()
        except:
            logger_prefect = logger

        inicio = datetime.now()

        logger_prefect.info("=" * 70)
        logger_prefect.info("INICIANDO PIPELINE ETL - VENTAS HOY (PEDIDOS)")
        logger_prefect.info("=" * 70)

        logger_prefect.info("[1/3] EXTRACT - Leyendo de SQL Server...")
        df_extracted = extract_from_sql_server()

        logger_prefect.info("[2/3] TRANSFORM - Transformando datos...")
        df_transformed = transform_data(df_extracted)

        logger_prefect.info("[3/3] LOAD - Cargando a MongoDB con swap atómico...")
        stats_load = load_to_mongodb(df_transformed)

        duracion = datetime.now() - inicio

        logger_prefect.info("=" * 70)
        logger_prefect.info("PIPELINE ETL COMPLETADO EXITOSAMENTE")
        logger_prefect.info(f"Tiempo total: {duracion.total_seconds():.2f} segundos")
        logger_prefect.info("=" * 70)

        return {
            'estado': 'exitoso',
            'registros_procesados': len(df_transformed),
            'registros_insertados': stats_load['insertados'],
            'tiempo_segundos': duracion.total_seconds(),
            'fecha_ejecucion': datetime.now().isoformat()
        }

    except Exception as e:

        logger.error("=" * 70)
        logger.error(f"ERROR EN PIPELINE ETL: {str(e)}")
        logger.error("=" * 70)

        return {
            'estado': 'error',
            'error': str(e),
            'fecha_ejecucion': datetime.now().isoformat()
        }

# ======================================================
# MAIN
# ======================================================



if __name__ == "__main__":
    run_etl()