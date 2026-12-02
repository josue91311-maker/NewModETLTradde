import pyodbc
import pandas as pd
from pymongo import MongoClient, ASCENDING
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
MONGO_COLLECTION = "minirebatte_cantidadPromocion_dia_Maquina"
MONGO_COLLECTION_TEMP = "minirebatte_cantidadPromocion_dia_Maquina_temp"

# ======================================================
# CONFIGURACION LOGGING
# ======================================================

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('etl_minirebatte_cantidad_promocion_dia_maquina.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


# ======================================================
# QUERY SQL
# ======================================================

SQL_QUERY = """
    


 WITH forcellave AS (
        SELECT PKIDcp, PKIDForce FROM Radar_Force_cp WITH (nolock)
    ), Cabecera AS (
        SELECT Cp.PKID AS IDCP, Cp.IDPersona
        FROM dbo.Cp WITH (nolock)
        INNER JOIN CpDistribucion WITH (nolock) ON CpDistribucion.PKID = Cp.PKID
		    INNER JOIN ItemCp WITH (nolock) ON Cp.pkid = ItemCp.IDCp
    INNER JOIN ItemProducto WITH (nolock) ON ItemCp.PKID = ItemProducto.PKID
    INNER JOIN Producto WITH (nolock) ON ItemProducto.IDProducto = Producto.PKID
    INNER JOIN productoservicio pss WITH (nolock) ON Producto.PKID = pss.PKID
    INNER JOIN ItemPedido it WITH (nolock) ON it.PKID = ItemCp.PKID
		   INNER JOIN vClaseProductoSinPaneton WITH (nolock) ON vClaseProductoSinPaneton.PKID = pss.IDClaseProductoServicio  -- restriccion de productos panetones

        WHERE (dbo.Cp.Fecha >= CAST(GETDATE() AS DATE))
          AND CpDistribucion.IDFuerzaVentas   IN  (1, 7, 32, 38, 45, 56, 131, 132, 157, 160, 168, 184)
		
          AND dbo.Cp.IDTipoAsociado = '864'
          AND Cp.Anulado = 0      AND pss.IDClaseProductoServicio IN (
           27,300041039
      ) AND Producto.PKID <> 21491 and Producto.IDProveedor = 90005
    )
    SELECT
        Cp.IDPersona,
        RTRIM(dd.codigo) AS CodPromocion,
        ISNULL(SUM(ItemCp.Cantidad), 0) AS Cantidad,
        ISNULL(ff.PKIDForce, '') AS IDForce
    FROM Cabecera Cp
    INNER JOIN ItemCp WITH (nolock) ON Cp.IDCP = ItemCp.IDCp
    INNER JOIN ItemPedido it WITH (nolock) ON it.PKID = ItemCp.PKID
    INNER JOIN DefinicionBonificacion dd WITH (nolock) ON dd.PKID = it.IDDefinicionBonificacion
	
    LEFT JOIN forcellave ff ON ff.PKIDcp = Cp.IDCP
	    WHERE 
    
       dd.Activo = 1 
    GROUP BY Cp.IDPersona, RTRIM(dd.codigo), ISNULL(ff.PKIDForce, '')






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

        df_transform['IDPersona']    = df_transform['IDPersona'].astype('int64')
        df_transform['CodPromocion'] = df_transform['CodPromocion'].str.strip()
        df_transform['Cantidad']     = pd.to_numeric(df_transform['Cantidad'], errors='coerce').fillna(0).round(2)
        df_transform['IDForce']      = df_transform['IDForce'].str.strip()
        df_transform['fecha_carga']  = datetime.now()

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

        # Paso 2: Swap de colecciones
        logger.info("Realizando swap de colecciones...")

        MONGO_COLLECTION_OLD = MONGO_COLLECTION + "_old"

        if MONGO_COLLECTION in db.list_collection_names():
            db[MONGO_COLLECTION].rename(MONGO_COLLECTION_OLD)
            logger.info(f"Colección '{MONGO_COLLECTION}' renombrada a '{MONGO_COLLECTION_OLD}'")

        db[MONGO_COLLECTION_TEMP].rename(MONGO_COLLECTION)
        logger.info(f"Colección temporal renombrada a '{MONGO_COLLECTION}'")

        # Paso 3: Eliminar _old
        if MONGO_COLLECTION_OLD in db.list_collection_names():
            db[MONGO_COLLECTION_OLD].drop()
            logger.info(f"Colección antigua '{MONGO_COLLECTION_OLD}' eliminada")

        # Paso 4: Crear índices en la colección final
        logger.info("Creando índices...")
        final_col = db[MONGO_COLLECTION]

        # Índice compuesto único (clave de negocio)
        final_col.create_index(
            [("IDPersona", ASCENDING), ("CodPromocion", ASCENDING), ("IDForce", ASCENDING)],
            unique=True,
            name="idx_persona_promocion_force"
        )
        # Índice individual por IDPersona
        final_col.create_index(
            [("IDPersona", ASCENDING)],
            name="idx_persona"
        )
        # Índice individual por CodPromocion
        final_col.create_index(
            [("CodPromocion", ASCENDING)],
            name="idx_codpromocion"
        )
        # Índice individual por IDForce
        final_col.create_index(
            [("IDForce", ASCENDING)],
            name="idx_force"
        )
        logger.info("✅ Índices creados")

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

@flow(name="DataTraddeMiniRebatteCantidadPromocionDia_maquina", log_prints=True)
def run_etl() -> Dict:
    try:
        try:
            logger_prefect = get_run_logger()
        except:
            logger_prefect = logger

        inicio = datetime.now()

        logger_prefect.info("=" * 70)
        logger_prefect.info("INICIANDO PIPELINE ETL - MINIREBATTE CANTIDAD PROMOCION DIA MAQUINA")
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