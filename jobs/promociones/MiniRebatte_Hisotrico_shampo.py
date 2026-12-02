import pyodbc
import pandas as pd
from pymongo import MongoClient
from datetime import datetime, timedelta
import logging
from typing import List, Dict, Tuple
import sys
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
MONGO_COLLECTION = "minirebatte_historico_shampo"

# ======================================================
# CONFIGURACION LOGGING
# ======================================================

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('etl_minirebatte_historico_shampo.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


# ======================================================
# FUNCIONES UTILITARIAS
# ======================================================

def get_date_range() -> Tuple[str, str]:
    """
    Calcula el rango de fechas automáticamente:
    - Desde: Primer día del mes actual
    - Hasta: Día de ayer

    Retorna: Tupla (fecha_inicio, fecha_fin) en formato 'dd/mm/yyyy'
    """
    hoy = datetime.now().date()
    ayer = hoy - timedelta(days=1)

    primer_dia_mes_actual = hoy.replace(day=1)

    fecha_inicio = primer_dia_mes_actual.strftime('%d/%m/%Y')
    fecha_fin = hoy.strftime('%d/%m/%Y')

    logger.info(f"Rango de fechas calculado automáticamente:")
    logger.info(f"  Desde: {fecha_inicio}")
    logger.info(f"  Hasta: {fecha_fin}")

    return fecha_inicio, fecha_fin


def build_sql_query(fecha_inicio: str, fecha_fin: str) -> str:
    """
    Construye la consulta SQL con las fechas proporcionadas.
    Incluye CpVentas (IDTipoAsociado=883) sumadas positivas
    y NotasCredito (IDTipoAsociado=818) sumadas negativas,
    filtradas por clase de producto y fuerza de ventas.

    Args:
        fecha_inicio: Fecha en formato 'dd/mm/yyyy'
        fecha_fin: Fecha en formato 'dd/mm/yyyy'

    Retorna: String con la consulta SQL
    """
    query = f"""
 
	WITH clase1 AS (
    SELECT c.PKID
    FROM vClaseProductoSinPaneton c WITH (NOLOCK)
    WHERE c.PKID IN (
     
	8
    )), productosva as (
	select ps.PKID,ps.Codigo,ps.IDClaseProductoServicio from ProductoServicio ps WITH (nolock) where ps.Codigo in ('080121','080122','080291','080293','080125','080241','080166','080101','080102','081111','081285','080230','080108',
'081123','080114','081294','081157','080168','080169','081295','080107','080704','081209','081300','086114','086115',
'086124','081312','086135','086136','080574','080575','080576','080577','080579','086146','086152','086153','082230','086155','086163','086169')
	
	)


SELECT 
    t.IDPersona,
    SUM(t.Total) AS Total
FROM (

    -- CpVenta: positivo
    SELECT
        vta.IDPersona,
        SUM(ISNULL(vta.Total, 0)) AS Total
    FROM PG.DataHistorica_VENTA vta WITH (NOLOCK)
    INNER JOIN clase1 clase ON clase.PKID = vta.IDClaseProductoServicio
    INNER JOIN cp cc WITH (NOLOCK) ON cc.PKID = vta.IDCp
	inner join productosva pv on pv.PKID=vta.IDProducto
    WHERE
	vta.Fecha BETWEEN '{fecha_inicio}' AND '{fecha_fin}'
	--vta.Fecha BETWEEN '14/04/2026' AND '14/04/2026'
        AND vta.IDTipoAsociado = '883'
        AND vta.CpDistribucionIDFuerzaVentas IN (
           1, 7, 32, 38, 45, 56, 131, 132, 157, 160, 168, 184
        )
        AND cc.Anulado = 0
    GROUP BY vta.IDPersona

    UNION ALL

    -- NotaCredito: negativo
    SELECT
        vta.IDPersona,
        -SUM(ISNULL(vta.Total, 0)) AS Total
    FROM PG.DataHistorica_VENTA vta WITH (NOLOCK)
    INNER JOIN clase1 clase ON clase.PKID = vta.IDClaseProductoServicio
    INNER JOIN cp cc WITH (NOLOCK) ON cc.PKID = vta.IDCp
	inner join productosva pv on pv.PKID=vta.IDProducto
    WHERE 
	vta.Fecha BETWEEN '{fecha_inicio}' AND '{fecha_fin}'
	--vta.Fecha BETWEEN '14/04/2026' AND '14/04/2026'
        AND vta.IDTipoAsociado = '818'
        AND vta.CpDistribucionIDFuerzaVentas IN (
           1, 7, 32, 38, 45, 56, 131, 132, 157, 160, 168, 184
        )
        AND cc.Anulado = 0
    GROUP BY vta.IDPersona

) t
GROUP BY t.IDPersona
    """
    return query


# ======================================================
# EXTRACT - LEER DE SQL SERVER
# ======================================================

def extract_from_sql_server(fecha_inicio: str = None, fecha_fin: str = None) -> pd.DataFrame:
    """
    Extrae datos de SQL Server.

    Args:
        fecha_inicio: Fecha inicio en formato 'dd/mm/yyyy' (opcional)
        fecha_fin: Fecha fin en formato 'dd/mm/yyyy' (opcional)

    Retorna: DataFrame con los datos extraídos
    """
    try:
        if fecha_inicio is None or fecha_fin is None:
            fecha_inicio, fecha_fin = get_date_range()

        logger.info("Iniciando conexión a SQL Server...")

        sql_query = build_sql_query(fecha_inicio, fecha_fin)

        with pyodbc.connect(CONN_STR) as conn:
            df = pd.read_sql(sql_query, conn)

        logger.info(f"✓ Datos extraídos exitosamente: {len(df)} registros")
        logger.info(f"Columnas: {list(df.columns)}")

        return df

    except pyodbc.Error as e:
        logger.error(f"✗ Error en conexión SQL Server: {e}")
        raise
    except Exception as e:
        logger.error(f"✗ Error inesperado en extract: {e}")
        raise


# ======================================================
# TRANSFORM - TRANSFORMAR DATOS
# ======================================================

def transform_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Transforma los datos para MongoDB.

    Args:
        df: DataFrame original

    Retorna: DataFrame transformado
    """
    try:
        logger.info("Iniciando transformación de datos...")

        df_transform = df.copy()

        # Convertir tipos de datos
        df_transform['IDPersona'] = df_transform['IDPersona'].astype('int64')
        df_transform['Total'] = pd.to_numeric(df_transform['Total'], errors='coerce').fillna(0)

        # Redondear valores monetarios a 2 decimales
        df_transform['Total'] = df_transform['Total'].round(2)

        # Agregar timestamp de carga
        df_transform['fecha_carga'] = datetime.now()

        logger.info(f"✓ Transformación completada: {len(df_transform)} registros")
        logger.info(f"Tipos de datos:\n{df_transform.dtypes}")

        return df_transform

    except Exception as e:
        logger.error(f"✗ Error en transformación: {e}")
        raise


# ======================================================
# LOAD - CARGAR A MONGODB
# ======================================================

def load_to_mongodb(df: pd.DataFrame, fecha_inicio: str, fecha_fin: str, delete_existing: bool = True) -> Dict:
    """
    Carga los datos a MongoDB.

    Args:
        df: DataFrame con los datos transformados
        fecha_inicio: Fecha inicio en formato 'dd/mm/yyyy' (para borrado)
        fecha_fin: Fecha fin en formato 'dd/mm/yyyy' (para borrado)
        delete_existing: Si True, borra registros del rango de fechas en MongoDB

    Retorna: Diccionario con estadísticas de carga
    """
    try:
        logger.info("Conectando a MongoDB...")

        client = MongoClient(MONGO_URI)
        db = client[MONGO_DB]
        collection = db[MONGO_COLLECTION]

        # Convertir fechas para el filtro de borrado
        fecha_min = datetime.strptime(fecha_inicio, '%d/%m/%Y')
        fecha_max = datetime.strptime(fecha_fin, '%d/%m/%Y')

        logger.info(f"Rango de fechas para limpieza: {fecha_min.date()} a {fecha_max.date()}")

        deleted_count = 0
        if delete_existing:
            delete_result = collection.delete_many({
                'fecha_carga': {
                    '$gte': fecha_min,
                    '$lte': fecha_max + timedelta(days=1)
                }
            })
            deleted_count = delete_result.deleted_count
            logger.info(f"✓ Registros borrados en MongoDB: {deleted_count}")

        records = df.to_dict('records')

        inserted_count = 0
        if records:
            insert_result = collection.insert_many(records)
            inserted_count = len(insert_result.inserted_ids)
            logger.info(f"✓ Registros insertados en MongoDB: {inserted_count}")
        else:
            logger.warning("⚠ No hay registros para insertar")

        total_docs = collection.count_documents({})
        stats = {
            'insertados': inserted_count,
            'borrados': deleted_count,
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

@flow(name="DataMiniRebatteHistoricoshampo", log_prints=True)
def run_etl(fecha_inicio: str = None, fecha_fin: str = None) -> Dict:

    try:
        try:
            logger_prefect = get_run_logger()
        except:
            logger_prefect = logger

        inicio = datetime.now()

        logger_prefect.info("=" * 70)
        logger_prefect.info("INICIANDO PIPELINE ETL - MINI REBATTE HISTORICO ")
        logger_prefect.info("=" * 70)

        # Resolver fechas una sola vez para reutilizarlas en load
        if fecha_inicio is None or fecha_fin is None:
            fecha_inicio, fecha_fin = get_date_range()

        # EXTRACT
        logger_prefect.info("[1/3] EXTRACT - Leyendo de SQL Server...")
        df_extracted = extract_from_sql_server(fecha_inicio, fecha_fin)

        # TRANSFORM
        logger_prefect.info("[2/3] TRANSFORM - Transformando datos...")
        df_transformed = transform_data(df_extracted)

        # LOAD
        logger_prefect.info("[3/3] LOAD - Cargando a MongoDB...")
        stats_load = load_to_mongodb(df_transformed, fecha_inicio, fecha_fin, delete_existing=True)

        duracion = datetime.now() - inicio

        logger_prefect.info("=" * 70)
        logger_prefect.info("PIPELINE ETL COMPLETADO EXITOSAMENTE")
        logger_prefect.info(f"Tiempo total: {duracion.total_seconds():.2f} segundos")
        logger_prefect.info("=" * 70)

        return {
            'estado': 'exitoso',
            'registros_procesados': len(df_transformed),
            'registros_insertados': stats_load['insertados'],
            'registros_borrados': stats_load['borrados'],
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
# FUNCION MAIN
# ======================================================

def main():
    resultado = run_etl()

    if resultado['estado'] == 'exitoso':
        print("\n✓ ETL ejecutado correctamente")
        sys.exit(0)
    else:
        print(f"\n✗ Error en ETL: {resultado.get('error', 'Unknown error')}")
        sys.exit(1)


if __name__ == "__main__":
    main()