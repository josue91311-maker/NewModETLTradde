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
MONGO_COLLECTION = "VegaVentaHistoricaTraddeNew"

# ======================================================
# CONFIGURACION LOGGING
# ======================================================

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('etl_ventas.log'),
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
    - Desde: Primer día del mes pasado
    - Hasta: Día de ayer
    
    Retorna: Tupla (fecha_inicio, fecha_fin) en formato 'dd/mm/yyyy'
    """
    hoy = datetime.now().date()
    ayer = hoy - timedelta(days=1)
    
    # Primer día del mes pasado
    primer_dia_mes_actual = hoy.replace(day=1)

    primer_dia_mes_pasado = (primer_dia_mes_actual - timedelta(days=1)).replace(day=1)
    
    fecha_inicio = primer_dia_mes_actual.strftime('%d/%m/%Y')
    fecha_fin = ayer.strftime('%d/%m/%Y')
    
    logger.info(f"Rango de fechas calculado automáticamente:")
    logger.info(f"  Desde: {fecha_inicio}")
    logger.info(f"  Hasta: {fecha_fin}")
    
    return fecha_inicio, fecha_fin


def build_sql_query(fecha_inicio: str, fecha_fin: str) -> str:
    """
    Construye la consulta SQL con las fechas proporcionadas
    
    Args:
        fecha_inicio: Fecha en formato 'dd/mm/yyyy'
        fecha_fin: Fecha en formato 'dd/mm/yyyy'
    
    Retorna: String con la consulta SQL
    """
    query = f"""
    
    


	     SELECT 
		        cliente.PKID AS IDCliente,
       Producto.PKID AS IDProducto,
       rtrim( ps.codigo) AS CodProducto,
       rtrim(ps.descripcion) as Producto,
      cp.Fecha AS fecha,
       ItemCp.ValorVenta AS venta 
		 
		 
		 
		 
		
     FROM dbo.Cp WITH (nolock) INNER JOIN  
     dbo.Persona AS Cliente WITH (nolock) ON Cliente.PKID = dbo.Cp.IDPersona INNER JOIN  
     dbo.ItemCp WITH (nolock) ON dbo.Cp.PKID = dbo.ItemCp.IDCp INNER JOIN  
     dbo.ItemProducto WITH (nolock) ON dbo.ItemCp.PKID = dbo.ItemProducto.PKID INNER JOIN  
     dbo.Producto WITH (nolock) ON dbo.ItemProducto.IDProducto = dbo.Producto.PKID  
     INNER JOIN ProductoServicio ps WITH (nolock) ON producto.PKID=ps.PKID  
     inner join dbo.VegaDescuentoProducto WITH (nolock) ON ps.PKID=VegaDescuentoProducto.IDProducto  

    WHERE   (cp.Fecha between '{fecha_inicio}' and '{fecha_fin}')    
    --AND (itemcp.Anulado = 0)   
    and (cp.Anulado = 0)  
    and (cp.IDTipoAsociado ='864')  
    AND (ItemCp.Bonificacion = 0) -- and (itemcp.EsItemAgrupacion=0)  



    """
    return query


# ======================================================
# EXTRACT - LEER DE SQL SERVER
# ======================================================

def extract_from_sql_server(fecha_inicio: str = None, fecha_fin: str = None) -> pd.DataFrame:
    """
    Extrae datos de SQL Server
    
    Args:
        fecha_inicio: Fecha inicio en formato 'dd/mm/yyyy' (opcional)
        fecha_fin: Fecha fin en formato 'dd/mm/yyyy' (opcional)
    
    Retorna: DataFrame con los datos extraídos
    """
    try:
        # Si no se proporcionan fechas, calcularlas automáticamente
        if fecha_inicio is None or fecha_fin is None:
            fecha_inicio, fecha_fin = get_date_range()
        
        logger.info("Iniciando conexión a SQL Server...")
        
        # Construir la consulta SQL
        sql_query = build_sql_query(fecha_inicio, fecha_fin)
        
        # Conectar y extraer datos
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
    Transforma los datos para MongoDB
    
    Args:
        df: DataFrame original
    
    Retorna: DataFrame transformado
    """
    try:
        logger.info("Iniciando transformación de datos...")
        
        # Copiar para no modificar original
        df_transform = df.copy()
        
        # Convertir fecha a datetime
        df_transform['fecha'] = pd.to_datetime(df_transform['fecha'], format='%Y-%m-%d')
        
        # Convertir tipos de datos
        df_transform['IDCliente'] = df_transform['IDCliente'].astype('int64')
        df_transform['IDProducto'] = df_transform['IDProducto'].astype('int64')
        df_transform['venta'] = pd.to_numeric(df_transform['venta'], errors='coerce')
        
        # Rellenar NaN en columnas numéricas
        df_transform['venta'] = df_transform['venta'].fillna(0)
        
        # Limpiar espacios en blanco en columnas de texto
        df_transform['CodProducto'] = df_transform['CodProducto'].str.strip()
        df_transform['Producto'] = df_transform['Producto'].str.strip()
        
        # Redondear valores monetarios a 2 decimales
        df_transform['venta'] = df_transform['venta'].round(2)
        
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

def load_to_mongodb(df: pd.DataFrame, delete_existing: bool = True) -> Dict:
    """
    Carga los datos a MongoDB
    
    Args:
        df: DataFrame con los datos transformados
        delete_existing: Si True, borra registros del rango de fechas en MongoDB
    
    Retorna: Diccionario con estadísticas de carga
    """
    try:
        logger.info("Conectando a MongoDB...")
        
        # Conectar a MongoDB
        client = MongoClient(MONGO_URI)
        db = client[MONGO_DB]
        collection = db[MONGO_COLLECTION]
        
        # Obtener rango de fechas del DataFrame
        fecha_min = df['fecha'].min()
        fecha_max = df['fecha'].max()
        
        logger.info(f"Rango de fechas en datos: {fecha_min} a {fecha_max}")
        
        # Borrar registros existentes en el rango de fechas (opcional)
        if delete_existing:
            delete_result = collection.delete_many({
                'fecha': {
                    '$gte': fecha_min,
                    '$lte': fecha_max
                }
            })
            logger.info(f"✓ Registros borrados en MongoDB: {delete_result.deleted_count}")
        
        # Convertir DataFrame a lista de diccionarios
        records = df.to_dict('records')
        
        # Insertar datos
        if records:
            insert_result = collection.insert_many(records)
            logger.info(f"✓ Registros insertados en MongoDB: {len(insert_result.inserted_ids)}")
        else:
            logger.warning("⚠ No hay registros para insertar")
        
        # Estadísticas finales
        total_docs = collection.count_documents({})
        stats = {
            'insertados': len(insert_result.inserted_ids) if records else 0,
            'borrados': delete_result.deleted_count if delete_existing else 0,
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
@flow(name="DataTraddeHistorico", log_prints=True)
def run_etl(fecha_inicio: str = None, fecha_fin: str = None) -> Dict:

    try:
        # Logger para Prefect o consola
        try:
            logger_prefect = get_run_logger()
        except:
            logger_prefect = logger

        inicio = datetime.now()

        logger_prefect.info("=" * 70)
        logger_prefect.info("INICIANDO PIPELINE ETL - VENTAS HISTORICAS")
        logger_prefect.info("=" * 70)

        # EXTRACT
        logger_prefect.info("[1/3] EXTRACT - Leyendo de SQL Server...")
        df_extracted = extract_from_sql_server(fecha_inicio, fecha_fin)

        # TRANSFORM
        logger_prefect.info("[2/3] TRANSFORM - Transformando datos...")
        df_transformed = transform_data(df_extracted)

        # LOAD
        logger_prefect.info("[3/3] LOAD - Cargando a MongoDB...")
        stats_load = load_to_mongodb(df_transformed, delete_existing=True)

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
    """
    Punto de entrada principal del script
    """
    # Ejecutar ETL con fechas automáticas
    resultado = run_etl()
    
    # Retornar código de salida según resultado
    if resultado['estado'] == 'exitoso':
        print("\n✓ ETL ejecutado correctamente")
        sys.exit(0)
    else:
        print(f"\n✗ Error en ETL: {resultado.get('error', 'Unknown error')}")
        sys.exit(1)


if __name__ == "__main__":
    main()