import pyodbc
from pymongo import MongoClient
from datetime import datetime
import time
from prefect import flow, get_run_logger

# ======================================================
# CONFIGURACION
# ======================================================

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

MONGO_URI = "mongodb://192.168.2.49:27020"
MONGO_DB = "tradde-mixtos"
MONGO_COLLECTION = "minirebatte_criterio_shampo"

QUERY = """
    WITH ClaseValida AS (
        SELECT * FROM vClaseProductoSinPaneton WITH (nolock)
        WHERE PKID IN (
          8
        )
    )
    SELECT
        p.PKID          AS IDProducto,
        RTRIM(ps.Codigo)       AS CodProducto,
        RTRIM(ps.Descripcion)  AS Producto,
        RTRIM(cv.Descripcion)  AS Clase
    FROM Producto p
    INNER JOIN ProductoServicio ps ON ps.PKID = p.PKID
    INNER JOIN Persona pp          ON pp.PKID = p.IDProveedor
    INNER JOIN ClaseValida cv      ON cv.PKID = ps.IDClaseProductoServicio
    WHERE pp.PKID = 90005
      AND ps.Activo = 1
	  AND (ps.Codigo IN ('080121','080122','080291','080293','080125','080241','080166','080101','080102','081111','081285','080230','080108',
'081123','080114','081294','081157','080168','080169','081295','080107','080704','081209','081300','086114','086115',
'086124','081312','086135','086136','080574','080575','080576','080577','080579','086146','086152','086153','082230','086155','086163','086169'))

"""

# ======================================================
# FLOW PRINCIPAL
# ======================================================

@flow(name="Carga-rebatte-criterio-01")
def run_etl():
    """Flow principal - ETL simple con borrado y recarga completa"""
    logger = get_run_logger()
    logger.info("="*60)
    logger.info("INICIANDO CARGA MINI REBATTE CRITERIO shampo")
    logger.info("="*60)

    inicio_total = time.time()
    conn = None
    mongo_client = None
    cursor = None

    try:
        # ========== CONECTAR SQL SERVER ==========
        logger.info("Conectando a SQL Server...")
        conn = pyodbc.connect(CONN_STR, timeout=30)
        logger.info("✅ SQL Server conectado")

        # ========== CONECTAR MONGODB ==========
        logger.info("Conectando a MongoDB...")
        mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
        mongo_client.server_info()
        db = mongo_client[MONGO_DB]
        collection = db[MONGO_COLLECTION]
        logger.info("✅ MongoDB conectado")

        # ========== BORRAR COLECCION ==========
        logger.info("Borrando colección existente...")
        resultado_borrado = collection.delete_many({})
        logger.info(f"✅ Registros eliminados: {resultado_borrado.deleted_count}")

        # ========== EJECUTAR QUERY ==========
        logger.info("Ejecutando query SQL...")
        cursor = conn.cursor()
        cursor.execute(QUERY)
        columns = [col[0] for col in cursor.description]
        logger.info(f"✅ Query ejecutada - Columnas: {columns}")

        # ========== PROCESAR Y CARGAR ==========
        logger.info("Iniciando carga en MongoDB...")
        BATCH_SIZE = 1000
        docs_batch = []
        total = 0
        lotes = 0
        inicio_carga = time.time()

        while True:
            rows = cursor.fetchmany(BATCH_SIZE)

            if not rows:
                break

            for row in rows:
                doc = dict(zip(columns, row))
                doc["IDProducto"]  = int(doc["IDProducto"])
                doc["CodProducto"] = str(doc["CodProducto"]).strip() if doc["CodProducto"] else ""
                doc["Producto"]    = str(doc["Producto"]).strip()    if doc["Producto"]    else ""
                doc["Clase"]       = str(doc["Clase"]).strip()       if doc["Clase"]       else ""
                docs_batch.append(doc)
                total += 1

            if docs_batch:
                collection.insert_many(docs_batch, ordered=False)
                lotes += 1
                elapsed = time.time() - inicio_carga
                velocidad = total / elapsed if elapsed > 0 else 0
                logger.info(f"Lote {lotes}: {total} registros ({velocidad:.0f} reg/seg)")
                docs_batch = []

        # ========== RESULTADO FINAL ==========
        tiempo_total = time.time() - inicio_total
        logger.info("="*60)
        logger.info("✅ ETL COMPLETADO EXITOSAMENTE")
        logger.info("="*60)
        logger.info(f"Total registros: {total}")
        logger.info(f"Lotes procesados: {lotes}")
        logger.info(f"Tiempo total: {tiempo_total:.2f} segundos")
        if total > 0:
            logger.info(f"Velocidad: {total/tiempo_total:.0f} registros/segundo")

        return {
            "status": "SUCCESS",
            "total": total,
            "tiempo": tiempo_total,
            "timestamp": datetime.now().isoformat()
        }

    except Exception as e:
        logger.error("="*60)
        logger.error(f"❌ ERROR: {str(e)}")
        logger.error("="*60)
        raise

    finally:
        try:
            if cursor:
                cursor.close()
            if conn:
                conn.close()
            if mongo_client:
                mongo_client.close()
            logger.info("✅ Conexiones cerradas")
        except:
            pass

# ======================================================
# EJECUTAR
# ======================================================

if __name__ == "__main__":
    run_etl()