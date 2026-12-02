import pyodbc
from pymongo import MongoClient, UpdateOne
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
MONGO_COLLECTION = "VegaCuotaSurtidoCliente"

QUERY = """
WITH SoloClientesEspecial AS (
    SELECT DISTINCT p.PKID AS IDCliente, p.Codigo AS CodigoCliente
    FROM DireccionZona dz
    INNER JOIN persona p ON dz.IDCliente = p.PKID
    INNER JOIN DireccionCliente dc ON dc.PKID = dz.IDDireccion
    INNER JOIN Direccion dd ON dd.PKID = dc.PKID
    INNER JOIN zona z ON z.PKID = dz.IDZona
    INNER JOIN zona zr ON zr.PKID = dc.IDZonaReparto
    INNER JOIN ZonaRutaVendedor zrv ON zrv.IDZona = z.PKID
    INNER JOIN RutaVendedor rr ON rr.PKID = zrv.IDRutaVendedor
    INNER JOIN AsignacionRutaZonaVendedor ass ON ass.PKID = rr.IDAsignacionRutaZonaVendedor
    INNER JOIN Persona pv ON pv.PKID = ass.IDVendedor
    INNER JOIN Vendedor v ON v.PKID = pv.PKID
    WHERE dd.DireccionPrincipal = 1
      AND dd.Activo = 1
      AND p.Activo = 1
      AND RTRIM(PV.Codigo) IN (
          '02A01','02A02','02A03','02A04','02A05','02A06','02A07'
      )
      AND p.PKID IN (
          SELECT DISTINCT p.PKID AS IDCliente
          FROM PortafolioProducto pp
          INNER JOIN LineaCreditoPorPortafolioProducto ll ON pp.PKID = ll.IDPortafolioProducto
          INNER JOIN Persona p ON p.PKID = ll.IDCliente
          WHERE pp.Nombre = 'FV A Con P&G'
      )
)
SELECT
    v.IDCliente,
  v.CuotaSurtido as  CuotaSoles
FROM VegaCuotaSurtidoCliente v
INNER JOIN SoloClientesEspecial ss ON v.IDCliente = ss.IDCliente
"""

# ======================================================
# FLOW PRINCIPAL
# ======================================================

@flow(name="Carga-VegaCuotaSurtidoCliente")
def run_etl():
    """Flow principal - ETL simple y funcional"""
    logger = get_run_logger()
    logger.info("="*60)
    logger.info("INICIANDO CARGA VEGA CUOTA SURTIDO CLIENTE")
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

        # ========== EJECUTAR QUERY ==========
        logger.info("Ejecutando query SQL...")
        cursor = conn.cursor()
        cursor.execute(QUERY)
        columns = [col[0] for col in cursor.description]
        logger.info(f"✅ Query ejecutada - Columnas: {columns}")

        # ========== PROCESAR Y CARGAR ==========
        logger.info("Iniciando carga en MongoDB...")
        BATCH_SIZE = 1000
        operations = []
        total = 0
        lotes = 0
        inicio_carga = time.time()

        while True:
            rows = cursor.fetchmany(BATCH_SIZE)
            
            if not rows:
                break

            for row in rows:
                doc = dict(zip(columns, row))
                doc["IDCliente"] = int(doc["IDCliente"])
                doc["CuotaSoles"] = float(doc["CuotaSoles"]) if doc["CuotaSoles"] is not None else 0.0

                operations.append(
                    UpdateOne(
                        {"IDCliente": doc["IDCliente"]},
                        {"$set": doc},
                        upsert=True
                    )
                )
                total += 1

            if operations:
                collection.bulk_write(operations, ordered=False)
                lotes += 1
                elapsed = time.time() - inicio_carga
                velocidad = total / elapsed if elapsed > 0 else 0
                logger.info(f"Lote {lotes}: {total} registros ({velocidad:.0f} reg/seg)")
                operations = []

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
        # Limpiar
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