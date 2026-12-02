import pyodbc
from pymongo import MongoClient, UpdateOne
from datetime import datetime
import time

# ======================================================
# CONFIGURACION SQL SERVER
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

# ======================================================
# CONFIGURACION MONGO
# ======================================================

MONGO_URI = "mongodb://192.168.2.49:27020"
MONGO_DB = "tradde-mixtos"
MONGO_COLLECTION = "VegaCuotaSurtidoCliente"

# ======================================================
# QUERY SQL
# ======================================================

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
    v.CuotaSoles
FROM VegaCuotaSurtidoCliente v
INNER JOIN SoloClientesEspecial ss ON v.IDCliente = ss.IDCliente
"""

# ======================================================
# FUNCIONES
# ======================================================

def log_message(message):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] {message}")

def carga_unica():
    log_message("===== INICIANDO CARGA UNICA =====")
    inicio = time.time()

    # Conexion SQL Server
    log_message("Conectando a SQL Server...")
    conn = pyodbc.connect(CONN_STR)
    cursor = conn.cursor()

    # Conexion MongoDB
    log_message("Conectando a MongoDB...")
    mongo_client = MongoClient(MONGO_URI)
    db = mongo_client[MONGO_DB]
    collection = db[MONGO_COLLECTION]
    log_message("Conexiones establecidas")

    try:
        # Eliminar índice PKID si existe (no aplica a esta colección)
        log_message("Verificando índices en la colección...")
        try:
            collection.drop_index("PKID_1")
            log_message("Índice PKID_1 eliminado")
        except Exception:
            log_message("Índice PKID_1 no existe, continuando...")

        # Ejecutar query
        log_message("Ejecutando query en SQL Server...")
        cursor.execute(QUERY)
        columns = [col[0] for col in cursor.description]
        log_message(f"Columnas obtenidas: {columns}")

        # ETL por lotes
        BATCH_SIZE = 1000
        operations = []
        total = 0

        log_message("Iniciando carga en MongoDB...")

        while True:
            rows = cursor.fetchmany(BATCH_SIZE)

            if not rows:
                break

            for row in rows:
                doc = dict(zip(columns, row))

                # Convertir tipos según columnas del query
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
                operations = []

            elapsed = time.time() - inicio
            velocidad = total / elapsed if elapsed > 0 else 0
            log_message(f"Procesados: {total} ({velocidad:.0f} reg/seg)")

        elapsed = time.time() - inicio
        log_message("===== CARGA UNICA COMPLETADA =====")
        log_message(f"TOTAL REGISTROS PROCESADOS: {total}")
        log_message(f"Tiempo total: {elapsed:.2f} segundos")
        if total > 0:
            log_message(f"Velocidad final: {total/elapsed:.0f} registros/segundo")

    except Exception as e:
        log_message(f"ERROR en carga: {str(e)}")
        raise

    finally:
        cursor.close()
        conn.close()
        mongo_client.close()
        log_message("Conexiones cerradas")

# ======================================================
# EJECUTAR
# ======================================================

if __name__ == "__main__":
    carga_unica()