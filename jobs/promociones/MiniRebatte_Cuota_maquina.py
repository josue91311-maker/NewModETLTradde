import pyodbc
from pymongo import MongoClient, UpdateOne, ASCENDING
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
MONGO_COLLECTION = "miniRebatte_CuotaPlanMaquina"

QUERY = """


	with SoloClientesEspecial as (
 select distinct p.PKID as IDCliente,p.Codigo as CodigoCliente 
 from DireccionZona   dz WITH (nolock)
 inner join persona p WITH (nolock)  on dz.IDCliente=p.PKID
 inner join DireccionCliente dc WITH (nolock) on dc.PKID=dz.IDDireccion
 inner join Direccion dd WITH (nolock) on dd.PKID=dc.PKID
 inner join zona z WITH (nolock) on z.PKID=dz.IDZona
 inner join zona zr WITH (nolock) on zr.PKID=dc.IDZonaReparto
 inner join ZonaRutaVendedor zrv WITH (nolock) on zrv.IDZona = z.PKID
 inner join RutaVendedor rr WITH (nolock) on rr.PKID=zrv.IDRutaVendedor
 inner join AsignacionRutaZonaVendedor ass WITH (nolock) on ass.PKID=rr.IDAsignacionRutaZonaVendedor
 inner join Persona pv  WITH (nolock) on pv.PKID=ass.IDVendedor
 inner join Vendedor v WITH (nolock) on v.PKID=pv.PKID

 where dd.DireccionPrincipal=1 
 and dd.Activo=1 
 and p.Activo=1 
 AND rtrim(PV.Codigo) in (
 '02A01','02A02','02A03','02A04','02A05','02A06','02A07'
 )
 and p.PKID in (select distinct p.PKID as IDCliente from PortafolioProducto pp inner join LineaCreditoPorPortafolioProducto ll on pp.PKID=ll.IDPortafolioProducto
INNER JOIN Persona p on p.PKID=ll.IDCliente
where pp.Nombre  =  'FV A Con P&G')
)
    SELECT
        Persona.PKID,
        RTRIM(Persona.Codigo) AS Codigo,
        C.Cuota,
        C.PorcentajeDescuento
    FROM [GrupoVega].[PG_REBATE_MAQUINA] AS C WITH (NOLOCK)
        INNER JOIN Persona WITH (NOLOCK) ON Persona.Codigo = C.ClienteCodigo
		inner join SoloClientesEspecial ss on ss.IDCliente=persona.PKID
"""

# ======================================================
# FLOW PRINCIPAL
# ======================================================

@flow(name="Carga-miniRebatte-CuotaPlanMaquina")
def run_etl():
    """Flow principal - ETL Rebatte CuotaPlanMaquina"""
    logger = get_run_logger()
    logger.info("="*60)
    logger.info("INICIANDO CARGA MINIREBATTE CUOTA PLAN MAQUINA")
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

        # ========== LIMPIAR COLECCION ANTES DE CARGAR ==========
        logger.info("Limpiando colección existente...")
        delete_result = collection.delete_many({})
        logger.info(f"✅ Registros eliminados: {delete_result.deleted_count}")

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
                doc["PKID"]                 = int(doc["PKID"])
                doc["Codigo"]               = str(doc["Codigo"]).strip() if doc["Codigo"] is not None else ""
                doc["Cuota"]                = float(doc["Cuota"]) if doc["Cuota"] is not None else 0.0
                doc["PorcentajeDescuento"]  = float(doc["PorcentajeDescuento"]) if doc["PorcentajeDescuento"] is not None else 0.0

                operations.append(
                    UpdateOne(
                        {"PKID": doc["PKID"]},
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

        # ========== CREAR INDICES ==========
        logger.info("Creando índices...")
        collection.create_index(
            [("PKID", ASCENDING)],
            unique=True,
            name="idx_pkid"
        )
        collection.create_index(
            [("Codigo", ASCENDING)],
            name="idx_codigo"
        )
        logger.info("✅ Índices creados")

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