import pyodbc
from pymongo import MongoClient, UpdateOne, ASCENDING
from datetime import datetime, date
import time
from prefect import flow, get_run_logger

# ======================================================
# FECHAS DINAMICAS
# ======================================================

def get_fecha_inicio() -> str:
    """Primer día del mes actual."""
    hoy = date.today()
    return hoy.replace(day=1).strftime("%Y-%m-%d")

def get_fecha_fin() -> str:
    """Día de hoy (fecha máxima)."""
    return date.today().strftime("%Y-%m-%d")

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
MONGO_COLLECTION = "rebatte_cantidadPromocion_01"

def build_query(fecha_inicio: str, fecha_fin: str) -> str:
    return f"""
WITH pedidosfacturados AS (
    SELECT 
        Cp.PKID AS IDCp,
        Cp.IDPersona
    FROM Pedido WITH (NOLOCK)
    INNER JOIN Cp WITH (NOLOCK) ON Pedido.PKID = Cp.PKID
    WHERE  
        Cp.Fecha BETWEEN '{fecha_inicio}' AND '{fecha_fin}'
        AND Pedido.EstadoFacturacion = 'TOTAL'
        AND Cp.Anulado = 0 
),
itempedidos AS (
    SELECT 
        ItemCp.PKID AS IDItem,
        ItemPedido.IDDefinicionBonificacion,
        RTRIM(dd.Codigo) AS CodBonifiacion
    FROM pedidosfacturados pedidofac
    INNER JOIN ItemCp WITH (NOLOCK) ON ItemCp.IDCp = pedidofac.IDCp 
    INNER JOIN ItemPedido WITH (NOLOCK) ON ItemPedido.PKID = ItemCp.PKID
    INNER JOIN DefinicionBonificacion dd WITH (NOLOCK) 
        ON dd.PKID = ItemPedido.IDDefinicionBonificacion 
    WHERE 
        ItemCp.Anulado = 0
        AND dd.Activo = 1
),
clientessolo AS (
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
)
SELECT  
    t.IDCliente,
    t.CodBonifiacion,
    SUM(t.CantidadTotal) AS CantidadFinal
FROM (
    -- VENTAS (POSITIVO)
    SELECT   
        cp.IDPersona AS IDCliente,
        ItemPedido.IDDefinicionBonificacion,
        RTRIM(dd.codigo) AS CodBonifiacion,
        ISNULL(SUM(ItemCp.Cantidad), 0) AS CantidadTotal
    FROM Pedido P 
    INNER JOIN CP CP ON CP.PKID = P.PKID
    INNER JOIN ItemCp WITH (NOLOCK) ON ItemCp.IDCp = CP.PKID 
    INNER JOIN ItemPedido WITH (NOLOCK) ON ItemPedido.PKID = ItemCp.PKID
    INNER JOIN DefinicionBonificacion dd 
        ON dd.PKID = ItemPedido.IDDefinicionBonificacion
    INNER JOIN clientessolo ccc ON ccc.IDCliente = cp.IDPersona
    WHERE 
        Cp.Fecha BETWEEN '{fecha_inicio}' AND '{fecha_fin}'
        AND P.EstadoFacturacion = 'TOTAL'
        AND Cp.Anulado = 0 
        AND ItemCp.Anulado = 0
        AND dd.Activo = 1
    GROUP BY  
        cp.IDPersona,
        ItemPedido.IDDefinicionBonificacion,
        RTRIM(dd.codigo)

    UNION ALL

    -- NOTAS DE CREDITO (NEGATIVO)
    SELECT 
        ncred.IDPersona AS IDCliente,
        Pedidos.IDDefinicionBonificacion,
        Pedidos.CodBonifiacion,
        -1 * ISNULL(SUM(ncred.Cantidad), 0) AS CantidadTotal
    FROM PG.DataHistorica_VENTA ncred WITH (NOLOCK)
    INNER JOIN ItemCpRelacionado itcprel WITH (NOLOCK) 
        ON itcprel.IDItemCp = ncred.IDItem
    INNER JOIN ItemCp itcpvta WITH (NOLOCK) 
        ON itcpvta.PKID = itcprel.IDItemCpRelacionado
    INNER JOIN ItemCpRelacionado itcprelpedido WITH (NOLOCK) 
        ON itcprelpedido.IDItemCp = itcprel.IDItemCpRelacionado
    INNER JOIN itempedidos AS Pedidos 
        ON Pedidos.IDItem = itcprelpedido.IDItemCpRelacionado
    INNER JOIN clientessolo ccc ON ccc.IDCliente = ncred.IDPersona
    WHERE 
        ncred.IDTipoAsociado = 818
    GROUP BY 
        ncred.IDPersona,
        Pedidos.IDDefinicionBonificacion,
        Pedidos.CodBonifiacion
) t
GROUP BY 
    t.IDCliente,
    t.CodBonifiacion
"""

# ======================================================
# FLOW PRINCIPAL
# ======================================================

@flow(name="Carga-Rebatte-CantidadPromocion")
def run_etl():
    """Flow principal - ETL Rebatte Cantidad Promocion"""
    logger = get_run_logger()

    # ========== FECHAS DINAMICAS ==========
    fecha_inicio = get_fecha_inicio()
    fecha_fin    = get_fecha_fin()

    logger.info("="*60)
    logger.info("INICIANDO CARGA REBATTE CANTIDAD PROMOCION")
    logger.info("="*60)
    logger.info(f"Periodo: {fecha_inicio} → {fecha_fin}")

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

        # ========== ASEGURAR INDICES ==========
        logger.info("Verificando índices...")
        # Índice compuesto único por IDCliente + CodBonifiacion (clave de negocio)
        collection.create_index(
            [("IDCliente", ASCENDING), ("CodBonifiacion", ASCENDING)],
            unique=True,
            name="idx_cliente_bonificacion"
        )
        # Índice individual por IDCliente para búsquedas por cliente
        collection.create_index(
            [("IDCliente", ASCENDING)],
            name="idx_cliente"
        )
        # Índice individual por CodBonifiacion para búsquedas por promoción
        collection.create_index(
            [("CodBonifiacion", ASCENDING)],
            name="idx_codBonificacion"
        )
        logger.info("✅ Índices verificados/creados")

        # ========== EJECUTAR QUERY ==========
        logger.info("Ejecutando query SQL...")
        cursor = conn.cursor()
        cursor.execute(build_query(fecha_inicio, fecha_fin))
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
                doc["IDCliente"]      = int(doc["IDCliente"])
                doc["CodBonifiacion"] = str(doc["CodBonifiacion"]).strip() if doc["CodBonifiacion"] is not None else ""
                doc["CantidadFinal"]  = float(doc["CantidadFinal"]) if doc["CantidadFinal"] is not None else 0.0

                operations.append(
                    UpdateOne(
                        {
                            "IDCliente":      doc["IDCliente"],
                            "CodBonifiacion": doc["CodBonifiacion"]
                        },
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