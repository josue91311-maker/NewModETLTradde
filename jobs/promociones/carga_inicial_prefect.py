import pyodbc
from pymongo import MongoClient, InsertOne
from datetime import datetime
from prefect import flow, task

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
MONGO_COLLECTION = "CaracteristicaPersonalizadaCliente"

QUERY_FULL_LOAD = """
with SoloClientesEspecial as (
 select distinct p.PKID as IDCliente,p.Codigo as CodigoCliente 
 from DireccionZona dz 
 inner join persona p on dz.IDCliente=p.PKID
 inner join DireccionCliente dc on dc.PKID=dz.IDDireccion
 inner join Direccion dd on dd.PKID=dc.PKID
 inner join zona z on z.PKID=dz.IDZona
 inner join zona zr on zr.PKID=dc.IDZonaReparto
 inner join ZonaRutaVendedor zrv on zrv.IDZona = z.PKID
 inner join RutaVendedor rr on rr.PKID=zrv.IDRutaVendedor
 inner join AsignacionRutaZonaVendedor ass on ass.PKID=rr.IDAsignacionRutaZonaVendedor
 inner join Persona pv on pv.PKID=ass.IDVendedor
 inner join Vendedor v on v.PKID=pv.PKID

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

SELECT distinct cpc.PKID, CPC.IDCliente, CP.Codigo
FROM [PG].[CaracteristicaPersonalizadaCliente] CPC
INNER JOIN [PG].[CaracteristicaPersonalizada] CP ON CPC.IDCaracteristicaPersonalizada=CP.PKID 
INNER JOIN [PG].[TipoCaracteristicaPersonalizada] AS TipoCaracteristicaPersonalizada
    ON TipoCaracteristicaPersonalizada.PKID = CPC.IDTipoCaracteristica 
    AND CP.IDTipoCaracteristica=TipoCaracteristicaPersonalizada.PKID
INNER JOIN SoloClientesEspecial ss ON ss.IDCliente=cpc.IDCliente
ORDER BY cpc.PKID ASC
"""

# ======================================================
# TASKS
# ======================================================

@task(name="Conectar a SQL Server")
def conectar_sql():
    """Crea conexión a SQL Server"""
    return pyodbc.connect(CONN_STR)

@task(name="Conectar a MongoDB")
def conectar_mongo():
    """Crea conexión a MongoDB"""
    client = MongoClient(MONGO_URI)
    return client, client[MONGO_DB]

@task(name="Limpiar MongoDB")
def limpiar_mongo(mongo_client, db):
    """Elimina índices y borra colección"""
    collection = db[MONGO_COLLECTION]
    
    try:
        collection.drop_indexes()
    except:
        pass
    
    result = collection.delete_many({})
    return result.deleted_count

@task(name="Cargar datos desde SQL")
def cargar_datos_sql(conn):
    """Ejecuta query en SQL Server y retorna todos los datos"""
    cursor = conn.cursor()
    cursor.execute(QUERY_FULL_LOAD)
    columns = [col[0] for col in cursor.description]
    rows = cursor.fetchall()
    
    return rows, columns

@task(name="Insertar en MongoDB")
def insertar_mongo(rows, columns, db):
    """Inserta datos en MongoDB con lotes"""
    collection = db[MONGO_COLLECTION]
    BATCH_SIZE = 10000
    operations = []
    total = 0
    
    # Procesar filas en lotes
    for i in range(0, len(rows), BATCH_SIZE):
        batch = rows[i:i + BATCH_SIZE]
        
        for row in batch:
            doc = dict(zip(columns, row))
            doc["PKID"] = int(doc["PKID"])
            doc["IDCliente"] = int(doc["IDCliente"])
            doc["Codigo"] = str(doc["Codigo"]).strip()
            
            operations.append(InsertOne(doc))
            total += 1
        
        if operations:
            try:
                collection.bulk_write(operations, ordered=False)
            except:
                for op in operations:
                    try:
                        collection.insert_one(op._doc)
                    except:
                        pass
            
            operations = []
    
    return total

@task(name="Crear índices")
def crear_indices(db):
    """Crea índices en MongoDB"""
    collection = db[MONGO_COLLECTION]
    collection.create_index("PKID", unique=True)
    collection.create_index("IDCliente")
    collection.create_index("Codigo")
    return "Índices creados"

# ======================================================
# FLOW
# ======================================================

@flow(name="Carga Inicial - ETL")
def carga_inicial_flow():
    """Flow principal de carga inicial"""
    
    # Conectar a bases de datos
    conn = conectar_sql()
    mongo_client, db = conectar_mongo()
    
    # Limpiar MongoDB
    eliminados = limpiar_mongo(mongo_client, db)
    
    # Cargar datos de SQL
    rows, columns = cargar_datos_sql(conn)
    
    # Insertar en MongoDB
    total = insertar_mongo(rows, columns, db)
    
    # Crear índices
    crear_indices(db)
    
    # Cerrar conexiones
    conn.close()
    mongo_client.close()
    
    return {
        "documentos_eliminados": eliminados,
        "documentos_insertados": total
    }

if __name__ == "__main__":
    carga_inicial_flow()
