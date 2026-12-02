import pyodbc
from pymongo import MongoClient, InsertOne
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
MONGO_COLLECTION = "CaracteristicaPersonalizadaCliente"

# ======================================================
# QUERIES SQL
# ======================================================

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

# Query para obtener el último PKID registrado
QUERY_GET_LAST_PKID = """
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

SELECT cpc.PKID, CPC.IDCliente, CP.Codigo
FROM [PG].[CaracteristicaPersonalizadaCliente] CPC
INNER JOIN [PG].[CaracteristicaPersonalizada] CP ON CPC.IDCaracteristicaPersonalizada=CP.PKID 
INNER JOIN [PG].[TipoCaracteristicaPersonalizada] AS TipoCaracteristicaPersonalizada
    ON TipoCaracteristicaPersonalizada.PKID = CPC.IDTipoCaracteristica 
    AND CP.IDTipoCaracteristica=TipoCaracteristicaPersonalizada.PKID
INNER JOIN SoloClientesEspecial ss ON ss.IDCliente=cpc.IDCliente
WHERE cpc.PKID > ?
ORDER BY cpc.PKID ASC
"""

# ======================================================
# FUNCIONES
# ======================================================

def get_connection():
    """Crea una conexión a SQL Server"""
    return pyodbc.connect(CONN_STR)

def get_mongo_connection():
    """Crea una conexión a MongoDB"""
    client = MongoClient(MONGO_URI)
    return client, client[MONGO_DB]

def log_message(message):
    """Imprime mensajes con timestamp"""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] {message}")

def carga_inicial():
    """
    CARGA INICIAL RÁPIDA: Borra TODO e inserta con lotes grandes
    """
    log_message("===== INICIANDO CARGA INICIAL (TURBO) =====")
    inicio = time.time()
    
    conn = get_connection()
    cursor = conn.cursor()
    
    mongo_client, db = get_mongo_connection()
    collection = db[MONGO_COLLECTION]
    
    try:
        # PASO 1: Eliminar índices (más rápido que borrar)
        log_message("Eliminando índices...")
        try:
            collection.drop_indexes()
        except:
            pass
        
        # PASO 2: Borrar colección completa
        log_message("Borrando colección...")
        result = collection.delete_many({})
        log_message(f"✓ Documentos eliminados: {result.deleted_count}")
        
        # PASO 3: Ejecutar query
        log_message("Ejecutando query en SQL Server...")
        cursor.execute(QUERY_FULL_LOAD)
        
        columns = [col[0] for col in cursor.description]
        
        # PASO 4: Insertar con lotes MÁS GRANDES (10,000)
        BATCH_SIZE = 10000
        operations = []
        total = 0
        
        log_message("Cargando registros en MongoDB...")
        
        while True:
            rows = cursor.fetchmany(BATCH_SIZE)
            
            if not rows:
                break
            
            for row in rows:
                doc = dict(zip(columns, row))
                
                # Convertir tipos de datos
                doc["PKID"] = int(doc["PKID"])
                doc["IDCliente"] = int(doc["IDCliente"])
                doc["Codigo"] = str(doc["Codigo"]).strip()
                
                # Usar InsertOne en lugar de UpdateOne (más rápido)
                operations.append(InsertOne(doc))
                
                total += 1
            
            # Ejecutar inserción en lotes grandes
            if operations:
                try:
                    collection.bulk_write(operations, ordered=False)
                except Exception as e:
                    # Si hay duplicados, insertar uno por uno ignorando errores
                    for op in operations:
                        try:
                            collection.insert_one(op._doc)
                        except:
                            pass
                
                operations = []
                elapsed = time.time() - inicio
                velocidad = total / elapsed if elapsed > 0 else 0
                log_message(f"Registros cargados: {total} ({velocidad:.0f} reg/seg)")
        
        # PASO 5: Recrear índices
        log_message("Creando índices...")
        collection.create_index("PKID", unique=True)
        collection.create_index("IDCliente")
        collection.create_index("Codigo")
        
        elapsed = time.time() - inicio
        log_message("===== CARGA INICIAL COMPLETADA =====")
        log_message(f"TOTAL REGISTROS INSERTADOS: {total}")
        log_message(f"Tiempo total: {elapsed:.2f} segundos")
        log_message(f"Velocidad: {total/elapsed:.0f} registros/segundo")
        
        return total
        
    except Exception as e:
        log_message(f"❌ ERROR en carga inicial: {str(e)}")
        raise
    finally:
        cursor.close()
        conn.close()
        mongo_client.close()

def carga_incremental():
    """
    CARGA INCREMENTAL RÁPIDA: Solo registros nuevos
    """
    log_message("===== INICIANDO CARGA INCREMENTAL (TURBO) =====")
    inicio = time.time()
    
    conn = get_connection()
    cursor = conn.cursor()
    
    mongo_client, db = get_mongo_connection()
    collection = db[MONGO_COLLECTION]
    
    try:
        # Obtener el último PKID
        last_doc = collection.find_one(sort=[("PKID", -1)])
        
        if last_doc is None:
            last_pkid = 0
            log_message("No hay registros previos")
        else:
            last_pkid = last_doc["PKID"]
            log_message(f"Último PKID en MongoDB: {last_pkid}")
        
        # Ejecutar query incremental
        log_message("Buscando registros nuevos en SQL Server...")
        cursor.execute(QUERY_GET_LAST_PKID, (last_pkid,))
        
        columns = [col[0] for col in cursor.description]
        
        # Insertar con lotes grandes
        BATCH_SIZE = 10000
        operations = []
        total = 0
        
        log_message("Cargando registros nuevos...")
        
        while True:
            rows = cursor.fetchmany(BATCH_SIZE)
            
            if not rows:
                break
            
            for row in rows:
                doc = dict(zip(columns, row))
                
                doc["PKID"] = int(doc["PKID"])
                doc["IDCliente"] = int(doc["IDCliente"])
                doc["Codigo"] = str(doc["Codigo"]).strip()
                
                operations.append(InsertOne(doc))
                
                total += 1
            
            # Ejecutar inserción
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
                elapsed = time.time() - inicio
                velocidad = total / elapsed if elapsed > 0 else 0
                log_message(f"Registros cargados: {total} ({velocidad:.0f} reg/seg)")
        
        elapsed = time.time() - inicio
        log_message("===== CARGA INCREMENTAL COMPLETADA =====")
        log_message(f"REGISTROS NUEVOS INSERTADOS: {total}")
        log_message(f"Tiempo total: {elapsed:.2f} segundos")
        if total > 0:
            log_message(f"Velocidad: {total/elapsed:.0f} registros/segundo")
        
        return total
        
    except Exception as e:
        log_message(f"❌ ERROR en carga incremental: {str(e)}")
        raise
    finally:
        cursor.close()
        conn.close()
        mongo_client.close()

def validar_registros():
    """
    VALIDACION: Cuenta registros en MongoDB
    """
    log_message("===== INICIANDO VALIDACION =====")
    
    mongo_client, db = get_mongo_connection()
    collection = db[MONGO_COLLECTION]
    
    try:
        total = collection.count_documents({})
        
        log_message(f"===== RESULTADO =====")
        log_message(f"TOTAL REGISTROS EN MONGODB: {total}")
        
        return total
            
    except Exception as e:
        log_message(f"❌ ERROR en validación: {str(e)}")
        raise
    finally:
        mongo_client.close()

# ======================================================
# MENU PRINCIPAL
# ======================================================

def menu_principal():
    """Menu interactivo"""
    
    while True:
        print("\n" + "="*50)
        print("SISTEMA DE ETL (TURBO)")
        print("="*50)
        print("\n1. CARGA INICIAL (Borra y carga TODO - RÁPIDO)")
        print("2. CARGA INCREMENTAL (Solo nuevos - RÁPIDO)")
        print("3. VALIDAR REGISTROS (Contar en MongoDB)")
        print("4. SALIR")
        print("\n" + "="*50)
        
        opcion = input("\nOpción (1-4): ").strip()
        
        if opcion == "1":
            try:
                carga_inicial()
            except Exception as e:
                log_message(f"Error: {e}")
                
        elif opcion == "2":
            try:
                carga_incremental()
            except Exception as e:
                log_message(f"Error: {e}")
                
        elif opcion == "3":
            try:
                validar_registros()
            except Exception as e:
                log_message(f"Error: {e}")
                
        elif opcion == "4":
            log_message("Saliendo...")
            break
        else:
            print("Opción no válida")

# ======================================================
# EJECUTAR
# ======================================================

if __name__ == "__main__":
    menu_principal()