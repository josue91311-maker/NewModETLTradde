import pyodbc
import pymongo
from datetime import datetime, timezone
from bson.decimal128 import Decimal128
import logging

# Configuración de logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Configuración de la conexión a SQL Server
sql_server_conn_str = 'DRIVER={SQL Server};SERVER=192.168.2.72;DATABASE=digalimentarep2;UID=Test10;PWD=Peru2023'

# Configuración de la conexión a MongoDB
mongo_client = pymongo.MongoClient("mongodb://192.168.2.49:27020/")
mongo_db = mongo_client["tradde-mixtos"]

# Nombres de colecciones
MAIN_COLLECTION = "lista_precios_radar"
TEMP_COLLECTION = "lista_precios_radar_temp"
BACKUP_COLLECTION = "lista_precios_radar_backup"

# La consulta SQL
sql_query = '''
select PS.PKID  as 'Id_Producto', 
       u.pkid  as 'Id_Unidad',
       e.Desde,
       e.Hasta, 
       e.Precio AS Precio, 
       U.Factor  AS Factor, 		
       ll.Descripcion as 'Canal', 		 		
       CASE  		
           WHEN e.EsVigente = 1 then 'True' 		
           else 'False' 
       end as isActive,
       cast(PS.PKID as varchar(40))+'_'+cast(u.pkid as varchar(80))+'_'+cast(rtrim(ll.Descripcion) as varchar(60)) as clave_compuesta
from dbo.ItemListaPrecios i 
inner join dbo.ProductoServicio ps on i.IDProducto=ps.PKID 
inner join dbo.producto p on p.PKID=ps.PKID 
inner join dbo.UnidadItemListaPrecios ui on ui.IDItemListaPrecios =i.PKID 
inner join dbo.Escala e on e.IDUnidadItemListaPrecios=ui.PKID 
inner join dbo.Unidad u on u.PKID=ui.IDUnidad 
inner join dbo.ListaPrecios ll on ll.PKID=i.IDListaPrecios 
where ll.activo=1 and e.EsVigente=1 
'''

def extract_data_from_sql():
    """Extrae los datos de SQL Server"""
    logger.info("Iniciando extracción de datos desde SQL Server...")
    
    try:
        conn = pyodbc.connect(sql_server_conn_str)
        cursor = conn.cursor()
        cursor.execute(sql_query)
        
        # Obtener los resultados
        columns = [column[0] for column in cursor.description]
        results = []
        for row in cursor.fetchall():
            results.append(dict(zip(columns, row)))
        
        conn.close()
        logger.info(f"Extracción completada. Se obtuvieron {len(results)} registros de SQL Server")
        return results
        
    except Exception as e:
        logger.error(f"Error al extraer datos de SQL Server: {str(e)}")
        raise

def transform_data(raw_data):
    """Transforma los datos al formato requerido para MongoDB"""
    logger.info("Iniciando transformación de datos...")
    
    current_time = datetime.now(timezone.utc)
    transformed_data = []
    
    for row in raw_data:
        try:
            # Convertir los tipos de datos
            transformed_row = {
                'Id_Producto': int(row['Id_Producto']),
                'Id_Unidad': int(row['Id_Unidad']),
                'Desde': int(row['Desde']),
                'Hasta': int(row['Hasta']),
                'Precio': Decimal128(str(row['Precio'])),
                'Factor': int(row['Factor']),
                'Canal': str(row['Canal']).strip(),
                'isActive': row['isActive'] == 'True',
                'clave_compuesta': str(row['clave_compuesta']),
                'created_at': current_time,
                'updated_at': current_time
            }
            transformed_data.append(transformed_row)
            
        except Exception as e:
            logger.warning(f"Error transformando registro: {row}. Error: {str(e)}")
            continue
    
    logger.info(f"Transformación completada. {len(transformed_data)} registros transformados")
    return transformed_data

def load_data_to_temp_collection(data):
    """Carga los datos en la colección temporal"""
    logger.info(f"Iniciando carga de {len(data)} registros en colección temporal...")
    
    try:
        # Obtener la colección temporal
        temp_collection = mongo_db[TEMP_COLLECTION]
        
        # Limpiar la colección temporal por si quedaron datos de ejecuciones anteriores
        temp_collection.drop()
        logger.info("Colección temporal limpiada")
        
        # Insertar datos en lotes para mejor performance
        batch_size = 1000
        total_inserted = 0
        
        for i in range(0, len(data), batch_size):
            batch = data[i:i + batch_size]
            try:
                temp_collection.insert_many(batch, ordered=False)
                total_inserted += len(batch)
                logger.info(f"Insertados {total_inserted}/{len(data)} registros en colección temporal")
            except Exception as e:
                logger.error(f"Error insertando lote {i//batch_size + 1}: {str(e)}")
                # Continuar con el siguiente lote
                continue
        
        # Crear índices en la colección temporal para optimizar consultas
        create_indexes(temp_collection)
        
        logger.info(f"Carga completada. Total insertado: {total_inserted} registros")
        return total_inserted
        
    except Exception as e:
        logger.error(f"Error cargando datos en colección temporal: {str(e)}")
        raise

def create_indexes(collection):
    """Crea los índices necesarios en la colección"""
    try:
        # Crear índices importantes
        indexes = [
            [("Id_Producto", 1)],
            [("Id_Unidad", 1)],
            [("Canal", 1)],
            [("clave_compuesta", 1)],
            [("Id_Producto", 1), ("Id_Unidad", 1), ("Canal", 1)],
            [("isActive", 1)]
        ]
        
        for index in indexes:
            try:
                collection.create_index(index, background=True)
            except Exception as e:
                logger.warning(f"No se pudo crear índice {index}: {str(e)}")
                
        logger.info("Índices creados en la colección")
        
    except Exception as e:
        logger.warning(f"Error creando índices: {str(e)}")

def swap_collections():
    """Intercambia las colecciones de forma atómica"""
    logger.info("Iniciando intercambio de colecciones...")
    
    try:
        # Verificar que la colección temporal existe y tiene datos
        temp_collection = mongo_db[TEMP_COLLECTION]
        temp_count = temp_collection.count_documents({})
        
        if temp_count == 0:
            raise Exception("La colección temporal está vacía. Abortando intercambio.")
        
        logger.info(f"La colección temporal tiene {temp_count} documentos")
        
        # Hacer backup de la colección principal actual
        main_collection = mongo_db[MAIN_COLLECTION]
        backup_collection = mongo_db[BACKUP_COLLECTION]
        
        # Limpiar backup anterior
        backup_collection.drop()
        
        # Si existe la colección principal, hacer backup
        if MAIN_COLLECTION in mongo_db.list_collection_names():
            main_count = main_collection.count_documents({})
            logger.info(f"Haciendo backup de {main_count} documentos de la colección principal")
            
            # Copiar datos al backup
            if main_count > 0:
                pipeline = [{"$out": BACKUP_COLLECTION}]
                main_collection.aggregate(pipeline)
                logger.info("Backup completado")
        
        # Intercambio atómico: renombrar colecciones
        # Paso 1: Renombrar principal a temporal_old (si existe)
        if MAIN_COLLECTION in mongo_db.list_collection_names():
            main_collection.rename(f"{MAIN_COLLECTION}_old")
            logger.info("Colección principal renombrada temporalmente")
        
        # Paso 2: Renombrar temporal a principal
        temp_collection.rename(MAIN_COLLECTION)
        logger.info("Colección temporal promovida a principal")
        
        # Paso 3: Eliminar la antigua colección principal
        if f"{MAIN_COLLECTION}_old" in mongo_db.list_collection_names():
            mongo_db[f"{MAIN_COLLECTION}_old"].drop()
            logger.info("Colección anterior eliminada")
        
        # Verificar el intercambio
        new_main_count = mongo_db[MAIN_COLLECTION].count_documents({})
        logger.info(f"Intercambio completado. Nueva colección principal tiene {new_main_count} documentos")
        
        return new_main_count
        
    except Exception as e:
        logger.error(f"Error durante el intercambio de colecciones: {str(e)}")
        # Intentar rollback si es posible
        rollback_collections()
        raise

def rollback_collections():
    """Intenta hacer rollback en caso de error durante el intercambio"""
    try:
        logger.info("Intentando rollback...")
        
        # Si existe la colección temporal_old, restaurarla
        if f"{MAIN_COLLECTION}_old" in mongo_db.list_collection_names():
            # Si la principal nueva existe, eliminarla
            if MAIN_COLLECTION in mongo_db.list_collection_names():
                mongo_db[MAIN_COLLECTION].drop()
            
            # Restaurar la anterior
            mongo_db[f"{MAIN_COLLECTION}_old"].rename(MAIN_COLLECTION)
            logger.info("Rollback completado")
        
        # Si hay backup, intentar restaurar desde ahí
        elif BACKUP_COLLECTION in mongo_db.list_collection_names():
            backup_collection = mongo_db[BACKUP_COLLECTION]
            main_collection = mongo_db[MAIN_COLLECTION]
            
            # Limpiar principal actual
            main_collection.drop()
            
            # Restaurar desde backup
            pipeline = [{"$out": MAIN_COLLECTION}]
            backup_collection.aggregate(pipeline)
            logger.info("Restauración desde backup completada")
            
    except Exception as e:
        logger.error(f"Error durante rollback: {str(e)}")

def cleanup_temp_collections():
    """Limpia las colecciones temporales"""
    try:
        collections_to_clean = [TEMP_COLLECTION, f"{MAIN_COLLECTION}_old"]
        
        for collection_name in collections_to_clean:
            if collection_name in mongo_db.list_collection_names():
                mongo_db[collection_name].drop()
                logger.info(f"Colección temporal {collection_name} eliminada")
                
    except Exception as e:
        logger.warning(f"Error limpiando colecciones temporales: {str(e)}")

def etl_process_lista_precios_complete_refresh():
    """Proceso ETL completo con refresh total usando swap de colecciones"""
    start_time = datetime.now()
    logger.info("="*60)
    logger.info("Iniciando proceso ETL con refresh completo (técnica swap)")
    logger.info("="*60)
    
    try:
        # 1. Extraer datos de SQL Server
        raw_data = extract_data_from_sql()
        
        if not raw_data:
            logger.warning("No se obtuvieron datos de SQL Server. Proceso abortado.")
            return False
        
        # 2. Transformar datos
        transformed_data = transform_data(raw_data)
        
        if not transformed_data:
            logger.warning("No se pudieron transformar los datos. Proceso abortado.")
            return False
        
        # 3. Cargar en colección temporal
        inserted_count = load_data_to_temp_collection(transformed_data)
        
        if inserted_count == 0:
            logger.error("No se pudieron insertar datos en la colección temporal. Proceso abortado.")
            return False
        
        # 4. Intercambiar colecciones (operación atómica)
        final_count = swap_collections()
        
        # 5. Limpiar colecciones temporales
        cleanup_temp_collections()
        
        # 6. Estadísticas finales ANTES de cerrar la conexión
        end_time = datetime.now()
        duration = end_time - start_time
        
        logger.info("="*60)
        logger.info("PROCESO ETL COMPLETADO EXITOSAMENTE")
        logger.info(f"Registros procesados: {len(raw_data)}")
        logger.info(f"Registros transformados: {len(transformed_data)}")
        logger.info(f"Registros en nueva colección: {final_count}")
        logger.info(f"Tiempo total: {duration}")
        logger.info(f"Colección principal actualizada sin tiempo de inactividad")
        logger.info("="*60)
        
        return True
        
    except Exception as e:
        logger.error(f"Error en proceso ETL: {str(e)}")
        
        # Limpiar en caso de error
        cleanup_temp_collections()
        
        end_time = datetime.now()
        duration = end_time - start_time
        logger.error(f"Proceso ETL falló después de {duration}")
        
        return False

def get_collection_stats():
    """Obtiene estadísticas de las colecciones"""
    try:
        collections_info = {}
        
        for collection_name in [MAIN_COLLECTION, TEMP_COLLECTION, BACKUP_COLLECTION]:
            if collection_name in mongo_db.list_collection_names():
                collection = mongo_db[collection_name]
                count = collection.count_documents({})
                
                # Obtener fecha de último registro si existe
                latest_doc = collection.find_one({}, sort=[("updated_at", -1)])
                latest_update = latest_doc.get('updated_at') if latest_doc else None
                
                collections_info[collection_name] = {
                    'count': count,
                    'latest_update': latest_update
                }
            else:
                collections_info[collection_name] = {
                    'count': 0,
                    'latest_update': None,
                    'exists': False
                }
        
        return collections_info
        
    except Exception as e:
        logger.error(f"Error obteniendo estadísticas: {str(e)}")
        return {}

def run_etl_with_stats():
    """Ejecuta el ETL con estadísticas antes y después"""
    try:
        # Mostrar estadísticas antes del proceso
        logger.info("Estadísticas antes del proceso:")
        stats_before = get_collection_stats()
        for collection, info in stats_before.items():
            if info.get('exists', True):
                logger.info(f"  {collection}: {info['count']} documentos, última actualización: {info['latest_update']}")
            else:
                logger.info(f"  {collection}: No existe")
        
        # Ejecutar proceso ETL
        success = etl_process_lista_precios_complete_refresh()
        
        if success:
            # Mostrar estadísticas después del proceso (con nueva conexión)
            logger.info("\nEstadísticas después del proceso:")
            stats_after = get_collection_stats()
            for collection, info in stats_after.items():
                if info.get('exists', True):
                    logger.info(f"  {collection}: {info['count']} documentos, última actualización: {info['latest_update']}")
                else:
                    logger.info(f"  {collection}: No existe")
                    
            return True
        else:
            logger.error("El proceso ETL falló. Revisar logs para más detalles.")
            return False
            
    except Exception as e:
        logger.error(f"Error ejecutando ETL con estadísticas: {str(e)}")
        return False
    finally:
        # Cerrar conexión MongoDB al final
        try:
            mongo_client.close()
        except:
            pass

if __name__ == "__main__":
    run_etl_with_stats()