import pyodbc
import pymongo
from pymongo import MongoClient
import pandas as pd
from datetime import datetime
import logging

# Configurar logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def connect_sql_server():
    """Conectar a SQL Server"""
    try:
        # Configuración de conexión SQL Server
        server = '192.168.2.16'
        database = 'digalimenta41'
        username = 'Test10'
        password = 'Peru2023'
        
        # Cadena de conexión
        conn_str = (
            f'DRIVER={{ODBC Driver 17 for SQL Server}};'
            f'SERVER={server};'
            f'DATABASE={database};'
            f'UID={username};'
            f'PWD={password};'
            f'TrustServerCertificate=yes;'
        )
        
        conn = pyodbc.connect(conn_str)
        logger.info("Conexión a SQL Server establecida exitosamente")
        return conn
        
    except Exception as e:
        logger.error(f"Error conectando a SQL Server: {e}")
        return None

def connect_mongodb():
    """Conectar a MongoDB"""
    try:
        # Configuración MongoDB
        mongo_host = '192.168.2.49'
        mongo_port = 27020
        mongo_db = 'tradde-mixtos'
        
        # Crear cliente MongoDB
        client = MongoClient(f'mongodb://{mongo_host}:{mongo_port}/')
        db = client[mongo_db]
        
        # Verificar conexión
        client.admin.command('ping')
        logger.info("Conexión a MongoDB establecida exitosamente")
        return db, client
        
    except Exception as e:
        logger.error(f"Error conectando a MongoDB: {e}")
        return None, None

def extract_data_from_sql(connection):
    """Extraer datos de SQL Server"""
    try:
        query = """
        SELECT 
            IDCliente, 
            DescuentoSolesSaldoMes, 
            PorcentajeDescuentoMaximo
        FROM [dbo].[VegaCuotaPuntosSoles]
        """
        
        logger.info("Ejecutando consulta SQL...")
        df = pd.read_sql(query, connection)
        logger.info(f"Se extrajeron {len(df)} registros de SQL Server")
        
        return df
        
    except Exception as e:
        logger.error(f"Error extrayendo datos de SQL Server: {e}")
        return None

def insert_data_to_mongo(db, data, collection_name):
    """Insertar datos en MongoDB"""
    try:
        collection = db[collection_name]
        
        # Convertir DataFrame a lista de diccionarios
        records = data.to_dict('records')
        
        # Agregar metadatos de migración
        for record in records:
            record['_migrated_at'] = datetime.now()
            record['_source'] = 'sql_server_digalimenta41'
        
        # Limpiar colección existente (opcional)
        logger.info(f"Limpiando colección existente: {collection_name}")
        collection.drop()
        
        # Insertar documentos
        logger.info(f"Insertando {len(records)} documentos en MongoDB...")
        result = collection.insert_many(records)
        
        logger.info(f"Se insertaron {len(result.inserted_ids)} documentos exitosamente")
        
        # Crear índice en IDCliente para mejorar consultas
        collection.create_index("IDCliente")
        logger.info("Índice creado en campo IDCliente")
        
        return True
        
    except Exception as e:
        logger.error(f"Error insertando datos en MongoDB: {e}")
        return False

def validate_migration(db, collection_name, original_count):
    """Validar que la migración fue exitosa"""
    try:
        collection = db[collection_name]
        mongo_count = collection.count_documents({})
        
        logger.info(f"Registros en SQL Server: {original_count}")
        logger.info(f"Registros en MongoDB: {mongo_count}")
        
        if mongo_count == original_count:
            logger.info("✅ Migración validada exitosamente")
            return True
        else:
            logger.warning("⚠️  Diferencia en cantidad de registros")
            return False
            
    except Exception as e:
        logger.error(f"Error validando migración: {e}")
        return False

def main():
    """Función principal de migración"""
    logger.info("=== INICIO DE MIGRACIÓN SQL SERVER A MONGODB ===")
    
    # Conectar a SQL Server
    sql_conn = connect_sql_server()
    if sql_conn is None:
        logger.error("No se pudo conectar a SQL Server. Finalizando...")
        return
    
    # Conectar a MongoDB
    mongo_db, mongo_client = connect_mongodb()
    if mongo_db is None:
        logger.error("No se pudo conectar a MongoDB. Finalizando...")
        sql_conn.close()
        return
    
    try:
        # Extraer datos de SQL Server
        data = extract_data_from_sql(sql_conn)
        if data is None or data.empty:
            logger.error("No se pudieron extraer datos o la tabla está vacía")
            return
        
        # Mostrar muestra de datos
        logger.info("Muestra de datos extraídos:")
        logger.info(f"Columnas: {list(data.columns)}")
        logger.info(f"Primeros 3 registros:\n{data.head(3)}")
        
        # Insertar en MongoDB
        collection_name = 'VegaCuotaPuntosSoles'
        success = insert_data_to_mongo(mongo_db, data, collection_name)
        
        if success:
            # Validar migración
            validate_migration(mongo_db, collection_name, len(data))
            logger.info("=== MIGRACIÓN COMPLETADA EXITOSAMENTE ===")
        else:
            logger.error("=== ERROR EN LA MIGRACIÓN ===")
            
    except Exception as e:
        logger.error(f"Error general en la migración: {e}")
    
    finally:
        # Cerrar conexiones
        if sql_conn:
            sql_conn.close()
            logger.info("Conexión SQL Server cerrada")
        if mongo_client:
            mongo_client.close()
            logger.info("Conexión MongoDB cerrada")

if __name__ == "__main__":
    main()

# Función adicional para consultar datos migrados
def query_migrated_data():
    """Función para consultar los datos migrados"""
    try:
        mongo_db, mongo_client = connect_mongodb()
        if mongo_db is not None:
            collection = mongo_db['VegaCuotaPuntosSoles']
            
            # Mostrar estadísticas
            total_docs = collection.count_documents({})
            print(f"Total de documentos: {total_docs}")
            
            # Mostrar algunos ejemplos
            sample_docs = list(collection.find().limit(3))
            print("Ejemplos de documentos:")
            for doc in sample_docs:
                print(doc)
            
            if mongo_client:
                mongo_client.close()
                
    except Exception as e:
        print(f"Error consultando datos: {e}")

# Descomentar la siguiente línea para consultar datos después de la migración
# query_migrated_data()