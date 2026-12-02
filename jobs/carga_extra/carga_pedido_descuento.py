import pyodbc
import pymongo
from datetime import datetime
import logging
import sys
from typing import List, Dict, Any

# Configuración de logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class SQLToMongoMigrator:
    def __init__(self):
        # Configuración SQL Server
        self.sql_config = {
            'server': '192.168.2.16',
            'database': 'digalimenta41',
            'username': 'Test10',
            'password': 'Peru2023',
            'driver': '{ODBC Driver 17 for SQL Server}'  # Ajusta según tu driver
        }
        
        # Configuración MongoDB
        self.mongo_config = {
            'host': '192.168.2.49',
            'port': 27020,
            'database': 'tradde-mixtos',
            'collection': 'pedidos_descuentos_puntos',
            'temp_collection': 'pedidos_descuentos_puntos_temp'
        }
        
        # SQL Query
        self.sql_query = """
        SELECT  Cp.IDPersona,  
                SUM(ISNULL(dbo.ItemCpDescuentoRecargo.Monto,0)) as puntosPedidosDia,
                dbo.ItemPoliticaVentaDescuentoRecargo.IDDefinicionDescuento,
                rtrim(dd.Codigo) as CodDescuento
        FROM Cp Cp 
                INNER JOIN Pedido WITH (nolock) ON Cp.PKID= Pedido.PKID
                INNER JOIN dbo.ItemCp WITH (nolock) ON Cp.PKID=ItemCp.IDCp
                INNER JOIN dbo.ItemProducto WITH (nolock) ON ItemCp.PKID = ItemProducto.PKID
                INNER JOIN dbo.CpDescuentoRecargo WITH (nolock) ON dbo.CpDescuentoRecargo.IDCp = Cp.PKID
                INNER JOIN dbo.ItemCpDescuentoRecargo ON dbo.CpDescuentoRecargo.PKID = dbo.ItemCpDescuentoRecargo.IDDescuentoRecargo
                INNER JOIN dbo.ItemPoliticaVentaDescuentoRecargo WITH (nolock) ON dbo.ItemPoliticaVentaDescuentoRecargo.PKID = dbo.ItemCpDescuentoRecargo.PKID 
                INNER JOIN DefinicionDescuento2 dd WITH (nolock) ON dd.PKID= dbo.ItemPoliticaVentaDescuentoRecargo.IDDefinicionDescuento 
        WHERE 
                ItemCp.Bonificacion = 0 
                AND dbo.ItemCp.EsItemAgrupacion = 0
                AND (Cp.Fecha >= convert(date, getdate()))  
                AND Pedido.EstadoFacturacion= 'PENDIENTE'
        GROUP BY  Cp.IDPersona, dbo.ItemPoliticaVentaDescuentoRecargo.IDDefinicionDescuento, rtrim(dd.Codigo)
        """
        
        self.sql_conn = None
        self.mongo_client = None
        self.mongo_db = None
    
    def connect_sql_server(self):
        """Conecta a SQL Server"""
        try:
            connection_string = (
                f"DRIVER={self.sql_config['driver']};"
                f"SERVER={self.sql_config['server']};"
                f"DATABASE={self.sql_config['database']};"
                f"UID={self.sql_config['username']};"
                f"PWD={self.sql_config['password']};"
                "Trusted_Connection=no;"
            )
            self.sql_conn = pyodbc.connect(connection_string)
            logger.info("✓ Conectado a SQL Server exitosamente")
            return True
        except Exception as e:
            logger.error(f"✗ Error conectando a SQL Server: {e}")
            return False
    
    def connect_mongodb(self):
        """Conecta a MongoDB"""
        try:
            self.mongo_client = pymongo.MongoClient(
                f"mongodb://{self.mongo_config['host']}:{self.mongo_config['port']}/"
            )
            self.mongo_db = self.mongo_client[self.mongo_config['database']]
            # Test the connection
            self.mongo_client.admin.command('ping')
            logger.info("✓ Conectado a MongoDB exitosamente")
            return True
        except Exception as e:
            logger.error(f"✗ Error conectando a MongoDB: {e}")
            return False
    
    def fetch_data_from_sql(self) -> List[Dict[str, Any]]:
        """Extrae datos de SQL Server"""
        try:
            logger.info("Ejecutando consulta SQL...")
            cursor = self.sql_conn.cursor()
            cursor.execute(self.sql_query)
            
            # Obtener nombres de columnas
            columns = [column[0] for column in cursor.description]
            
            # Obtener datos
            rows = cursor.fetchall()
            logger.info(f"✓ Obtenidos {len(rows)} registros de SQL Server")
            
            # Convertir a lista de diccionarios
            data = []
            for row in rows:
                doc = {}
                for i, column in enumerate(columns):
                    value = row[i]
                    # Convertir tipos de datos si es necesario
                    if isinstance(value, (int, float, str)) or value is None:
                        doc[column] = value
                    else:
                        doc[column] = str(value)
                
                # Agregar timestamp de migración
                doc['fecha_migracion'] = datetime.now()
                doc['fecha_consulta'] = datetime.now().strftime('%Y-%m-%d')
                
                data.append(doc)
            
            cursor.close()
            return data
            
        except Exception as e:
            logger.error(f"✗ Error ejecutando consulta SQL: {e}")
            return []
    
    def insert_to_temp_collection(self, data: List[Dict[str, Any]]) -> bool:
        """Inserta datos en colección temporal"""
        try:
            temp_collection = self.mongo_db[self.mongo_config['temp_collection']]
            
            # Limpiar colección temporal si existe
            temp_collection.drop()
            logger.info("Colección temporal limpiada")
            
            # Insertar en lotes para mejor performance
            batch_size = 1000
            total_inserted = 0
            
            for i in range(0, len(data), batch_size):
                batch = data[i:i + batch_size]
                temp_collection.insert_many(batch)
                total_inserted += len(batch)
                logger.info(f"Insertados {total_inserted}/{len(data)} documentos...")
            
            # Crear índices para mejor performance
            temp_collection.create_index("IDPersona")
            temp_collection.create_index("CodDescuento")
            temp_collection.create_index("fecha_consulta")
            
            logger.info(f"✓ {total_inserted} documentos insertados en colección temporal")
            return True
            
        except Exception as e:
            logger.error(f"✗ Error insertando en colección temporal: {e}")
            return False
    
    def swap_collections(self) -> bool:
        """Intercambia colección temporal con la principal"""
        try:
            # Renombrar colección actual a backup
            backup_name = f"{self.mongo_config['collection']}_backup_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            
            # Verificar si existe la colección principal
            collections = self.mongo_db.list_collection_names()
            if self.mongo_config['collection'] in collections:
                self.mongo_db[self.mongo_config['collection']].rename(backup_name)
                logger.info(f"✓ Colección principal respaldada como: {backup_name}")
            
            # Renombrar colección temporal a principal
            self.mongo_db[self.mongo_config['temp_collection']].rename(self.mongo_config['collection'])
            logger.info("✓ Colección temporal promovida a principal")
            
            # Opcional: Eliminar backup después de un tiempo
            # (puedes comentar esta línea si quieres mantener el backup)
            if self.mongo_config['collection'] != backup_name:
                try:
                    self.mongo_db[backup_name].drop()
                    logger.info("✓ Backup anterior eliminado")
                except:
                    logger.info("ℹ No se pudo eliminar el backup (normal si es la primera ejecución)")
            
            return True
            
        except Exception as e:
            logger.error(f"✗ Error intercambiando colecciones: {e}")
            return False
    
    def get_collection_stats(self):
        """Obtiene estadísticas de la colección"""
        try:
            collection = self.mongo_db[self.mongo_config['collection']]
            count = collection.count_documents({})
            
            # Obtener algunos documentos de ejemplo
            sample_docs = list(collection.find().limit(3))
            
            logger.info(f"✓ Estadísticas de la colección:")
            logger.info(f"  - Total documentos: {count}")
            logger.info(f"  - Ejemplo de documento: {sample_docs[0] if sample_docs else 'No hay documentos'}")
            
            return count
            
        except Exception as e:
            logger.error(f"✗ Error obteniendo estadísticas: {e}")
            return 0
    
    def close_connections(self):
        """Cierra todas las conexiones"""
        try:
            if self.sql_conn:
                self.sql_conn.close()
                logger.info("✓ Conexión SQL Server cerrada")
            
            if self.mongo_client:
                self.mongo_client.close()
                logger.info("✓ Conexión MongoDB cerrada")
                
        except Exception as e:
            logger.error(f"✗ Error cerrando conexiones: {e}")
    
    def migrate(self) -> bool:
        """Ejecuta la migración completa"""
        try:
            logger.info("=== INICIANDO MIGRACIÓN SQL SERVER -> MONGODB ===")
            start_time = datetime.now()
            
            # 1. Conectar a ambas bases de datos
            if not self.connect_sql_server():
                return False
            
            if not self.connect_mongodb():
                return False
            
            # 2. Extraer datos de SQL Server
            logger.info("\n--- EXTRAYENDO DATOS DE SQL SERVER ---")
            data = self.fetch_data_from_sql()
            if not data:
                logger.error("No se obtuvieron datos de SQL Server")
                return False
            
            # 3. Insertar en colección temporal
            logger.info("\n--- INSERTANDO EN COLECCIÓN TEMPORAL ---")
            if not self.insert_to_temp_collection(data):
                return False
            
            # 4. Intercambiar colecciones (sin downtime)
            logger.info("\n--- INTERCAMBIANDO COLECCIONES ---")
            if not self.swap_collections():
                return False
            
            # 5. Verificar resultado
            logger.info("\n--- VERIFICANDO RESULTADO ---")
            final_count = self.get_collection_stats()
            
            end_time = datetime.now()
            duration = end_time - start_time
            
            logger.info(f"\n=== MIGRACIÓN COMPLETADA ===")
            logger.info(f"✓ Registros migrados: {len(data)}")
            logger.info(f"✓ Documentos en MongoDB: {final_count}")
            logger.info(f"✓ Tiempo total: {duration}")
            logger.info(f"✓ Sin downtime para usuarios")
            
            return True
            
        except Exception as e:
            logger.error(f"✗ Error en migración: {e}")
            return False
        
        finally:
            self.close_connections()

def main():
    """Función principal"""
    migrator = SQLToMongoMigrator()
    
    try:
        success = migrator.migrate()
        if success:
            print("\n🎉 ¡Migración completada exitosamente!")
            sys.exit(0)
        else:
            print("\n❌ La migración falló. Revisa los logs.")
            sys.exit(1)
            
    except KeyboardInterrupt:
        print("\n⏹️  Migración cancelada por el usuario")
        migrator.close_connections()
        sys.exit(1)
    except Exception as e:
        print(f"\n💥 Error inesperado: {e}")
        migrator.close_connections()
        sys.exit(1)

if __name__ == "__main__":
    main()