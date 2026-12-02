# Archivo: Mixtos_cuotasoles.py

import pyodbc
import pymongo
from pymongo import MongoClient
import pandas as pd
from datetime import datetime
import logging

class VegaCuotaPuntosSolesSyncRadar:
    def __init__(self):
        # Configuración SQL Server
        self.server = '192.168.2.16'
        self.database = 'digalimenta41'
        self.username = 'Test10'
        self.password = 'Peru2023'
        
        # Configuración MongoDB
        self.mongo_host = '192.168.2.49'
        self.mongo_port = 27020
        self.mongo_db_name = 'tradde-mixtos'
        self.collection_name = 'VegaCuotaPuntosSoles'
        
        # Logger
        logging.basicConfig(
            level=logging.INFO, 
            format='%(asctime)s - %(levelname)s - %(message)s'
        )
        self.logger = logging.getLogger(__name__)
        
        # Conexiones (se inicializan en métodos)
        self.sql_conn = None
        self.mongo_client = None
        self.mongo_db = None

    def connect_sql_server(self):
        """Conectar a SQL Server"""
        try:
            conn_str = (
                f'DRIVER={{ODBC Driver 17 for SQL Server}};'
                f'SERVER={self.server};'
                f'DATABASE={self.database};'
                f'UID={self.username};'
                f'PWD={self.password};'
                f'TrustServerCertificate=yes;'
            )
            self.sql_conn = pyodbc.connect(conn_str)
            self.logger.info("Conexión a SQL Server establecida exitosamente")
            return True
        except Exception as e:
            self.logger.error(f"Error conectando a SQL Server: {e}")
            return False

    def connect_mongodb(self):
        """Conectar a MongoDB"""
        try:
            self.mongo_client = MongoClient(f'mongodb://{self.mongo_host}:{self.mongo_port}/')
            self.mongo_db = self.mongo_client[self.mongo_db_name]
            self.mongo_client.admin.command('ping')  # test conexión
            self.logger.info("Conexión a MongoDB establecida exitosamente")
            return True
        except Exception as e:
            self.logger.error(f"Error conectando a MongoDB: {e}")
            return False

    def extract_data_from_sql(self):
        """Extraer datos de SQL Server"""
        try:
            query = """
            SELECT 
                IDCliente, 
                DescuentoSolesSaldoMes, 
                PorcentajeDescuentoMaximo
            FROM [dbo].[VegaCuotaPuntosSoles]
            """
            self.logger.info("Ejecutando consulta SQL...")
            df = pd.read_sql(query, self.sql_conn)
            self.logger.info(f"Se extrajeron {len(df)} registros de SQL Server")
            return df
        except Exception as e:
            self.logger.error(f"Error extrayendo datos de SQL Server: {e}")
            return None

    def insert_data_to_mongo(self, data):
        """Insertar datos en MongoDB"""
        try:
            collection = self.mongo_db[self.collection_name]
            records = data.to_dict('records')

            # Agregar metadatos
            for record in records:
                record['_migrated_at'] = datetime.now()
                record['_source'] = 'sql_server_digalimenta41'

            # Limpiar colección anterior
            self.logger.info(f"Limpiando colección existente: {self.collection_name}")
            collection.drop()

            # Insertar documentos
            self.logger.info(f"Insertando {len(records)} documentos en MongoDB...")
            result = collection.insert_many(records)
            self.logger.info(f"Se insertaron {len(result.inserted_ids)} documentos exitosamente")

            # Crear índice
            collection.create_index("IDCliente")
            self.logger.info("Índice creado en campo IDCliente")

            return True
        except Exception as e:
            self.logger.error(f"Error insertando datos en MongoDB: {e}")
            return False

    def validate_migration(self, original_count):
        """Validar que la migración fue exitosa"""
        try:
            collection = self.mongo_db[self.collection_name]
            mongo_count = collection.count_documents({})
            self.logger.info(f"Registros en SQL Server: {original_count}")
            self.logger.info(f"Registros en MongoDB: {mongo_count}")

            if mongo_count == original_count:
                self.logger.info("Migración validada exitosamente")
                return True
            else:
                self.logger.warning("Diferencia en cantidad de registros")
                return False
        except Exception as e:
            self.logger.error(f"Error validando migración: {e}")
            return False

    def ejecutar_sincronizacion(self):
        """Método principal que se integrará al orquestador"""
        self.logger.info("=== INICIO DE SINCRONIZACIÓN VegaCuotaPuntosSoles ===")
        
        if not self.connect_sql_server():
            return
        if not self.connect_mongodb():
            return

        try:
            data = self.extract_data_from_sql()
            if data is None or data.empty:
                self.logger.error("No se pudieron extraer datos o la tabla está vacía")
                return

            success = self.insert_data_to_mongo(data)
            if success:
                self.validate_migration(len(data))
                self.logger.info("=== SINCRONIZACIÓN COMPLETADA EXITOSAMENTE ===")
            else:
                self.logger.error("=== ERROR EN LA SINCRONIZACIÓN ===")
        finally:
            if self.sql_conn:
                self.sql_conn.close()
                self.logger.info("Conexión SQL Server cerrada")
            if self.mongo_client:
                self.mongo_client.close()
                self.logger.info("Conexión MongoDB cerrada")


if __name__ == "__main__":
    sync = VegaCuotaPuntosSolesSyncRadar()
    sync.ejecutar_sincronizacion()
