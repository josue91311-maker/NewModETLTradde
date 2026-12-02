import pyodbc
import pymongo
from datetime import datetime
from zoneinfo import ZoneInfo  # Disponible desde Python 3.9
import time

class DistritoSyncRadar:
    def __init__(self):
        # Conexión SQL Server
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.main_collection = self.mongo_db['Distrito']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            SELECT 0 as IdAuditoria 
           
            """
            
            cursor.execute(query)
            ids = [row[0] for row in cursor.fetchall()]
            
            cursor.close()
            conn.close()
            
            return ids
            
        except Exception as e:
            print(f"Error obteniendo IDs de auditoría: {e}")
            return []
    
    def obtener_datos_clientes(self):
        """Obtiene los datos de clientes modificados"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
        
            SELECT d.PKID as ID_Vega, d.IDProvincia as IDProvincia, rtrim(d.Descripcion) as Descripcion,
              rtrim(d.Ubigeo) as Ubigeo FROM Distrito d
            """
            
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            results = []
            
            for row in cursor.fetchall():
                row_dict = dict(zip(columns, row))
                results.append(row_dict)
            
            cursor.close()
            conn.close()
            
            return results
            
        except Exception as e:
            print(f"Error obteniendo datos de clientes: {e}")
            return []
    
    def convertir_documento_mongo(self, row):
        """Convierte una fila SQL a formato MongoDB"""
        doc = {}
        timestamp = datetime.utcnow()
        
        # Campos enteros
        campos_int = ['ID_Vega', 'IDProvincia']
        
        # Campos booleanos
        campos_bool = ['']
        
        # Campos de fecha
        campos_fecha = ['']
        
        # Campos string
        campos_string = ['Descripcion', 'Ubigeo']
        
        for key, value in row.items():
            if value is None:
                doc[key] = None if key in campos_string else 0 if key in campos_int else False
            elif key in campos_int:
                doc[key] = int(value) if value is not None else 0
            elif key in campos_bool:
                doc[key] = bool(value) if value is not None else False
            elif key in campos_fecha:
                doc[key] = value if value is not None else None
            elif key in campos_string:
                doc[key] = str(value).strip() if value is not None else ""
            else:
                doc[key] = value
        
        doc['migration_timestamp'] = timestamp
        return doc
    
    def sincronizar_mongo(self, datos):
        """Sincroniza datos con MongoDB usando upsert"""
        insertados = 0
        actualizados = 0
        
        try:
            for row in datos:
                doc = self.convertir_documento_mongo(row)
                pkid = doc['ID_Vega']
                
                # Verificar si existe
                existe = self.main_collection.find_one({'ID_Vega': pkid})
                
                if existe:
                    # Actualizar
                    self.main_collection.replace_one({'ID_Vega': pkid}, doc)
                    actualizados += 1
                else:
                    # Insertar
                    self.main_collection.insert_one(doc)
                    insertados += 1
                    
        except Exception as e:
            print(f"Error sincronizando con MongoDB: {e}")
        
        return insertados, actualizados
    
    def registrar_auditoria(self, ids_auditoria):
        """Registra los IDs procesados en la tabla de auditoría"""
        try:
            if not ids_auditoria:
                return
                
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            for id_audit in ids_auditoria:
                query = """
                INSERT INTO Auditoria_actualizacionRadar (IdAuditoria, VistaAuditada, procesado)
                VALUES (?, 'Sin auditoria', 1)
                """
                cursor.execute(query, id_audit)
            
            conn.commit()
            cursor.close()
            conn.close()
            
            print(f"Registrados {len(ids_auditoria)} IDs en auditoría")
            
        except Exception as e:
            print(f"Error registrando auditoría: {e}")
    
    def ejecutar_sincronizacion(self):
        """Ejecuta el proceso completo de sincronización"""
        inicio = time.time()
        print(f"Iniciando sincronización: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de Distrito obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de Distrito para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN ===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")

class ProvinciaSyncRadar:
    def __init__(self):
        # Conexión SQL Server
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.main_collection = self.mongo_db['Provincia']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            SELECT 0 as IdAuditoria 
           
            """
            
            cursor.execute(query)
            ids = [row[0] for row in cursor.fetchall()]
            
            cursor.close()
            conn.close()
            
            return ids
            
        except Exception as e:
            print(f"Error obteniendo IDs de auditoría: {e}")
            return []
    
    def obtener_datos_clientes(self):
        """Obtiene los datos de clientes modificados"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
        
            SELECT p1.PKID as ID_Vega, p1.IDDepartamento as IDDepartamento, rtrim(p1.Descripcion) as Descripcion
            , rtrim(p1.Ubigeo) as Ubigeo 
                              FROM Provincia p1
            """
            
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            results = []
            
            for row in cursor.fetchall():
                row_dict = dict(zip(columns, row))
                results.append(row_dict)
            
            cursor.close()
            conn.close()
            
            return results
            
        except Exception as e:
            print(f"Error obteniendo datos de clientes: {e}")
            return []
    
    def convertir_documento_mongo(self, row):
        """Convierte una fila SQL a formato MongoDB"""
        doc = {}
        timestamp = datetime.utcnow()
        
        # Campos enteros
        campos_int = ['ID_Vega', 'IDDepartamento']
        
        # Campos booleanos
        campos_bool = ['']
        
        # Campos de fecha
        campos_fecha = ['']
        
        # Campos string
        campos_string = ['Descripcion', 'Ubigeo']
        
        for key, value in row.items():
            if value is None:
                doc[key] = None if key in campos_string else 0 if key in campos_int else False
            elif key in campos_int:
                doc[key] = int(value) if value is not None else 0
            elif key in campos_bool:
                doc[key] = bool(value) if value is not None else False
            elif key in campos_fecha:
                doc[key] = value if value is not None else None
            elif key in campos_string:
                doc[key] = str(value).strip() if value is not None else ""
            else:
                doc[key] = value
        
        doc['migration_timestamp'] = timestamp
        return doc
    
    def sincronizar_mongo(self, datos):
        """Sincroniza datos con MongoDB usando upsert"""
        insertados = 0
        actualizados = 0
        
        try:
            for row in datos:
                doc = self.convertir_documento_mongo(row)
                pkid = doc['ID_Vega']
                
                # Verificar si existe
                existe = self.main_collection.find_one({'ID_Vega': pkid})
                
                if existe:
                    # Actualizar
                    self.main_collection.replace_one({'ID_Vega': pkid}, doc)
                    actualizados += 1
                else:
                    # Insertar
                    self.main_collection.insert_one(doc)
                    insertados += 1
                    
        except Exception as e:
            print(f"Error sincronizando con MongoDB: {e}")
        
        return insertados, actualizados
    
    def registrar_auditoria(self, ids_auditoria):
        """Registra los IDs procesados en la tabla de auditoría"""
        try:
            if not ids_auditoria:
                return
                
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            for id_audit in ids_auditoria:
                query = """
                INSERT INTO Auditoria_actualizacionRadar (IdAuditoria, VistaAuditada, procesado)
                VALUES (?, 'Sin auditoria', 1)
                """
                cursor.execute(query, id_audit)
            
            conn.commit()
            cursor.close()
            conn.close()
            
            print(f"Registrados {len(ids_auditoria)} IDs en auditoría")
            
        except Exception as e:
            print(f"Error registrando auditoría: {e}")
    
    def ejecutar_sincronizacion(self):
        """Ejecuta el proceso completo de sincronización"""
        inicio = time.time()
        print(f"Iniciando sincronización: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de Distrito obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de Distrito para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN ===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")

class DepartamentoSyncRadar:
    def __init__(self):
        # Conexión SQL Server
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.main_collection = self.mongo_db['Departamento']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            SELECT 0 as IdAuditoria 
           
            """
            
            cursor.execute(query)
            ids = [row[0] for row in cursor.fetchall()]
            
            cursor.close()
            conn.close()
            
            return ids
            
        except Exception as e:
            print(f"Error obteniendo IDs de auditoría: {e}")
            return []
    
    def obtener_datos_clientes(self):
        """Obtiene los datos de clientes modificados"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
        
          SELECT PKID as ID_Vega, RTRIM(Descripcion) AS Descripcion, RTRIM(Ubigeo) AS Ubigeo FROM Departamento
            """
            
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            results = []
            
            for row in cursor.fetchall():
                row_dict = dict(zip(columns, row))
                results.append(row_dict)
            
            cursor.close()
            conn.close()
            
            return results
            
        except Exception as e:
            print(f"Error obteniendo datos de clientes: {e}")
            return []
    
    def convertir_documento_mongo(self, row):
        """Convierte una fila SQL a formato MongoDB"""
        doc = {}
        timestamp = datetime.now(ZoneInfo("America/Lima"))
        
        # Campos enteros
        campos_int = ['ID_Vega']
        
        # Campos booleanos
        campos_bool = ['']
        
        # Campos de fecha
        campos_fecha = ['']
        
        # Campos string
        campos_string = ['Descripcion', 'Ubigeo']
        
        for key, value in row.items():
            if value is None:
                doc[key] = None if key in campos_string else 0 if key in campos_int else False
            elif key in campos_int:
                doc[key] = int(value) if value is not None else 0
            elif key in campos_bool:
                doc[key] = bool(value) if value is not None else False
            elif key in campos_fecha:
                doc[key] = value if value is not None else None
            elif key in campos_string:
                doc[key] = str(value).strip() if value is not None else ""
            else:
                doc[key] = value
        
        doc['migration_timestamp'] = timestamp
        return doc
    
    def sincronizar_mongo(self, datos):
        """Sincroniza datos con MongoDB usando upsert"""
        insertados = 0
        actualizados = 0
        
        try:
            for row in datos:
                doc = self.convertir_documento_mongo(row)
                pkid = doc['ID_Vega']
                
                # Verificar si existe
                existe = self.main_collection.find_one({'ID_Vega': pkid})
                
                if existe:
                    # Actualizar
                    self.main_collection.replace_one({'ID_Vega': pkid}, doc)
                    actualizados += 1
                else:
                    # Insertar
                    self.main_collection.insert_one(doc)
                    insertados += 1
                    
        except Exception as e:
            print(f"Error sincronizando con MongoDB: {e}")
        
        return insertados, actualizados
    
    def registrar_auditoria(self, ids_auditoria):
        """Registra los IDs procesados en la tabla de auditoría"""
        try:
            if not ids_auditoria:
                return
                
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            for id_audit in ids_auditoria:
                query = """
                INSERT INTO Auditoria_actualizacionRadar (IdAuditoria, VistaAuditada, procesado)
                VALUES (?, 'Sin auditoria', 1)
                """
                cursor.execute(query, id_audit)
            
            conn.commit()
            cursor.close()
            conn.close()
            
            print(f"Registrados {len(ids_auditoria)} IDs en auditoría")
            
        except Exception as e:
            print(f"Error registrando auditoría: {e}")
    
    def ejecutar_sincronizacion(self):
        """Ejecuta el proceso completo de sincronización"""
        inicio = time.time()
        print(f"Iniciando sincronización: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de Distrito obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de Distrito para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN DEPARTAMENTO===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")

class TipoTerceroSyncRadar:
    def __init__(self):
        # Conexión SQL Server
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.main_collection = self.mongo_db['TipoTercero']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            SELECT 0 as IdAuditoria 
           
            """
            
            cursor.execute(query)
            ids = [row[0] for row in cursor.fetchall()]
            
            cursor.close()
            conn.close()
            
            return ids
            
        except Exception as e:
            print(f"Error obteniendo IDs de auditoría: {e}")
            return []
    
    def obtener_datos_clientes(self):
        """Obtiene los datos de clientes modificados"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
        
         SELECT PKID AS ID_Vega, RTRIM(Codigo) AS Codigo, RTRIM(Descripcion) AS Descripcion FROM TipoTercero
            """
            
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            results = []
            
            for row in cursor.fetchall():
                row_dict = dict(zip(columns, row))
                results.append(row_dict)
            
            cursor.close()
            conn.close()
            
            return results
            
        except Exception as e:
            print(f"Error obteniendo datos de clientes: {e}")
            return []
    
    def convertir_documento_mongo(self, row):
        """Convierte una fila SQL a formato MongoDB"""
        doc = {}
        timestamp = datetime.now(ZoneInfo("America/Lima"))
        
        # Campos enteros
        campos_int = ['ID_Vega']
        
        # Campos booleanos
        campos_bool = ['']
        
        # Campos de fecha
        campos_fecha = ['']
        
        # Campos string
        campos_string = ['Codigo', 'Descripcion']
        
        for key, value in row.items():
            if value is None:
                doc[key] = None if key in campos_string else 0 if key in campos_int else False
            elif key in campos_int:
                doc[key] = int(value) if value is not None else 0
            elif key in campos_bool:
                doc[key] = bool(value) if value is not None else False
            elif key in campos_fecha:
                doc[key] = value if value is not None else None
            elif key in campos_string:
                doc[key] = str(value).strip() if value is not None else ""
            else:
                doc[key] = value
        
        doc['migration_timestamp'] = timestamp
        return doc
    
    def sincronizar_mongo(self, datos):
        """Sincroniza datos con MongoDB usando upsert"""
        insertados = 0
        actualizados = 0
        
        try:
            for row in datos:
                doc = self.convertir_documento_mongo(row)
                pkid = doc['ID_Vega']
                
                # Verificar si existe
                existe = self.main_collection.find_one({'ID_Vega': pkid})
                
                if existe:
                    # Actualizar
                    self.main_collection.replace_one({'ID_Vega': pkid}, doc)
                    actualizados += 1
                else:
                    # Insertar
                    self.main_collection.insert_one(doc)
                    insertados += 1
                    
        except Exception as e:
            print(f"Error sincronizando con MongoDB: {e}")
        
        return insertados, actualizados
    
    def registrar_auditoria(self, ids_auditoria):
        """Registra los IDs procesados en la tabla de auditoría"""
        try:
            if not ids_auditoria:
                return
                
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            for id_audit in ids_auditoria:
                query = """
                INSERT INTO Auditoria_actualizacionRadar (IdAuditoria, VistaAuditada, procesado)
                VALUES (?, 'Sin auditoria', 1)
                """
                cursor.execute(query, id_audit)
            
            conn.commit()
            cursor.close()
            conn.close()
            
            print(f"Registrados {len(ids_auditoria)} IDs en auditoría")
            
        except Exception as e:
            print(f"Error registrando auditoría: {e}")
    
    def ejecutar_sincronizacion(self):
        """Ejecuta el proceso completo de sincronización"""
        inicio = time.time()
        print(f"Iniciando sincronización: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de TipoTercero obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de Distrito para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN TipoTercero===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")

class TipoDocIdentidadSyncRadar:
    def __init__(self):
        # Conexión SQL Server
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.main_collection = self.mongo_db['TipoDocIdentidad']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            SELECT 0 as IdAuditoria 
           
            """
            
            cursor.execute(query)
            ids = [row[0] for row in cursor.fetchall()]
            
            cursor.close()
            conn.close()
            
            return ids
            
        except Exception as e:
            print(f"Error obteniendo IDs de auditoría: {e}")
            return []
    
    def obtener_datos_clientes(self):
        """Obtiene los datos de clientes modificados"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
        
        SELECT PKID as ID_Vega, RTRIM(Codigo) AS Codigo, RTRIM(Descripcion) AS Descripcion, Longitud, Abreviacion FROM TipoDocIdentidad
            """
            
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            results = []
            
            for row in cursor.fetchall():
                row_dict = dict(zip(columns, row))
                results.append(row_dict)
            
            cursor.close()
            conn.close()
            
            return results
            
        except Exception as e:
            print(f"Error obteniendo datos de clientes: {e}")
            return []
    
    def convertir_documento_mongo(self, row):
        """Convierte una fila SQL a formato MongoDB"""
        doc = {}
        timestamp = datetime.now(ZoneInfo("America/Lima"))
        
        # Campos enteros
        campos_int = ['ID_Vega','Longitud']
        
        # Campos booleanos
        campos_bool = ['']
        
        # Campos de fecha
        campos_fecha = ['']
        
        # Campos string
        campos_string = ['Codigo', 'Descripcion','Abreviacion']
        
        for key, value in row.items():
            if value is None:
                doc[key] = None if key in campos_string else 0 if key in campos_int else False
            elif key in campos_int:
                doc[key] = int(value) if value is not None else 0
            elif key in campos_bool:
                doc[key] = bool(value) if value is not None else False
            elif key in campos_fecha:
                doc[key] = value if value is not None else None
            elif key in campos_string:
                doc[key] = str(value).strip() if value is not None else ""
            else:
                doc[key] = value
        
        doc['migration_timestamp'] = timestamp
        return doc
    
    def sincronizar_mongo(self, datos):
        """Sincroniza datos con MongoDB usando upsert"""
        insertados = 0
        actualizados = 0
        
        try:
            for row in datos:
                doc = self.convertir_documento_mongo(row)
                pkid = doc['ID_Vega']
                
                # Verificar si existe
                existe = self.main_collection.find_one({'ID_Vega': pkid})
                
                if existe:
                    # Actualizar
                    self.main_collection.replace_one({'ID_Vega': pkid}, doc)
                    actualizados += 1
                else:
                    # Insertar
                    self.main_collection.insert_one(doc)
                    insertados += 1
                    
        except Exception as e:
            print(f"Error sincronizando con MongoDB: {e}")
        
        return insertados, actualizados
    
    def registrar_auditoria(self, ids_auditoria):
        """Registra los IDs procesados en la tabla de auditoría"""
        try:
            if not ids_auditoria:
                return
                
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            for id_audit in ids_auditoria:
                query = """
                INSERT INTO Auditoria_actualizacionRadar (IdAuditoria, VistaAuditada, procesado)
                VALUES (?, 'Sin auditoria', 1)
                """
                cursor.execute(query, id_audit)
            
            conn.commit()
            cursor.close()
            conn.close()
            
            print(f"Registrados {len(ids_auditoria)} IDs en auditoría")
            
        except Exception as e:
            print(f"Error registrando auditoría: {e}")
    
    def ejecutar_sincronizacion(self):
        """Ejecuta el proceso completo de sincronización"""
        inicio = time.time()
        print(f"Iniciando sincronización: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de TipoDocIdentidad obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de TipoDocIdentidad para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN TipoDocIdentidad===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")

class ZonaSyncRadar:
    def __init__(self):
        # Conexión SQL Server
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.main_collection = self.mongo_db['Zona']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            
    SELECT IdAuditoria 
            FROM AuditoriaCambiosRadar_direccionpersona 
            WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
            AND TABLA IN ('Zona')
            AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
             and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1
             and VistaAuditada='Tiendas_Zona_Clientes')
           
            """
            
            cursor.execute(query)
            ids = [row[0] for row in cursor.fetchall()]
            
            cursor.close()
            conn.close()
            
            return ids
            
        except Exception as e:
            print(f"Error obteniendo IDs de auditoría: {e}")
            return []
    
    def obtener_datos_clientes(self):
        """Obtiene los datos de clientes modificados"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
        
   	with auditoriaradar as (	 
    SELECT distinct ClavePrimaria as IDzona  
            FROM AuditoriaCambiosRadar_direccionpersona 
            WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
            AND TABLA IN ('Zona')
            AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
             and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1
             and VistaAuditada='Tiendas_Zona_Clientes')
			 )

SELECT PKID as ID_Vega, IDZonaPadre  as IDZonaPadre, Descripcion as 
Descripcion, Codigo, Activo, Nivel, SubZonas, CodigoPostal, Venta, Reparto, GestionaRecargos, PorcentajeRecargo, Cobranza FROM Zona
z inner join auditoriaradar a on a.IDzona=z.pkid
            """
            
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            results = []
            
            for row in cursor.fetchall():
                row_dict = dict(zip(columns, row))
                results.append(row_dict)
            
            cursor.close()
            conn.close()
            
            return results
            
        except Exception as e:
            print(f"Error obteniendo datos de clientes: {e}")
            return []
    
    def convertir_documento_mongo(self, row):
        """Convierte una fila SQL a formato MongoDB"""
        from decimal import Decimal
    
        doc = {}
        timestamp = datetime.now(ZoneInfo("America/Lima"))
    
        # Campos enteros
        campos_int = ['ID_Vega', 'IDZonaPadre', 'Nivel']
        
        # Campos booleanos
        campos_bool = ['Activo', 'Cobranza', 'Reparto','SubZonas','Venta']
        
        # Campos de fecha
        campos_fecha = ['']

        # Campos double/float
        campos_double = ['PorcentajeRecargo']
        
        
        # Campos string
        campos_string = ['Codigo', 'CodigoPostal', 'Descripcion',
                        'GestionaRecargos']
        
        for key, value in row.items():
            if value is None:
                if key in campos_string:
                    doc[key] = ""
                elif key in campos_int:
                    doc[key] = 0
                elif key in campos_double:
                    doc[key] = 0.0
                else:
                    doc[key] = False
            elif key in campos_int:
                doc[key] = int(value) if value is not None else 0
            elif key in campos_bool:
                doc[key] = bool(value) if value is not None else False
            elif key in campos_fecha:
                doc[key] = value if value is not None else None
            elif key in campos_double:
                # Manejar valores Decimal de SQL Server
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = float(value) if value is not None else 0.0
            elif key in campos_string:
                doc[key] = str(value).strip() if value is not None else ""
            else:
                # Manejar cualquier otro Decimal que pueda aparecer
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = value
    
        doc['migration_timestamp'] = timestamp
        return doc
    
    def sincronizar_mongo(self, datos):
        """Sincroniza datos con MongoDB usando upsert"""
        insertados = 0
        actualizados = 0
        
        try:
            for row in datos:
                doc = self.convertir_documento_mongo(row)
                pkid = doc['ID_Vega']
                
                # Verificar si existe
                existe = self.main_collection.find_one({'ID_Vega': pkid})
                
                if existe:
                    # Actualizar
                    self.main_collection.replace_one({'ID_Vega': pkid}, doc)
                    actualizados += 1
                else:
                    # Insertar
                    self.main_collection.insert_one(doc)
                    insertados += 1
                    
        except Exception as e:
            print(f"Error sincronizando con MongoDB: {e}")
        
        return insertados, actualizados
    
    def registrar_auditoria(self, ids_auditoria):
        """Registra los IDs procesados en la tabla de auditoría"""
        try:
            if not ids_auditoria:
                return
                
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            for id_audit in ids_auditoria:
                query = """
                INSERT INTO Auditoria_actualizacionRadar (IdAuditoria, VistaAuditada, procesado)
                VALUES (?, 'Tiendas_Zona_Clientes', 1)
                """
                cursor.execute(query, id_audit)
            
            conn.commit()
            cursor.close()
            conn.close()
            
            print(f"Registrados {len(ids_auditoria)} IDs en auditoría")
            
        except Exception as e:
            print(f"Error registrando auditoría: {e}")
    
    def ejecutar_sincronizacion(self):
        """Ejecuta el proceso completo de sincronización"""
        inicio = time.time()
        print(f"Iniciando sincronización: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de Zona obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de Zona para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN Zona===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")


class DireccionClienteSyncRadar:
    def __init__(self):
        # Conexión SQL Server
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.main_collection = self.mongo_db['Direccion_cliente']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual Direccion_cliente"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            
            SELECT IdAuditoria 
            FROM AuditoriaCambiosRadar 
            WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
            AND TABLA IN ('DireccionCliente')
            AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
             and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1
             and VistaAuditada='Tiendas_Clientes_DireccionCliente')
           
            """
            
            cursor.execute(query)
            ids = [row[0] for row in cursor.fetchall()]
            
            cursor.close()
            conn.close()
            
            return ids
            
        except Exception as e:
            print(f"Error obteniendo IDs de auditoría: {e}")
            return []
    
    def obtener_datos_clientes(self):
        """Obtiene los datos de clientes modificados"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
          WITH auditoriaradar AS (
                SELECT DISTINCT ClavePrimaria AS iddireccioncliente 
                FROM AuditoriaCambiosRadar 
                WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
                AND TABLA IN ('DireccionCliente')
                AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
                 and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1 
                 and VistaAuditada='Tiendas_Clientes_DireccionCliente')
            )


			   SELECT 
        d.IDZonaReparto AS IDZonaReparto, D.Longitud, D.Latitud, D.IDFormatoDireccion, D.Nro, D.Manzana, D.Lote, D.Cuadra, 
        D.Km, D.Interior, D.Referencia, D.IDTipoVia, D.IDTipoInterior, D.IDTipoVivienda, D.IDTipoUrbanizacion, D.IDVia, 
        D.IDVivienda, D.IDUrbanizacion, rtrim(D.Codigo) as Codigo, D.PKID as ID_Vega
    FROM 
        DireccionCliente D
		inner join auditoriaradar aaa on aaa.iddireccioncliente=d.PKID
    ORDER BY D.PKID
            """
            
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            results = []
            
            for row in cursor.fetchall():
                row_dict = dict(zip(columns, row))
                results.append(row_dict)
            
            cursor.close()
            conn.close()
            
            return results
            
        except Exception as e:
            print(f"Error obteniendo datos de clientes: {e}")
            return []
    
    def convertir_documento_mongo(self, row):
        """Convierte una fila SQL a formato MongoDB"""
        from decimal import Decimal
    
        doc = {}
        timestamp = datetime.now(ZoneInfo("America/Lima"))
    
        # Campos enteros
        campos_int = ['IDZonaReparto', 'IDTipoVia', 'IDTipoInterior','IDTipoVivienda','ID_Vega']
        
        # Campos booleanos
        campos_bool = ['']
        
        # Campos de fecha
        campos_fecha = ['']

        # Campos double/float
        campos_double = ['Longitud','Latitud','IDFormatoDireccion','Km','IDVia','IDVivienda','IDUrbanizacion']
        
        
        # Campos string
        campos_string = ['Nro', 'Manzana', 'Lote','Cuadra','Interior','Referencia','Codigo']
        
        for key, value in row.items():
            if value is None:
                if key in campos_string:
                    doc[key] = ""
                elif key in campos_int:
                    doc[key] = 0
                elif key in campos_double:
                    doc[key] = 0.0
                else:
                    doc[key] = False
            elif key in campos_int:
                doc[key] = int(value) if value is not None else 0
            elif key in campos_bool:
                doc[key] = bool(value) if value is not None else False
            elif key in campos_fecha:
                doc[key] = value if value is not None else None
            elif key in campos_double:
                # Manejar valores Decimal de SQL Server
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = float(value) if value is not None else 0.0
            elif key in campos_string:
                doc[key] = str(value).strip() if value is not None else ""
            else:
                # Manejar cualquier otro Decimal que pueda aparecer
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = value
    
        doc['migration_timestamp'] = timestamp
        return doc
    
    def sincronizar_mongo(self, datos):
        """Sincroniza datos con MongoDB usando upsert"""
        insertados = 0
        actualizados = 0
        
        try:
            for row in datos:
                doc = self.convertir_documento_mongo(row)
                pkid = doc['ID_Vega']
                
                # Verificar si existe
                existe = self.main_collection.find_one({'ID_Vega': pkid})
                
                if existe:
                    # Actualizar
                    self.main_collection.replace_one({'ID_Vega': pkid}, doc)
                    actualizados += 1
                else:
                    # Insertar
                    self.main_collection.insert_one(doc)
                    insertados += 1
                    
        except Exception as e:
            print(f"Error sincronizando con MongoDB: {e}")
        
        return insertados, actualizados
    
    def registrar_auditoria(self, ids_auditoria):
        """Registra los IDs procesados en la tabla de auditoría"""
        try:
            if not ids_auditoria:
                return
                
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            for id_audit in ids_auditoria:
                query = """
                INSERT INTO Auditoria_actualizacionRadar (IdAuditoria, VistaAuditada, procesado)
                VALUES (?, 'Tiendas_Clientes_DireccionCliente', 1)
                """
                cursor.execute(query, id_audit)
            
            conn.commit()
            cursor.close()
            conn.close()
            
            print(f"Registrados {len(ids_auditoria)} IDs en auditoría")
            
        except Exception as e:
            print(f"Error registrando auditoría: {e}")
    
    def ejecutar_sincronizacion(self):
        """Ejecuta el proceso completo de sincronización DireccionCliente"""
        inicio = time.time()
        print(f"Iniciando sincronización: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar DireccionCliente")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de DireccionCliente obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de DireccionCliente para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN DireccionCliente===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")
    
class MasterPersonaSyncRadar:
    def __init__(self):
        # Conexión SQL Server
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.main_collection = self.mongo_db['master_persona']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual master_persona"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            
          
	  SELECT IdAuditoria 
            FROM AuditoriaCambiosRadar 
            WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
            AND TABLA IN ('Cliente','Persona')
            AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
             and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1
             and VistaAuditada='Tiendas_Clientes_MasterPersona')
           
            """
            
            cursor.execute(query)
            ids = [row[0] for row in cursor.fetchall()]
            
            cursor.close()
            conn.close()
            
            return ids
            
        except Exception as e:
            print(f"Error obteniendo IDs de auditoría: {e}")
            return []
    
    def obtener_datos_clientes(self):
        """Obtiene los datos de clientes modificados"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
          WITH auditoriaradar AS (
                SELECT DISTINCT ClavePrimaria AS idCliente
                FROM AuditoriaCambiosRadar 
                WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
                AND TABLA IN ('Cliente','Persona')
                AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
                 and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1 
                 and VistaAuditada='Tiendas_Clientes_MasterPersona')
            )
			   SELECT  
        p.IDTipoTercero as IDTipoTercero, 
        p.IDTipoDocIdentidad AS IDTipoDocIdentidad, 
        RTRIM(P.Email) AS Email, 
        RTRIM(P.Web) AS Web, 
        RTRIM(P.Observacion) AS Observacion,
        RTRIM(P.DocIdentidad) AS DocIdentidad, 
        RTRIM(P.Codigo) AS Codigo, 
        RTRIM(P.Nombre) AS Nombre,
        RTRIM(P.ApellidoPaterno) AS ApellidoPaterno, 
        RTRIM(P.ApellidoMaterno) AS ApellidoMaterno, 
        RTRIM(P.PrimerNombre) AS PrimerNombre,
        RTRIM(P.SegundoNombre) AS SegundoNombre, 
        P.Descriptivo, 
        P.Activo, 
        P.Extranjero, 
        P.CuentaBancaria, 
        P.FechaAniversario,
        P.FechaCumpleaños, 
        p.IDDireccionPrincipal AS IDDireccionPrincipal, 
        P.ExceptuadoDePercepcion,
        P.PKID as ID_Vega
    FROM 
        Persona P 
        INNER JOIN cliente c on p.PKID=c.PKID
		inner join auditoriaradar aaa on aaa.idCliente=c.pkid
    ORDER BY P.PKID
            """
            
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            results = []
            
            for row in cursor.fetchall():
                row_dict = dict(zip(columns, row))
                results.append(row_dict)
            
            cursor.close()
            conn.close()
            
            return results
            
        except Exception as e:
            print(f"Error obteniendo datos de clientes: {e}")
            return []
    
    def convertir_documento_mongo(self, row):
        """Convierte una fila SQL a formato MongoDB"""
        from decimal import Decimal
    
        doc = {}
        timestamp = datetime.now(ZoneInfo("America/Lima"))
    
        # Campos enteros
        campos_int = ['IDTipoTercero', 'IDTipoDocIdentidad', 'IDDireccionPrincipal','ID_Vega']
        
        # Campos booleanos
        campos_bool = ['Descriptivo','Activo','Extranjero','ExceptuadoDePercepcion']
        
        # Campos de fecha
        campos_fecha = ['']

        # Campos double/float
        campos_double = ['']
        
        
        # Campos string
        campos_string = ['Email', 'Web', 'Observacion','DocIdentidad','Codigo','Nombre','ApellidoPaterno','ApellidoMaterno','SegundoNombre',
                         'CuentaBancaria','FechaAniversario','FechaCumpleaños']
        
        for key, value in row.items():
            if value is None:
                if key in campos_string:
                    doc[key] = ""
                elif key in campos_int:
                    doc[key] = 0
                elif key in campos_double:
                    doc[key] = 0.0
                else:
                    doc[key] = False
            elif key in campos_int:
                doc[key] = int(value) if value is not None else 0
            elif key in campos_bool:
                doc[key] = bool(value) if value is not None else False
            elif key in campos_fecha:
                doc[key] = value if value is not None else None
            elif key in campos_double:
                # Manejar valores Decimal de SQL Server
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = float(value) if value is not None else 0.0
            elif key in campos_string:
                doc[key] = str(value).strip() if value is not None else ""
            else:
                # Manejar cualquier otro Decimal que pueda aparecer
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = value
    
        doc['migration_timestamp'] = timestamp
        return doc
    
    def sincronizar_mongo(self, datos):
        """Sincroniza datos con MongoDB usando upsert"""
        insertados = 0
        actualizados = 0
        
        try:
            for row in datos:
                doc = self.convertir_documento_mongo(row)
                pkid = doc['ID_Vega']
                
                # Verificar si existe
                existe = self.main_collection.find_one({'ID_Vega': pkid})
                
                if existe:
                    # Actualizar
                    self.main_collection.replace_one({'ID_Vega': pkid}, doc)
                    actualizados += 1
                else:
                    # Insertar
                    self.main_collection.insert_one(doc)
                    insertados += 1
                    
        except Exception as e:
            print(f"Error sincronizando con MongoDB: {e}")
        
        return insertados, actualizados
    
    def registrar_auditoria(self, ids_auditoria):
        """Registra los IDs procesados en la tabla de auditoría"""
        try:
            if not ids_auditoria:
                return
                
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            for id_audit in ids_auditoria:
                query = """
                INSERT INTO Auditoria_actualizacionRadar (IdAuditoria, VistaAuditada, procesado)
                VALUES (?, 'Tiendas_Clientes_MasterPersona', 1)
                """
                cursor.execute(query, id_audit)
            
            conn.commit()
            cursor.close()
            conn.close()
            
            print(f"Registrados {len(ids_auditoria)} IDs en auditoría")
            
        except Exception as e:
            print(f"Error registrando auditoría: {e}")
    
    def ejecutar_sincronizacion(self):
        """Ejecuta el proceso completo de sincronización MasterPersona"""
        inicio = time.time()
        print(f"Iniciando sincronización: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar MasterPersona")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de MasterPersona obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de MasterPersona para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN MasterPersona===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")
    

class CategoriaClienteSyncRadar:
    def __init__(self):
        # Conexión SQL Server
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.main_collection = self.mongo_db['CategoriaCliente']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            
    SELECT 0 as  IdAuditoria 
          
           
            """
            
            cursor.execute(query)
            ids = [row[0] for row in cursor.fetchall()]
            
            cursor.close()
            conn.close()
            
            return ids
            
        except Exception as e:
            print(f"Error obteniendo IDs de auditoría: {e}")
            return []
    
    def obtener_datos_clientes(self):
        """Obtiene los datos de clientes modificados"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
        
     SELECT RTRIM(Descripcion) AS Descripcion, PorDefecto as PorDefecto, Activo, Codigo, PKID as ID_Vega 
            FROM CategoriaCliente
            """
            
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            results = []
            
            for row in cursor.fetchall():
                row_dict = dict(zip(columns, row))
                results.append(row_dict)
            
            cursor.close()
            conn.close()
            
            return results
            
        except Exception as e:
            print(f"Error obteniendo datos de clientes: {e}")
            return []
    
    def convertir_documento_mongo(self, row):
        """Convierte una fila SQL a formato MongoDB"""
        from decimal import Decimal
    
        doc = {}
        timestamp = datetime.now(ZoneInfo("America/Lima"))
    
        # Campos enteros
        campos_int = ['ID_Vega']
        
        # Campos booleanos
        campos_bool = ['Activo', 'PorDefecto']
        
        # Campos de fecha
        campos_fecha = ['']

        # Campos double/float
        campos_double = ['']
        
        
        # Campos string
        campos_string = ['Codigo', 'Descripcion']
        
        for key, value in row.items():
            if value is None:
                if key in campos_string:
                    doc[key] = ""
                elif key in campos_int:
                    doc[key] = 0
                elif key in campos_double:
                    doc[key] = 0.0
                else:
                    doc[key] = False
            elif key in campos_int:
                doc[key] = int(value) if value is not None else 0
            elif key in campos_bool:
                doc[key] = bool(value) if value is not None else False
            elif key in campos_fecha:
                doc[key] = value if value is not None else None
            elif key in campos_double:
                # Manejar valores Decimal de SQL Server
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = float(value) if value is not None else 0.0
            elif key in campos_string:
                doc[key] = str(value).strip() if value is not None else ""
            else:
                # Manejar cualquier otro Decimal que pueda aparecer
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = value
    
        doc['migration_timestamp'] = timestamp
        return doc
    
    def sincronizar_mongo(self, datos):
        """Sincroniza datos con MongoDB usando upsert"""
        insertados = 0
        actualizados = 0
        
        try:
            for row in datos:
                doc = self.convertir_documento_mongo(row)
                pkid = doc['ID_Vega']
                
                # Verificar si existe
                existe = self.main_collection.find_one({'ID_Vega': pkid})
                
                if existe:
                    # Actualizar
                    self.main_collection.replace_one({'ID_Vega': pkid}, doc)
                    actualizados += 1
                else:
                    # Insertar
                    self.main_collection.insert_one(doc)
                    insertados += 1
                    
        except Exception as e:
            print(f"Error sincronizando con MongoDB: {e}")
        
        return insertados, actualizados
    
    def registrar_auditoria(self, ids_auditoria):
        """Registra los IDs procesados en la tabla de auditoría"""
        try:
            if not ids_auditoria:
                return
                
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            for id_audit in ids_auditoria:
                query = """
                INSERT INTO Auditoria_actualizacionRadar (IdAuditoria, VistaAuditada, procesado)
                VALUES (?, 'Sin auditoria', 1)
                """
                cursor.execute(query, id_audit)
            
            conn.commit()
            cursor.close()
            conn.close()
            
            print(f"Registrados {len(ids_auditoria)} IDs en auditoría")
            
        except Exception as e:
            print(f"Error registrando auditoría: {e}")
    
    def ejecutar_sincronizacion(self):
        """Ejecuta el proceso completo de sincronización CategoriaCliente"""
        inicio = time.time()
        print(f"Iniciando sincronización CategoriaCliente: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de CategoriaCliente obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de CategoriaCliente para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN CategoriaCliente===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")

class TipoClienteSyncRadar:
    def __init__(self):
        # Conexión SQL Server
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.main_collection = self.mongo_db['TipoCliente']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            
    SELECT 0 as  IdAuditoria 
          
           
            """
            
            cursor.execute(query)
            ids = [row[0] for row in cursor.fetchall()]
            
            cursor.close()
            conn.close()
            
            return ids
            
        except Exception as e:
            print(f"Error obteniendo IDs de auditoría: {e}")
            return []
    
    def obtener_datos_clientes(self):
        """Obtiene los datos de clientes modificados"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
        
     SELECT PKID as ID_Vega,RTRIM(Codigo) AS Codigo, RTRIM(Descripcion) AS Descripcion
            FROM TIPOCLIENTE
            """
            
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            results = []
            
            for row in cursor.fetchall():
                row_dict = dict(zip(columns, row))
                results.append(row_dict)
            
            cursor.close()
            conn.close()
            
            return results
            
        except Exception as e:
            print(f"Error obteniendo datos de clientes: {e}")
            return []
    
    def convertir_documento_mongo(self, row):
        """Convierte una fila SQL a formato MongoDB"""
        from decimal import Decimal
    
        doc = {}
        timestamp = datetime.now(ZoneInfo("America/Lima"))
    
        # Campos enteros
        campos_int = ['ID_Vega']
        
        # Campos booleanos
        campos_bool = ['']
        
        # Campos de fecha
        campos_fecha = ['']

        # Campos double/float
        campos_double = ['']
        
        
        # Campos string
        campos_string = ['Codigo', 'Descripcion']
        
        for key, value in row.items():
            if value is None:
                if key in campos_string:
                    doc[key] = ""
                elif key in campos_int:
                    doc[key] = 0
                elif key in campos_double:
                    doc[key] = 0.0
                else:
                    doc[key] = False
            elif key in campos_int:
                doc[key] = int(value) if value is not None else 0
            elif key in campos_bool:
                doc[key] = bool(value) if value is not None else False
            elif key in campos_fecha:
                doc[key] = value if value is not None else None
            elif key in campos_double:
                # Manejar valores Decimal de SQL Server
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = float(value) if value is not None else 0.0
            elif key in campos_string:
                doc[key] = str(value).strip() if value is not None else ""
            else:
                # Manejar cualquier otro Decimal que pueda aparecer
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = value
    
        doc['migration_timestamp'] = timestamp
        return doc
    
    def sincronizar_mongo(self, datos):
        """Sincroniza datos con MongoDB usando upsert"""
        insertados = 0
        actualizados = 0
        
        try:
            for row in datos:
                doc = self.convertir_documento_mongo(row)
                pkid = doc['ID_Vega']
                
                # Verificar si existe
                existe = self.main_collection.find_one({'ID_Vega': pkid})
                
                if existe:
                    # Actualizar
                    self.main_collection.replace_one({'ID_Vega': pkid}, doc)
                    actualizados += 1
                else:
                    # Insertar
                    self.main_collection.insert_one(doc)
                    insertados += 1
                    
        except Exception as e:
            print(f"Error sincronizando con MongoDB: {e}")
        
        return insertados, actualizados
    
    def registrar_auditoria(self, ids_auditoria):
        """Registra los IDs procesados en la tabla de auditoría"""
        try:
            if not ids_auditoria:
                return
                
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            for id_audit in ids_auditoria:
                query = """
                INSERT INTO Auditoria_actualizacionRadar (IdAuditoria, VistaAuditada, procesado)
                VALUES (?, 'Sin auditoria', 1)
                """
                cursor.execute(query, id_audit)
            
            conn.commit()
            cursor.close()
            conn.close()
            
            print(f"Registrados {len(ids_auditoria)} IDs en auditoría")
            
        except Exception as e:
            print(f"Error registrando auditoría: {e}")
    
    def ejecutar_sincronizacion(self):
        """Ejecuta el proceso completo de sincronización TipoCliente"""
        inicio = time.time()
        print(f"Iniciando sincronización TipoCliente: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar TipoCliente")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de CategoriaCliente obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de CategoriaCliente para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN TipoCliente===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")


class ClienteSyncRadar:
    def __init__(self):
        # Conexión SQL Server
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.main_collection = self.mongo_db['cliente']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual cliente"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            
            SELECT IdAuditoria 
            FROM AuditoriaCambiosRadar 
            WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
            AND TABLA IN ('Cliente','Persona')
            AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
             and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1
             and VistaAuditada='Tiendas_Clientes_cliente')
           
            """
            
            cursor.execute(query)
            ids = [row[0] for row in cursor.fetchall()]
            
            cursor.close()
            conn.close()
            
            return ids
            
        except Exception as e:
            print(f"Error obteniendo IDs de auditoría: {e}")
            return []
    
    def obtener_datos_clientes(self):
        """Obtiene los datos de clientes modificados"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
     WITH auditoriaradar AS (
                SELECT DISTINCT ClavePrimaria AS idcliente 
                FROM AuditoriaCambiosRadar 
                WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
                AND TABLA IN ('Cliente','Persona')
                AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
                 and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1 
                 and VistaAuditada='Tiendas_Clientes_cliente')
            )

 SELECT 
        c.PKID AS PKID, c.IDCategoriaCliente AS IDCategoriaCliente, 1 AS IDCategoriaCliente2, c.DiasCredito, 
        c.CreditoContado, c.InhabilitadoBonificacion, c.InhabilitadoDescuento, C.IDTipoCliente AS IDTipoCliente, 
        c.Campo1, c.Campo2, c.Campo3, c.Campo4, 0 AS IDMigrado, 0 AS IDPanalero, 0 AS IDVerificacion, 
        0 AS IDPlanamiento, c.Corporativo, c.IDClienteCorporativo, cc.PKID AS 'ClienteCaracteristica4', 
        cc2.PKID AS 'ClienteCaracteristica27', c20.PKID AS 'ClienteCaracteristica20', 
        c21.PKID AS 'ClienteCaracteristica21', c22.PKID AS 'ClienteCaracteristica22', 
        c23.PKID AS 'ClienteCaracteristica23', c24.PKID AS 'ClienteCaracteristica24', 
        c25.PKID AS 'ClienteCaracteristica25', c26.PKID AS 'ClienteCaracteristica26', 
        c28.PKID AS 'ClienteCaracteristica28', c29.PKID AS 'ClienteCaracteristica29', 
        c30.PKID AS 'ClienteCaracteristica30' , cc.Descripcion AS 'Caracteristica4', 
        cc2.Descripcion AS 'Caracteristica27', c20.Descripcion AS 'Caracteristica20', 
        c21.Descripcion AS 'Caracteristica21', c22.Descripcion AS 'Caracteristica22', 
        c23.Descripcion AS 'Caracteristica23', c24.Descripcion AS 'Caracteristica24', 
        c25.Descripcion AS 'Caracteristica25', c26.Descripcion AS 'Caracteristica26', 
        c28.Descripcion AS 'Caracteristica28', c29.Descripcion AS 'Caracteristica29', 
        c30.Descripcion AS 'Caracteristica30' 
    FROM 
        Cliente C 
        INNER JOIN PERSONA P ON C.PKID = P.PKID 
        INNER JOIN Caracteristica cc ON cc.PKID = C.IDCaracteristica4 
        INNER JOIN Caracteristica cc2 ON cc2.PKID = C.IDCaracteristica27 
        INNER JOIN Caracteristica c20 ON c20.PKID = C.IDCaracteristica20 
        INNER JOIN Caracteristica c21 ON c21.PKID = C.IDCaracteristica21 
        INNER JOIN Caracteristica c22 ON c22.PKID = C.IDCaracteristica22 
        INNER JOIN Caracteristica c23 ON c23.PKID = C.IDCaracteristica23 
        INNER JOIN Caracteristica c24 ON c24.PKID = C.IDCaracteristica24 
        INNER JOIN Caracteristica c25 ON c25.PKID = C.IDCaracteristica25 
        INNER JOIN Caracteristica c26 ON c26.PKID = C.IDCaracteristica26 
        INNER JOIN Caracteristica c28 ON c28.PKID = C.IDCaracteristica28 
        INNER JOIN Caracteristica c29 ON c29.PKID = C.IDCaracteristica29 
        INNER JOIN Caracteristica c30 ON c30.PKID = C.IDCaracteristica30
		inner join auditoriaradar ccc on ccc.idcliente = c.PKID
    ORDER BY c.PKID
            """
            
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            results = []
            
            for row in cursor.fetchall():
                row_dict = dict(zip(columns, row))
                results.append(row_dict)
            
            cursor.close()
            conn.close()
            
            return results
            
        except Exception as e:
            print(f"Error obteniendo datos de clientes: {e}")
            return []
    
    def convertir_documento_mongo(self, row):
        """Convierte una fila SQL a formato MongoDB"""
        from decimal import Decimal
    
        doc = {}
        timestamp = datetime.now(ZoneInfo("America/Lima"))
    
        # Campos enteros
        campos_int = ['PKID', 'IDCategoriaCliente', 'IDCategoriaCliente2','DiasCredito','IDTipoCliente','IDMigrado','IDPanalero',
                      'IDVerificacion','IDPlanamiento','IDClienteCorporativo']
        
        # Campos booleanos
        campos_bool = ['CreditoContado','InhabilitadoBonificacion','InhabilitadoDescuento','Corporativo']
        
        # Campos de fecha
        campos_fecha = ['']

        # Campos double/float
        campos_double = ['']
        
        
        # Campos string
        campos_string = ['Campo1', 'Campo2', 'Campo3','Campo4','ClienteCaracteristica4','ClienteCaracteristica27','ClienteCaracteristica20',
                         'ClienteCaracteristica21','ClienteCaracteristica22','ClienteCaracteristica23','ClienteCaracteristica24',
                         'ClienteCaracteristica25','ClienteCaracteristica26','ClienteCaracteristica28','ClienteCaracteristica29','ClienteCaracteristica30',
                         'Caracteristica4','Caracteristica27','Caracteristica20','Caracteristica21','Caracteristica22','Caracteristica23','Caracteristica24',
                         'Caracteristica25','Caracteristica26','Caracteristica28','Caracteristica29','Caracteristica30']
        
        for key, value in row.items():
            if value is None:
                if key in campos_string:
                    doc[key] = ""
                elif key in campos_int:
                    doc[key] = 0
                elif key in campos_double:
                    doc[key] = 0.0
                else:
                    doc[key] = False
            elif key in campos_int:
                doc[key] = int(value) if value is not None else 0
            elif key in campos_bool:
                doc[key] = bool(value) if value is not None else False
            elif key in campos_fecha:
                doc[key] = value if value is not None else None
            elif key in campos_double:
                # Manejar valores Decimal de SQL Server
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = float(value) if value is not None else 0.0
            elif key in campos_string:
                doc[key] = str(value).strip() if value is not None else ""
            else:
                # Manejar cualquier otro Decimal que pueda aparecer
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = value
    
        doc['migration_timestamp'] = timestamp
        return doc
    
    def sincronizar_mongo(self, datos):
        """Sincroniza datos con MongoDB usando upsert"""
        insertados = 0
        actualizados = 0
        
        try:
            for row in datos:
                doc = self.convertir_documento_mongo(row)
                pkid = doc['PKID']
                
                # Verificar si existe
                existe = self.main_collection.find_one({'PKID': pkid})
                
                if existe:
                    # Actualizar
                    self.main_collection.replace_one({'PKID': pkid}, doc)
                    actualizados += 1
                else:
                    # Insertar
                    self.main_collection.insert_one(doc)
                    insertados += 1
                    
        except Exception as e:
            print(f"Error sincronizando con MongoDB: {e}")
        
        return insertados, actualizados
    
    def registrar_auditoria(self, ids_auditoria):
        """Registra los IDs procesados en la tabla de auditoría"""
        try:
            if not ids_auditoria:
                return
                
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            for id_audit in ids_auditoria:
                query = """
                INSERT INTO Auditoria_actualizacionRadar (IdAuditoria, VistaAuditada, procesado)
                VALUES (?, 'Tiendas_Clientes_cliente', 1)
                """
                cursor.execute(query, id_audit)
            
            conn.commit()
            cursor.close()
            conn.close()
            
            print(f"Registrados {len(ids_auditoria)} IDs en auditoría")
            
        except Exception as e:
            print(f"Error registrando auditoría: {e}")
    
    def ejecutar_sincronizacion(self):
        """Ejecuta el proceso completo de sincronización"""
        inicio = time.time()
        print(f"Iniciando sincronización: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de Zona obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de cliente para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN cliente===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")


class DireccionSyncRadar:
    def __init__(self):
        # Conexión SQL Server
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.main_collection = self.mongo_db['direccion']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual direccion"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            
           
	 SELECT IdAuditoria 
            FROM AuditoriaCambiosRadar 
            WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
            AND TABLA IN ('Direccion')
            AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
             and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1
             and VistaAuditada='Tiendas_Clientes_direccion')
           
            """
            
            cursor.execute(query)
            ids = [row[0] for row in cursor.fetchall()]
            
            cursor.close()
            conn.close()
            
            return ids
            
        except Exception as e:
            print(f"Error obteniendo IDs de auditoría: {e}")
            return []
    
    def obtener_datos_clientes(self):
        """Obtiene los datos de clientes modificados"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
         WITH auditoriaradar AS (
                SELECT DISTINCT ClavePrimaria AS iddireccion
                FROM AuditoriaCambiosRadar 
                WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
                AND TABLA IN ('Direccion')
                AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
                 and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1 
                 and VistaAuditada='Tiendas_Clientes_direccion')
            )


	        SELECT 
        d.PKID AS ID_Vega, d.IDDistrito AS IDDistrito, d.IDProvincia AS IDProvincia, 
        d.IDDepartamento AS IDDepartamento, d.IDPersona AS IDPersona, RTRIM(d.Descripcion) AS Descripcion, 
        d.DireccionPrincipal, RTRIM(d.Sucursal) AS Sucursal, d.ID2, d.Activo 
    FROM 
        Direccion d 
		inner join auditoriaradar ccc on ccc.iddireccion=d.pkid
    ORDER BY d.PKID ASC
            """
            
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            results = []
            
            for row in cursor.fetchall():
                row_dict = dict(zip(columns, row))
                results.append(row_dict)
            
            cursor.close()
            conn.close()
            
            return results
            
        except Exception as e:
            print(f"Error obteniendo datos de Direccion: {e}")
            return []
    
    def convertir_documento_mongo(self, row):
        """Convierte una fila SQL a formato MongoDB"""
        from decimal import Decimal
    
        doc = {}
        timestamp = datetime.now(ZoneInfo("America/Lima"))
    
        # Campos enteros
        campos_int = ['ID_Vega', 'IDDistrito', 'IDProvincia','IDDepartamento','IDPersona','ID2']
        
        # Campos booleanos
        campos_bool = ['Activo']
        
        # Campos de fecha
        campos_fecha = ['']

        # Campos double/float
        campos_double = ['']
        
        
        # Campos string
        campos_string = ['Descripcion', 'DireccionPrincipal', 'Sucursal']
        
        for key, value in row.items():
            if value is None:
                if key in campos_string:
                    doc[key] = ""
                elif key in campos_int:
                    doc[key] = 0
                elif key in campos_double:
                    doc[key] = 0.0
                else:
                    doc[key] = False
            elif key in campos_int:
                doc[key] = int(value) if value is not None else 0
            elif key in campos_bool:
                doc[key] = bool(value) if value is not None else False
            elif key in campos_fecha:
                doc[key] = value if value is not None else None
            elif key in campos_double:
                # Manejar valores Decimal de SQL Server
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = float(value) if value is not None else 0.0
            elif key in campos_string:
                doc[key] = str(value).strip() if value is not None else ""
            else:
                # Manejar cualquier otro Decimal que pueda aparecer
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = value
    
        doc['migration_timestamp'] = timestamp
        return doc
    
    def sincronizar_mongo(self, datos):
        """Sincroniza datos con MongoDB usando upsert"""
        insertados = 0
        actualizados = 0
        
        try:
            for row in datos:
                doc = self.convertir_documento_mongo(row)
                pkid = doc['ID_Vega']
                
                # Verificar si existe
                existe = self.main_collection.find_one({'ID_Vega': pkid})
                
                if existe:
                    # Actualizar
                    self.main_collection.replace_one({'ID_Vega': pkid}, doc)
                    actualizados += 1
                else:
                    # Insertar
                    self.main_collection.insert_one(doc)
                    insertados += 1
                    
        except Exception as e:
            print(f"Error sincronizando con MongoDB: {e}")
        
        return insertados, actualizados
    
    def registrar_auditoria(self, ids_auditoria):
        """Registra los IDs procesados en la tabla de auditoría"""
        try:
            if not ids_auditoria:
                return
                
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            for id_audit in ids_auditoria:
                query = """
                INSERT INTO Auditoria_actualizacionRadar (IdAuditoria, VistaAuditada, procesado)
                VALUES (?, 'Tiendas_Clientes_direccion', 1)
                """
                cursor.execute(query, id_audit)
            
            conn.commit()
            cursor.close()
            conn.close()
            
            print(f"Registrados {len(ids_auditoria)} IDs en auditoría")
            
        except Exception as e:
            print(f"Error registrando auditoría: {e}")
    
    def ejecutar_sincronizacion(self):
        """Ejecuta el proceso completo de sincronización"""
        inicio = time.time()
        print(f"Iniciando sincronización: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de direccion obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de direccion para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN direccion===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")
     
class CaracteristicaSyncRadar:
    def __init__(self):
        # Conexión SQL Server
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.main_collection = self.mongo_db['caracteristica']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            
    SELECT 0 as  IdAuditoria 
          
           
            """
            
            cursor.execute(query)
            ids = [row[0] for row in cursor.fetchall()]
            
            cursor.close()
            conn.close()
            
            return ids
            
        except Exception as e:
            print(f"Error obteniendo IDs de auditoría: {e}")
            return []
    
    def obtener_datos_clientes(self):
        """Obtiene los datos de clientes modificados"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
        
      SELECT c.PKID as ID_Vega, c.Descripcion as Caracteristica, rtrim(t.Descripcion) as TipoCaracteristica
            FROM Caracteristica c 
            INNER JOIN TipoCaracteristica t ON c.IDTipoCaracteristica = t.PKID
            WHERE c.IDTipoCaracteristica IN (300000029, 0, 300000075, 300000031,300000025)
            """
            
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            results = []
            
            for row in cursor.fetchall():
                row_dict = dict(zip(columns, row))
                results.append(row_dict)
            
            cursor.close()
            conn.close()
            
            return results
            
        except Exception as e:
            print(f"Error obteniendo datos de clientes: {e}")
            return []
    
    def convertir_documento_mongo(self, row):
        """Convierte una fila SQL a formato MongoDB"""
        from decimal import Decimal
    
        doc = {}
        timestamp = datetime.now(ZoneInfo("America/Lima"))
    
        # Campos enteros
        campos_int = ['ID_Vega']
        
        # Campos booleanos
        campos_bool = ['']
        
        # Campos de fecha
        campos_fecha = ['']

        # Campos double/float
        campos_double = ['']
        
        
        # Campos string
        campos_string = ['Caracteristica', 'TipoCaracteristica']
        
        for key, value in row.items():
            if value is None:
                if key in campos_string:
                    doc[key] = ""
                elif key in campos_int:
                    doc[key] = 0
                elif key in campos_double:
                    doc[key] = 0.0
                else:
                    doc[key] = False
            elif key in campos_int:
                doc[key] = int(value) if value is not None else 0
            elif key in campos_bool:
                doc[key] = bool(value) if value is not None else False
            elif key in campos_fecha:
                doc[key] = value if value is not None else None
            elif key in campos_double:
                # Manejar valores Decimal de SQL Server
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = float(value) if value is not None else 0.0
            elif key in campos_string:
                doc[key] = str(value).strip() if value is not None else ""
            else:
                # Manejar cualquier otro Decimal que pueda aparecer
                if isinstance(value, Decimal):
                    doc[key] = float(value)
                else:
                    doc[key] = value
    
        doc['migration_timestamp'] = timestamp
        return doc
    
    def sincronizar_mongo(self, datos):
        """Sincroniza datos con MongoDB usando upsert"""
        insertados = 0
        actualizados = 0
        
        try:
            for row in datos:
                doc = self.convertir_documento_mongo(row)
                pkid = doc['ID_Vega']
                
                # Verificar si existe
                existe = self.main_collection.find_one({'ID_Vega': pkid})
                
                if existe:
                    # Actualizar
                    self.main_collection.replace_one({'ID_Vega': pkid}, doc)
                    actualizados += 1
                else:
                    # Insertar
                    self.main_collection.insert_one(doc)
                    insertados += 1
                    
        except Exception as e:
            print(f"Error sincronizando con MongoDB: {e}")
        
        return insertados, actualizados
    
    def registrar_auditoria(self, ids_auditoria):
        """Registra los IDs procesados en la tabla de auditoría"""
        try:
            if not ids_auditoria:
                return
                
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            for id_audit in ids_auditoria:
                query = """
                INSERT INTO Auditoria_actualizacionRadar (IdAuditoria, VistaAuditada, procesado)
                VALUES (?, 'Sin auditoria', 1)
                """
                cursor.execute(query, id_audit)
            
            conn.commit()
            cursor.close()
            conn.close()
            
            print(f"Registrados {len(ids_auditoria)} IDs en auditoría")
            
        except Exception as e:
            print(f"Error registrando auditoría: {e}")
    
    def ejecutar_sincronizacion(self):
        """Ejecuta el proceso completo de sincronización caracteristica"""
        inicio = time.time()
        print(f"Iniciando sincronización caracteristica: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar caracteristica")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de caracteristica obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de caracteristica para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN caracteristica===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")



# Uso del script
if __name__ == "__main__":
    sync = DistritoSyncRadar()
    sync.ejecutar_sincronizacion()