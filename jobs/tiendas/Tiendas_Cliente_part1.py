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
            "DATABASE=VegaTiendas;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27021')
        self.mongo_db = self.mongo_client['tradde-vega-tiendas']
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
            "DATABASE=VegaTiendas;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27021')
        self.mongo_db = self.mongo_client['tradde-vega-tiendas']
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
            "DATABASE=VegaTiendas;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27021')
        self.mongo_db = self.mongo_client['tradde-vega-tiendas']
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
            "DATABASE=VegaTiendas;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27021')
        self.mongo_db = self.mongo_client['tradde-vega-tiendas']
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
            "DATABASE=VegaTiendas;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27021')
        self.mongo_db = self.mongo_client['tradde-vega-tiendas']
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
            "DATABASE=VegaTiendas;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27021')
        self.mongo_db = self.mongo_client['tradde-vega-tiendas']
        self.main_collection = self.mongo_db['Zona']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            
    SELECT IdAuditoria 
            FROM AuditoriaCambiosRadar 
            WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
            AND TABLA IN ('Tiendas_Zona_Clientes')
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
            FROM AuditoriaCambiosRadar 
            WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
            AND TABLA IN ('Tiendas_Zona_Clientes')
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
    

class CategoriaClienteSyncRadar:
    def __init__(self):
        # Conexión SQL Server
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=VegaTiendas;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27021')
        self.mongo_db = self.mongo_client['tradde-vega-tiendas']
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


# Uso del script
if __name__ == "__main__":
    sync = DistritoSyncRadar()
    sync.ejecutar_sincronizacion()