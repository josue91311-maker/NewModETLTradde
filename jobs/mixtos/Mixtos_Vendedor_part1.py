import pyodbc
import pymongo
from datetime import datetime
from zoneinfo import ZoneInfo  # Disponible desde Python 3.9
import time

class SucursalSyncRadar:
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
        self.main_collection = self.mongo_db['Sucursal']
    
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
        
          
	    SELECT s.PKID AS ID_Vega,Activo, rtrim(Codigo) as Codigo, s.Correo , rtrim(Direccion) as Direccion,S.IDDistrito as 
IDDistrito , rtrim(Nombre) as Nombre, s.Telefono FROM Sucursal s 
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
            print(f"Error obteniendo datos de SUCURSAL: {e}")
            return []
    
    def convertir_documento_mongo(self, row):
        """Convierte una fila SQL a formato MongoDB"""
        doc = {}
        timestamp = datetime.utcnow()
        
        # Campos enteros
        campos_int = ['ID_Vega','IDDistrito']
        
        # Campos booleanos
        campos_bool = ['Activo']
        
        # Campos de fecha
        campos_fecha = ['']
        
        # Campos string
        campos_string = ['Codigo', 'Correo','Direccion','Nombre','Telefono']
        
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
        print(f"IDs de auditoría sucursal encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar sucursal")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de TipoMercaderia obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de sucursal para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN sucursal===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")

class FuerzaVentasSyncRadar:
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
        self.main_collection = self.mongo_db['fuerzaventas']
    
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
          SELECT PKID as ID_Vega ,Rtrim(Codigo) AS Codigo,rtrim(IDDivision) AS IDDivision,  Rtrim(Nombre) AS Nombre, Rtrim(Observacion) AS Observacion  FROM FuerzaVentas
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
        campos_int = ['ID_Vega','IDDivision']
        
        # Campos booleanos
        campos_bool = ['']
        
        # Campos de fecha
        campos_fecha = ['']
        
        # Campos string
        campos_string = ['Codigo', 'Nombre','Observacion']
        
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
                VALUES (?, 'sin auditoria', 1)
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
        print(f"IDs de auditoría fuerzaventas encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar fuerzaventas")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de fuerzaventas obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de fuerzaventas para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN fuerzaventas===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")

class EquipoventasSyncRadar:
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
        self.main_collection = self.mongo_db['Equipoventas']
    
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
        
         	
SELECT g.PKID as ID_Vega,rtrim(g.Codigo) AS Codigo,g.IDFuerzaVentas AS IDFuerzaVentas, rtrim(g.IDSupervisor) AS IDSupervisor,rtrim(g.Nombre) AS Nombre, 
    rtrim(g.Observacion) AS Observacion  FROM GrupoVentas g 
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
        campos_int = ['ID_Vega','IDFuerzaVentas','IDSupervisor']
        
        # Campos booleanos
        campos_bool = ['']
        
        # Campos de fecha
        campos_fecha = ['']
        
        # Campos string
        campos_string = ['Codigo', 'Nombre','Observacion']
        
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
        print(f"Iniciando sincronización Equipoventas: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría Equipoventas encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios Equipoventas para procesar")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de Equipoventas obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de Equipoventas para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN Equipoventas===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")

class master_persona_VendedorSyncRadar:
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
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            
  SELECT IdAuditoria 
            FROM AuditoriaCambiosRadar 
            WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
            AND TABLA IN ('Vendedor','Persona')
            AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
             and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1
             and VistaAuditada='Tiendas_Vendedor_MasterPersona')
           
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
                AND TABLA IN ('Vendedor','Persona')
                AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
                 and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1 
                 and VistaAuditada='Tiendas_Vendedor_MasterPersona')
            )
	  SELECT  p.IDTipoTercero as IDTipoTercero,p.IDTipoDocIdentidad AS IDTipoDocIdentidad,RTRIM(P.Email) AS Email,RTRIM(P.Web) AS Web,
   RTRIM(P.Observacion ) AS Observacion,
	RTRIM(P.DocIdentidad) AS DocIdentidad,RTRIM(P.Codigo) AS Codigo,rtrim(Nombre) AS Nombre,
RTRIM(P.ApellidoPaterno) AS ApellidoPaterno,RTRIM(P.ApellidoMaterno) AS ApellidoMaterno,RTRIM(P.PrimerNombre) AS PrimerNombre ,
RTRIM(P.SegundoNombre) AS SegundoNombre,P.Descriptivo,P.Activo,P.Extranjero,P.CuentaBancaria,P.FechaAniversario,
P.FechaCumpleaños,p.IDDireccionPrincipal AS IDDireccionPrincipal,P.ExceptuadoDePercepcion,p.PKID as ID_Vega FROM Persona P INNER JOin vendedor c 
on p.PKID=c.PKID
inner join auditoriaradar aaa on aaa.idCliente=P.PKID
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
                VALUES (?, 'Tiendas_Vendedor_MasterPersona', 1)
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
        print(f"Iniciando sincronización masterpersonavendedor: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios para procesar masterpersonavendedor")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de masterpersonavendedor obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de masterpersonavendedor para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN masterpersonavendedor===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")

class VendedorSyncRadar:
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
        self.main_collection = self.mongo_db['Vendedor']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            		  SELECT IdAuditoria 
            FROM AuditoriaCambiosRadar 
            WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
            AND TABLA IN ('Vendedor','Persona')
            AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
             and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1
             and VistaAuditada='Tiendas_Vendedor_Vendedor')
           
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
                AND TABLA IN ('Vendedor','Persona')
                AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
                 and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1 
                 and VistaAuditada='Tiendas_Vendedor_Vendedor')
            )
			  SELECT v.PKID AS ID_Vega, v.IDGrupoVentas AS IDGrupoVentas, V.FueraDeRuta, v.IDSucursal AS IDAgencia 
            FROM Vendedor V
			inner join auditoriaradar aaa on aaa.idCliente=v.PKID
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
        campos_int = ['ID_Vega','IDAgencia','IDGrupoVentas']
        
        # Campos booleanos
        campos_bool = ['FueraDeRuta']
        
        # Campos de fecha
        campos_fecha = ['']

        # Campos double/float
        campos_double = ['']
        
        
        # Campos string
        campos_string = ['']
        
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
                VALUES (?, 'Tiendas_Vendedor_Vendedor', 1)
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
        print(f"Iniciando  MasterProveedorsincronización Vendedor: {datetime.now()}")
        
        # Paso 1: Obtener IDs de auditoría
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"IDs de auditoría Vendedor encontrados: {len(ids_auditoria)}")
        
        if not ids_auditoria:
            print("No hay cambios Vendedor para procesar")
            return
        
        # Paso 2: Obtener datos de clientes
        datos_clientes = self.obtener_datos_clientes()
        print(f"Registros de Vendedor obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de Vendedor para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN Vendedor===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")


    


# Uso del script
if __name__ == "__main__":
    sync = VendedorSyncRadar()
    sync.ejecutar_sincronizacion()