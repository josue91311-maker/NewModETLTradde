import pyodbc
import pymongo
from datetime import datetime
import time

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
        self.main_collection = self.mongo_db['vista_General_cliente']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            SELECT IdAuditoria 
            FROM AuditoriaCambiosRadar 
            WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
            AND TABLA IN ('Cliente','Persona')
            AND CAST(fecha AS DATE) >= CAST(DATEADD(DAY, -1, GETDATE()) AS DATE)
             and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1
             and VistaAuditada='VG_Tiendas_Clientes')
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
               AND CAST(fecha AS DATE) >= CAST(DATEADD(DAY, -1, GETDATE()) AS DATE)
                 and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1 
                 and VistaAuditada='VG_Tiendas_Clientes')
            )
		    select 
                 rtrim(p.Nombre) as 'ClienteNombreCompleto' ,
                 rtrim(c4.Descripcion) as 'ClienteCaracteristica4',
                  rtrim(c27.Descripcion) as 'ClienteCaracteristica27',
                   rtrim(c20.Descripcion) as 'ClienteCaracteristica20',
                    rtrim(c21.Descripcion) as 'ClienteCaracteristica21',
                     rtrim(c22.Descripcion) as 'ClienteCaracteristica22',
                      rtrim(c23.Descripcion) as 'ClienteCaracteristica23',
                      p.PKID as 'ID_Vega',
                       rtrim(c24.Descripcion) as 'ClienteCaracteristica24',
                        rtrim(c25.Descripcion) as 'ClienteCaracteristica25',
                         rtrim(c26.Descripcion) as 'ClienteCaracteristica26',
                          rtrim(c28.Descripcion) as 'ClienteCaracteristica28',
                           rtrim(c29.Descripcion) as 'ClienteCaracteristica29',
                            rtrim(c30.Descripcion) as 'ClienteCaracteristica30',
                        rtrim(p.ApellidoMaterno) as 'ClienteApellidoMaterno',rtrim(p.ApellidoPaterno) as 'ClienteApellidoPaterno',
                         p.Activo as 'ClienteActivo',
                        rtrim(p.Codigo) as 'ClienteCodigo',
                        rtrim(p.Email) as 'ClienteEmail',
                        rtrim(p.DocIdentidad) as 'ClienteDocIdentidad' ,
                        rtrim(tc.Descripcion) as 'ClienteNombreTipo',
                        rtrim(cc.Descripcion) as 'ClienteNombreCategoria',
                        c.DiasCredito as 'ClienteDiasCredito' ,  c.CreditoContado  as 'ClienteCreditoContado',
                    rtrim(c.Campo1) as 'ClienteCampo1' ,rtrim(c.Campo2) as 'ClienteCampo2',rtrim(c.Campo3) as 'ClienteCampo3',
                    rtrim(c.Campo4) as 'ClienteCampo4',
                     c.InhabilitadoBonificacion
                     as 'ClienteInhabilitadoBonificacion',
                     c.InhabilitadoDescuento  as 'ClienteInhabilitadoDescuento' 
                     from Cliente  c 
                    inner join persona p on c.PKID=p.pkid
                    inner join TipoPersona tp on tp.PKID=p.IDTipoTercero
                    inner join TipoCliente tc on tc.PKID=c.IDTipoCliente
                    inner join CategoriaCliente cc on cc.PKID=c.IDCategoriaCliente
                    inner join Caracteristica c4 on c4.PKID=c.IDCaracteristica4
                    inner join Caracteristica c27 on c27.PKID=c.IDCaracteristica27
                    inner join Caracteristica c20 on c20.PKID=c.IDCaracteristica20
                    inner join Caracteristica c21 on c21.PKID=c.IDCaracteristica21
                    inner join Caracteristica c22 on c22.PKID=c.IDCaracteristica22
                    inner join Caracteristica c23 on c23.PKID=c.IDCaracteristica23
                    inner join Caracteristica c24 on c24.PKID=c.IDCaracteristica24
                    inner join Caracteristica c25 on c25.PKID=c.IDCaracteristica25
                    inner join Caracteristica c26 on c26.PKID=c.IDCaracteristica26
                    inner join Caracteristica c28 on c28.PKID=c.IDCaracteristica28
                    inner join Caracteristica c29 on c29.PKID=c.IDCaracteristica29
                    inner join Caracteristica c30 on c30.PKID=c.IDCaracteristica30

					     INNER JOIN auditoriaradar aa ON aa.idcliente = p.PKID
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
        campos_int = ['ID_Vega','ClienteDiasCredito']
        
        # Campos booleanos
        campos_bool = ['ClienteActivo','ClienteCreditoContado','ClienteInhabilitadoBonificacion','ClienteInhabilitadoDescuento']
        
        # Campos de fecha
        campos_fecha = ['']
        
        # Campos string
        campos_string = ['ClienteNombreCompleto', 'ClienteCaracteristica4', 'ClienteCaracteristica27',
                        'ClienteCaracteristica20', 'ClienteCaracteristica21', 'ClienteCaracteristica22',
                        'ClienteCaracteristica23', 'ClienteCaracteristica24', 'ClienteCaracteristica25', 'ClienteCaracteristica26',
                        'ClienteCaracteristica28', 'ClienteCaracteristica29', 'ClienteCaracteristica30', 'ClienteApellidoMaterno', 'ClienteApellidoPaterno',
                        'ClienteCodigo','ClienteEmail','ClienteDocIdentidad','ClienteNombreTipo','ClienteNombreCategoria','ClienteCampo1','ClienteCampo2','ClienteCampo3',
                        'ClienteCampo4']
        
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
                VALUES (?, 'VG_Tiendas_Clientes', 1)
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
        print(f"Registros de clientes obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de clientes para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN VISTA GENERAL CLIENTES MIXTOS===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")

# Uso del script
if __name__ == "__main__":
    sync = ClienteSyncRadar()
    sync.ejecutar_sincronizacion()