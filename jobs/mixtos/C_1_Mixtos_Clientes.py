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
            "DATABASE=Digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # Conexión MongoDB
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.main_collection = self.mongo_db['conversion_tablaclientes']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
            SELECT IdAuditoria 
            FROM AuditoriaCambiosRadar_persona 
            WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
            AND TABLA IN ('Cliente','Persona')
            AND CAST(fecha AS DATE) >= CAST(DATEADD(DAY, -1, GETDATE()) AS DATE)
             and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1
             and VistaAuditada='C_Tiendas_Clientes')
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
                FROM AuditoriaCambiosRadar_persona 
                WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
                AND TABLA IN ('Cliente','Persona')
                AND CAST(fecha AS DATE) >= CAST(DATEADD(DAY, -1, GETDATE()) AS DATE)
                 and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1 
                 and VistaAuditada='C_Tiendas_Clientes')
            )
            SELECT p.PKID as 'ID_Vega', p.PKID as 'PKID_Cliente', p.IDTipoTercero as 'IDVegaClienteTipoTercero',
                   c.IDTipoCliente as 'IDVegaTipoCliente', c.IDCategoriaCliente as 'IDVegaClienteCategoria',
                   c.IDCategoriaCliente as 'IDVegaClienteCategoria2', 0 as 'IDVegaClientePlanamiento',
                   0 as 'IDVegaClientePanalero', 0 as 'IDVegaClienteMigrado', 0 as 'IDVegaClienteVerificacion',
                   RTRIM(p.ApellidoMaterno) as 'ClienteApellidoMaterno', RTRIM(p.ApellidoPaterno) as 'ClienteApellidoPaterno',
                   RTRIM(p.PrimerNombre) as 'ClientePrimerNombre', RTRIM(p.SegundoNombre) as 'ClienteSegundoNombre',
                   RTRIM(p.Nombre) as 'ClienteNombreCompleto', RTRIM(p.DocIdentidad) as 'ClienteDocIdentidad',
                   RTRIM(p.CuentaBancaria) as 'ClienteCuentaBancaria', p.ExceptuadoDePercepcion as 'ClienteExceptuadoDePercepcion',
                   p.Extranjero as 'ClienteExtranjero', p.Descriptivo as 'ClienteDescriptivo',
                   RTRIM(p.Codigo) as 'ClienteCodigo', RTRIM(p.Email) as 'ClienteEmail', RTRIM(p.Web) as 'ClienteWeb',
                   p.Activo as 'ClienteActivo', p.FechaAniversario as 'ClienteFechaAniversario',
                   p.FechaCumpleaños as 'ClienteFechaCumpleaños', c.DiasCredito as 'ClienteDiasCredito',
                   CASE WHEN c.CreditoContado = 0 THEN 'false' ELSE 'true' END as 'ClienteCreditoContado',
                   RTRIM(c.Campo1) as 'ClienteCampo1', RTRIM(c.Campo2) as 'ClienteCampo2',
                   RTRIM(c.Campo3) as 'ClienteCampo3', RTRIM(c.Campo4) as 'ClienteCampo4',
                   c.IDCaracteristica4 as 'ClienteCaracteristica4', c.IDCaracteristica21 as 'ClienteCaracteristica21',
                   c.IDCaracteristica22 as 'ClienteCaracteristica22', c.IDCaracteristica23 as 'ClienteCaracteristica23',
                   c.IDCaracteristica24 as 'ClienteCaracteristica24', c.IDCaracteristica25 as 'ClienteCaracteristica25',
                   c.IDCaracteristica26 as 'ClienteCaracteristica26', c.IDCaracteristica27 as 'ClienteCaracteristica27',
                   c.IDCaracteristica28 as 'ClienteCaracteristica28', c.IDCaracteristica29 as 'ClienteCaracteristica29',
                   c.IDCaracteristica30 as 'ClienteCaracteristica30', c.InhabilitadoBonificacion as 'ClienteInhabilitadoBonificacion',
                   c.InhabilitadoDescuento as 'ClienteInhabilitadoDescuento'
            FROM Cliente c 
            INNER JOIN Persona p ON c.PKID = p.PKID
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
        campos_int = ['ID_Vega', 'PKID_Cliente', 'IDVegaClienteTipoTercero', 'IDVegaTipoCliente',
                     'IDVegaClienteCategoria', 'IDVegaClienteCategoria2', 'IDVegaClientePlanamiento',
                     'IDVegaClientePanalero', 'IDVegaClienteMigrado', 'IDVegaClienteVerificacion',
                     'ClienteDiasCredito', 'ClienteCaracteristica4', 'ClienteCaracteristica21',
                     'ClienteCaracteristica22', 'ClienteCaracteristica23', 'ClienteCaracteristica24',
                     'ClienteCaracteristica25', 'ClienteCaracteristica26', 'ClienteCaracteristica27',
                     'ClienteCaracteristica28', 'ClienteCaracteristica29', 'ClienteCaracteristica30']
        
        # Campos booleanos
        campos_bool = ['ClienteExceptuadoDePercepcion', 'ClienteExtranjero', 'ClienteDescriptivo',
                      'ClienteActivo', 'ClienteInhabilitadoBonificacion', 'ClienteInhabilitadoDescuento']
        
        # Campos de fecha
        campos_fecha = ['ClienteFechaAniversario', 'ClienteFechaCumpleaños']
        
        # Campos string
        campos_string = ['ClienteApellidoMaterno', 'ClienteApellidoPaterno', 'ClientePrimerNombre',
                        'ClienteSegundoNombre', 'ClienteNombreCompleto', 'ClienteDocIdentidad',
                        'ClienteCuentaBancaria', 'ClienteCodigo', 'ClienteEmail', 'ClienteWeb',
                        'ClienteCreditoContado', 'ClienteCampo1', 'ClienteCampo2', 'ClienteCampo3', 'ClienteCampo4']
        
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
                pkid = doc['PKID_Cliente']
                
                # Verificar si existe
                existe = self.main_collection.find_one({'PKID_Cliente': pkid})
                
                if existe:
                    # Actualizar
                    self.main_collection.replace_one({'PKID_Cliente': pkid}, doc)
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
                VALUES (?, 'C_Tiendas_Clientes', 1)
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
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN C1_MIXTOS CLIENTE CONVERSION===")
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