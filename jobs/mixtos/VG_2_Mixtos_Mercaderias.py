import pyodbc
import pymongo
from datetime import datetime
import time

class MercaderiaSyncRadar:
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
        self.main_collection = self.mongo_db['vista_General_mercaderia']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
           SELECT IdAuditoria 
            FROM AuditoriaCambiosRadar 
            WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
            AND TABLA IN ('Producto','ProductoServicio')
            AND CAST(fecha AS DATE) >= CAST(DATEADD(DAY, -1, GETDATE()) AS DATE)
             and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1 and VistaAuditada='VG_Tiendas_Mercaderia')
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
               			     SELECT DISTINCT ClavePrimaria AS idmercaderia 
                FROM AuditoriaCambiosRadar 
                WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
                AND TABLA IN ('Producto','ProductoServicio')
                AND CAST(fecha AS DATE) >= CAST(DATEADD(DAY, -1, GETDATE()) AS DATE)
                 and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1    and VistaAuditada='VG_Tiendas_Mercaderia' )
            )
                      select 
                case when rtrim(a.Descripcion) ='Sin Caracteristica' then 'SIN SUBPROVEEDOR' ELSE rtrim(a.Descripcion) END as 'ProductoNombreSubProveedor',
                rtrim(prop.Nombre) as 'ProductoNombreProveedor',
                'SIN DocIdentidad' as 'ProductoDocIdentidad',
                rtrim(tp.Descripcion) as 'ProductoNombreTipo',
                p.nivelreposicion as 'ProductoNivelReposicion',
                p.stockmaximo as 'ProductoStockMaximo',
                p.stockminimo as 'ProductoStockMinimo',
                p.pkid as 'ID_Vega',
                rtrim(ps.codigo) as 'ProductoCodigo',
                rtrim(ps.descripcion) as 'ProductoNombre',
                rtrim(m.Descripcion) as 'ProductoMarcaDescripcion',
                rtrim(cl.Descripcion) as 'ProductoLineaDescripcion',
                ps.activo as 'ProductoActivo',
                p.GestionaStock as 'ProductoGestionaStock',
                isnull(p.EsInafecto,0) as 'ProductoEsInafecto',
                p.agrupacion as 'ProductoAgrupacion',
                rtrim(p.Observacion) as 'ProductoObservacion',
                ps.idunidadbase as 'ProductoIDUnidadBase',
                ps.idunidadreferencia as 'ProductoIDUnidadReferencia'
                from producto p 
                inner join productoservicio ps on p.pkid=ps.pkid
                inner join caracteristica a on a.pkid=p.IDCaracteristica4
                inner join Proveedor pr on pr.PKID=p.IDProveedor
                inner join persona prop on prop.PKID=pr.PKID
                inner join TipoProductoServicio tp on tp.PKID=ps.IDTipoProductoServicio
                inner join ClaseProductoServicio cl on cl.PKID=ps.IDClaseProductoServicio
                inner join Marca m on m.PKID=p.IDMarca
            INNER JOIN auditoriaradar aa ON aa.idmercaderia = p.PKID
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
        timestamp = datetime.utcnow()
    
        # Campos enteros
        campos_int = ['ID_Vega', 'ProductoIDUnidadBase', 'ProductoIDUnidadReferencia']
        
        # Campos booleanos
        campos_bool = ['ProductoActivo', 'ProductoGestionaStock', 'ProductoEsInafecto','ProductoAgrupacion']
        
        # Campos de fecha
        campos_fecha = ['']

        # Campos double/float
        campos_double = ['ProductoNivelReposicion', 'ProductoStockMaximo', 'ProductoStockMinimo']
        
        
        # Campos string
        campos_string = ['ProductoNombreSubProveedor', 'ProductoNombreProveedor', 'ProductoDocIdentidad',
                        'ProductoNombreTipo', 'ProductoCodigo', 'ProductoNombre',
                        'ProductoMarcaDescripcion','ProductoLineaDescripcion','ProductoObservacion']
        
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
                VALUES (?, 'VG_Tiendas_Mercaderia', 1)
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
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN CISTA GENERAL MIXTOS MERCADERIA===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")

# Uso del script
if __name__ == "__main__":
    sync = MercaderiaSyncRadar()
    sync.ejecutar_sincronizacion()