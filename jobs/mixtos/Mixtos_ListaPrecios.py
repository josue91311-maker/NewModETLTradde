import pyodbc
import pymongo
from datetime import datetime
from zoneinfo import ZoneInfo  # Disponible desde Python 3.9
import time
from bson import Decimal128

class ListaPreciosSyncRadar:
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
        self.main_collection = self.mongo_db['lista_precios_radar']
    
    def obtener_ids_auditoria(self):
        """Obtiene los IDs de auditoría del día actual"""
        try:
            conn = pyodbc.connect(self.sql_conn_str)
            cursor = conn.cursor()
            
            query = """
   
						SELECT IdAuditoria 
FROM AuditoriaCambiosRadar 
WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
  AND TABLA IN ('Escala')
  AND CAST(fecha AS DATE) IN (CAST(GETDATE() AS DATE), CAST(DATEADD(DAY, -1, GETDATE()) AS DATE))
  AND IdAuditoria NOT IN (
      SELECT IdAuditoria 
      FROM Auditoria_actualizacionRadar 
      WHERE procesado = 1 
        AND VistaAuditada = 'Tiendas_ListaPrecios'
  )
            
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
   


with auditoria as (


                SELECT DISTINCT ClavePrimaria AS idescala 
                FROM AuditoriaCambiosRadar 
                WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
                AND TABLA IN ('Escala')
                AND CAST(fecha AS DATE) IN (CAST(GETDATE() AS DATE), CAST(DATEADD(DAY, -1, GETDATE()) AS DATE))
                 and IdAuditoria not in (select IdAuditoria from Auditoria_actualizacionRadar where procesado=1 
                 and VistaAuditada='Tiendas_ListaPrecios')

)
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
       end as isActive  
from dbo.ItemListaPrecios i 
inner join dbo.ProductoServicio ps on i.IDProducto=ps.PKID 
inner join dbo.producto p on p.PKID=ps.PKID 
inner join dbo.UnidadItemListaPrecios ui on ui.IDItemListaPrecios =i.PKID 
inner join dbo.Escala e on e.IDUnidadItemListaPrecios=ui.PKID 
inner join dbo.Unidad u on u.PKID=ui.IDUnidad 
inner join dbo.ListaPrecios ll on ll.PKID=i.IDListaPrecios 
inner join auditoria aa on aa.idescala=e.pkid
where ll.activo=1 --and  e.EsVigente=1 
--and ps.Codigo='080171'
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
    
    def generar_clave_compuesta(self, id_producto, id_unidad, canal):
        """Genera una clave compuesta para identificar únicamente cada registro"""
        return f"{id_producto}_{id_unidad}_{canal.strip()}"
    
    def convertir_documento_mongo(self, row):
        """Convierte una fila SQL a formato MongoDB"""
        from decimal import Decimal
    
        doc = {}
        timestamp = datetime.now(ZoneInfo("America/Lima"))
    
        # Campos enteros
        campos_int = ['Id_Unidad', 'Id_Producto', 'Desde', 'Hasta',
                    'Factor']
        
        # Campos booleanos
        campos_bool = ['isActive']

        # Campos decimal128
        campos_decimal128 = ['Precio']
        
        
        # Campos de fecha
        campos_fecha = ['']

        # Campos double/float
        campos_double = ['']
        
        
        # Campos string
        campos_string = ['Canal']
        
        for key, value in row.items():
            if value is None:
                if key in campos_string:
                    doc[key] = ""
                elif key in campos_int:
                    doc[key] = 0
                elif key in campos_double:
                    doc[key] = 0.0
                elif key in campos_decimal128:
                    doc[key] = Decimal128("0.000000")
                else:
                    doc[key] = False
            elif key in campos_int:
                doc[key] = int(value) if value is not None else 0
            elif key in campos_bool:
                doc[key] = bool(value) if value is not None else False
            elif key in campos_fecha:
                doc[key] = value if value is not None else None
            elif key in campos_decimal128:
                # Manejar valores Decimal de SQL Server para Decimal128
                if isinstance(value, Decimal):
                    # Convertir a string con formato adecuado para evitar notación científica
                    precio_str = f"{value:.6f}"
                    doc[key] = Decimal128(precio_str)
                else:
                    # Asegurar que sea un número válido
                    precio_valor = float(value) if value is not None else 0.0
                    precio_str = f"{precio_valor:.6f}"
                    doc[key] = Decimal128(precio_str)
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
    
        # Generar clave compuesta
        clave_compuesta = self.generar_clave_compuesta(
            doc['Id_Producto'], 
            doc['Id_Unidad'], 
            doc['Canal']
        )
        doc['clave_compuesta'] = clave_compuesta
        
        doc['created_at'] = timestamp
        doc['updated_at'] = timestamp
        return doc
    
    def sincronizar_mongo(self, datos):
        """Sincroniza datos con MongoDB usando upsert con clave compuesta"""
        insertados = 0
        actualizados = 0
        
        try:
            for row in datos:
                doc = self.convertir_documento_mongo(row)
                clave_compuesta = doc['clave_compuesta']
                
                # Verificar si existe usando la clave compuesta
                existe = self.main_collection.find_one({'clave_compuesta': clave_compuesta})
                
                if existe:
                    # Actualizar - mantener created_at original
                    doc['created_at'] = existe['created_at']
                    self.main_collection.replace_one({'clave_compuesta': clave_compuesta}, doc)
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
                VALUES (?, 'Tiendas_ListaPrecios', 1)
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
        print(f"Registros de Productos obtenidos: {len(datos_clientes)}")
        
        if not datos_clientes:
            print("No hay datos de Productos para sincronizar")
            return
        
        # Paso 3: Sincronizar con MongoDB
        insertados, actualizados = self.sincronizar_mongo(datos_clientes)
        
        # Paso 4: Registrar auditoría
        self.registrar_auditoria(ids_auditoria)
        
        # Mostrar resultados
        fin = time.time()
        tiempo_transcurrido = fin - inicio
        
        print("\n=== RESUMEN DE SINCRONIZACIÓN ListaPrecios===")
        print(f"Tiempo transcurrido: {tiempo_transcurrido:.2f} segundos")
        print(f"Registros insertados: {insertados}")
        print(f"Registros actualizados: {actualizados}")
        print(f"Total procesados: {insertados + actualizados}")
        print(f"IDs de auditoría procesados: {len(ids_auditoria)}")
        print("================================")

# Uso del script
if __name__ == "__main__":
    sync = ListaPreciosSyncRadar()
    sync.ejecutar_sincronizacion()