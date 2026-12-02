import pyodbc
import pymongo
from datetime import datetime, timezone
from bson.decimal128 import Decimal128

# Configuración de la conexión a SQL Server
sql_server_conn_str = 'DRIVER={SQL Server};SERVER=192.168.2.72;DATABASE=digalimentarep2;UID=Test10;PWD=Peru2023'

# Configuración de la conexión a MongoDB
mongo_client = pymongo.MongoClient("mongodb://192.168.2.49:27020/")
mongo_db = mongo_client["tradde-mixtos"]
mongo_collection = mongo_db["lista_precios_radar"]

# La consulta SQL actualizada
sql_query = '''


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
       end as isActive  ,
cast(PS.PKID as varchar(40))+'_'+cast(   u.pkid as varchar(80))+'_'+cast( rtrim(ll.Descripcion) as varchar(60))	  as  clave_compuesta
from dbo.ItemListaPrecios i 
inner join dbo.ProductoServicio ps on i.IDProducto=ps.PKID 
inner join dbo.producto p on p.PKID=ps.PKID 
inner join dbo.UnidadItemListaPrecios ui on ui.IDItemListaPrecios =i.PKID 
inner join dbo.Escala e on e.IDUnidadItemListaPrecios=ui.PKID 
inner join dbo.Unidad u on u.PKID=ui.IDUnidad 
inner join dbo.ListaPrecios ll on ll.PKID=i.IDListaPrecios 
where ll.activo=1 and e.EsVigente=1 
--and ps.Codigo='080171'
'''

def etl_process_lista_precios_pg():
    print("Proceso ETL comenzando lista de precios...")
    
    # Conexión a SQL Server y ejecución de la consulta
    conn = pyodbc.connect(sql_server_conn_str)
    cursor = conn.cursor()
    cursor.execute(sql_query)
    
    # Obtener los resultados
    columns = [column[0] for column in cursor.description]
    results = []
    for row in cursor.fetchall():
        results.append(dict(zip(columns, row)))
    
    conn.close()
    
    # Crear un contador para seguimiento de inserciones y actualizaciones
    inserted_count = 0
    updated_count = 0
    
    # Obtener la fecha y hora actual
    current_time = datetime.now(timezone.utc)
    
    # Procesar los resultados e insertar/actualizar en MongoDB
    for row in results:
        # Convertir los tipos de datos
        row['Id_Producto'] = int(row['Id_Producto'])
        row['Id_Unidad'] = int(row['Id_Unidad'])
        row['Desde'] = int(row['Desde'])
        row['Hasta'] = int(row['Hasta'])
        row['Precio'] = Decimal128(str(row['Precio']))  # Convertir a Decimal128 para precisión
        row['Factor'] = int(row['Factor'])
        row['Canal'] = str(row['Canal'])
        row['isActive'] = row['isActive'] == 'True'
        row['clave_compuesta'] = str(row['clave_compuesta'])
        
        # Crear un filtro basado en campos clave
        filter_query = {
            'Id_Producto': row['Id_Producto'],
            'Id_Unidad': row['Id_Unidad'],
            'Canal': row['Canal'],
            'Desde': row['Desde'],
            'Hasta': row['Hasta']
        }
        
        # Preparar la actualización
        update_data = row.copy()
        update_data['updated_at'] = current_time
        
        # Intentar actualizar el documento existente
        result = mongo_collection.update_one(
            filter_query,
            {'$set': update_data},
            upsert=True  # Crear si no existe
        )
        
        # Contar inserciones y actualizaciones
        if result.matched_count > 0:
            updated_count += 1
        elif result.upserted_id:
            # Si es una nueva inserción, añadir el campo create
            mongo_collection.update_one(
                {'_id': result.upserted_id},
                {'$set': {'created_at': current_time}}
            )
            inserted_count += 1
    
    print(f"Proceso ETL finalizado lista precios.")
    print(f"Se actualizaron {updated_count} documentos y se insertaron {inserted_count} nuevos registros en MongoDB.")
    print(f"Total de registros procesados: {len(results)}")

if __name__ == "__main__":
    etl_process_lista_precios_pg()