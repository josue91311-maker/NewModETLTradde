import pyodbc
import pymongo
from datetime import datetime, timezone

# Configuración de la conexión a SQL Server
sql_server_conn_str = 'DRIVER={SQL Server};SERVER=192.168.2.50;DATABASE=distribucion;UID=Test10;PWD=Peru2023'

# Configuración de la conexión a MongoDB
mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
mongo_db = mongo_client['tradde-mixtos']
mongo_collection = mongo_db['nestle_radar_stock']

# La consulta SQL
sql_query = '''

SELECT 
    ProductoServicio.pkid as ID_Producto,
    Sucursal.PKID AS 'IDSucursal',
    ProductoAlmacen.StockFisico as StockUnidad,
    case 
    when ProductoServicio.Activo=1 then  'True' 
    else 'False' end 
    as 'isActive',
	cast(ProductoServicio.pkid as varchar(40))+'_'+cast(Sucursal.PKID as varchar(40)) as clave_compuesta
FROM
    SVBD7524.digalimenta41.dbo.Almacen Almacen, 
    SVBD7524.digalimenta41.dbo.Persona Persona, 
    SVBD7524.digalimenta41.dbo.Producto Producto, 
    SVBD7524.digalimenta41.dbo.ProductoAlmacen ProductoAlmacen,
    SVBD7524.digalimenta41.dbo.ProductoServicio ProductoServicio, 
    SVBD7524.digalimenta41.dbo.Sucursal Sucursal,SVBD7524.digalimenta41.dbo.ClaseProductoServicio ClaseProductoServicio
WHERE ProductoServicio.PKID = Producto.PKID AND 
    Producto.IDProveedor = Persona.PKID AND ProductoServicio.IDClaseProductoServicio =
    ClaseProductoServicio.PKID  AND ProductoServicio.PKID = ProductoAlmacen.IDProducto 
    AND ProductoAlmacen.IDAlmacen = Almacen.PKID AND Almacen.IDSucursal = Sucursal.PKID
    AND (Almacen.Nombre in ('ALMACEN CENTRAL PRINCIPAL','ALMACEN CENTRAL CENTRO','ALMACEN CENTRAL ESTE','ALMACEN CENTRAL SUR','ALMACEN CENTRAL HUAURA'))

'''

def etl_process_stock():
    print("Proceso ETL comenzando...")
    
    # Extraer datos de SQL Server
    conn = pyodbc.connect(sql_server_conn_str)
    cursor = conn.cursor()
    cursor.execute(sql_query)
    
    columns = [column[0] for column in cursor.description]
    results = []
    for row in cursor.fetchall():
        results.append(dict(zip(columns, row)))
    
    conn.close()
    
    # Preparar operaciones bulk
    bulk_operations = []
    current_time = datetime.now(timezone.utc)
    existing_keys = set()
    
    for row in results:
        # Convertir tipos de datos
        row['ID_Producto'] = int(row['ID_Producto'])
        row['IDSucursal'] = int(row['IDSucursal'])
        row['StockUnidad'] = int(row['StockUnidad'])
        row['isActive'] = row['isActive'] == 'True'
        
        row['update'] = current_time
        
        # Crear clave única
        key = f"{row['ID_Producto']}_{row['IDSucursal']}"
        existing_keys.add(key)
        
        # Agregar operación de actualización o inserción
        filter_query = {
            "ID_Producto": row['ID_Producto'],
            "IDSucursal": row['IDSucursal']
        }
        
        # Para nuevos documentos, añadir fecha de creación
        update_data = {"$set": row}
        update_data["$setOnInsert"] = {"create": current_time}
        
        bulk_operations.append(
            pymongo.UpdateOne(filter_query, update_data, upsert=True)
        )
    
    # Ejecutar todas las operaciones en bulk
    if bulk_operations:
        result = mongo_collection.bulk_write(bulk_operations, ordered=False)
        print(f"Documentos modificados: {result.modified_count}, insertados: {result.upserted_count}")
    
    # Crear índices si no existen
    mongo_collection.create_index([("ID_Producto", 1), ("IDSucursal", 1)])
    
    print(f"Proceso ETL finalizado. Se procesaron {len(results)} documentos.")

if __name__ == "__main__":
    etl_process_stock()