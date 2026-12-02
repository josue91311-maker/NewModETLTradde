import pyodbc
import pymongo
from datetime import datetime, timezone
from bson.decimal128 import Decimal128

# Configuración de la conexión a SQL Server
sql_server_conn_str = 'DRIVER={SQL Server};SERVER=192.168.2.36;DATABASE=distribucion;UID=Test10;PWD=Peru2023'

# Configuración de la conexión a MongoDB
mongo_client = pymongo.MongoClient("mongodb://192.168.2.49:27017/")
mongo_db = mongo_client["analytics-b2b"]
mongo_collection = mongo_db["ventashistoricopedidos"]

# La consulta SQL (sin cambios)
sql_query = '''
SELECT 
    ventas.IDPersona AS IDCliente,
    ventas.IDClaseProductoServicio AS IDVegaLinea,
    ventas.IDFuerzaVentas AS IDFuerzaventa,
    ventas.Fecha AS fecha,
    ventas.venta AS venta 
FROM (
    SELECT 
        Cp.IDPersona,
        ProductoServicio.IDClaseProductoServicio,
        cp.Fecha AS fecha,
        CpDistribucion.IDFuerzaVentas,
        SUM(ISNULL(ItemCp.Total, 0)) AS venta
    FROM SVBD7524.DIGALIMENTA41.dbo.Cp WITH (NOLOCK)
    INNER JOIN SVBD7524.DIGALIMENTA41.dbo.CpVenta WITH (NOLOCK) ON Cp.PKID = CpVenta.PKID
    INNER JOIN SVBD7524.DIGALIMENTA41.dbo.CpDistribucion WITH (NOLOCK) ON Cp.PKID = CpDistribucion.PKID 
    INNER JOIN SVBD7524.DIGALIMENTA41.dbo.ItemCp WITH (NOLOCK) ON Cp.PKID = ItemCp.IDCp
    INNER JOIN SVBD7524.DIGALIMENTA41.dbo.ItemProducto WITH (NOLOCK) ON ItemCp.PKID = ItemProducto.PKID
    INNER JOIN SVBD7524.DIGALIMENTA41.dbo.Producto WITH (NOLOCK) ON ItemProducto.IDProducto = Producto.PKID
    INNER JOIN SVBD7524.DIGALIMENTA41.dbo.ProductoServicio WITH (NOLOCK) ON Producto.PKID = ProductoServicio.PKID
    WHERE (Cp.Fecha >= '2024/07/01') AND (cp.Fecha <= CONVERT(DATE, GETDATE()))
        AND Cp.Anulado = 0 
        AND Producto.IDProveedor = 90005  
    GROUP BY Cp.IDPersona, ProductoServicio.IDClaseProductoServicio, Cp.Fecha, CpDistribucion.IDFuerzaVentas

    UNION ALL

    SELECT 
        Cp.IDPersona,
        ProductoServicio.IDClaseProductoServicio,
        cp.Fecha AS fecha,
        CpDistribucion.IDFuerzaVentas,
        SUM(ISNULL(ItemCp.Total, 0)) * -1 AS venta
    FROM SVBD7524.DIGALIMENTA41.dbo.Cp WITH (NOLOCK)
    INNER JOIN SVBD7524.DIGALIMENTA41.dbo.NotaCredito WITH (NOLOCK) ON Cp.PKID = NotaCredito.PKID
    INNER JOIN SVBD7524.DIGALIMENTA41.dbo.CpDistribucion WITH (NOLOCK) ON Cp.PKID = CpDistribucion.PKID
    INNER JOIN SVBD7524.DIGALIMENTA41.dbo.ItemCp WITH (NOLOCK) ON Cp.PKID = ItemCp.IDCp
    INNER JOIN SVBD7524.DIGALIMENTA41.dbo.ItemProducto WITH (NOLOCK) ON ItemCp.PKID = ItemProducto.PKID
    INNER JOIN SVBD7524.DIGALIMENTA41.dbo.Producto WITH (NOLOCK) ON ItemProducto.IDProducto = Producto.PKID
    INNER JOIN SVBD7524.DIGALIMENTA41.dbo.ProductoServicio WITH (NOLOCK) ON Producto.PKID = ProductoServicio.PKID
    WHERE (Cp.Fecha >= '2024/07/01') AND (cp.Fecha <= '2024/08/06') 
        AND Cp.Anulado = 0 
        AND Producto.IDProveedor = 90005  
    GROUP BY Cp.IDPersona, ProductoServicio.IDClaseProductoServicio, cp.Fecha, CpDistribucion.IDFuerzaVentas
) AS ventas
ORDER BY ventas.fecha ASC
'''

def etl_process():
    print("Proceso ETL comenzando...")
    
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
    
    # Eliminar todos los documentos existentes en la colección de MongoDB
    mongo_collection.delete_many({})
    
    # Insertar los nuevos documentos en MongoDB
    current_time = datetime.now(timezone.utc)
    for row in results:
        # Convertir los tipos de datos
        row['IDCliente'] = int(row['IDCliente'])
        row['IDVegaLinea'] = int(row['IDVegaLinea'])
        row['IDFuerzaventa'] = int(row['IDFuerzaventa'])
        
        # Convertir la fecha de string a datetime
        row['fecha'] = datetime.strptime(row['fecha'], '%Y-%m-%d').replace(tzinfo=timezone.utc)
        
        row['venta'] = float(row['venta'])  # Convertir a Decimal128 para precisión
        
        row['update'] = current_time
        row['create'] = current_time
        
        mongo_collection.insert_one(row)
    
    print(f"Proceso ETL finalizado. Se insertaron {len(results)} documentos en MongoDB.")

if __name__ == "__main__":
    etl_process()