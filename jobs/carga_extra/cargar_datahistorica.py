import pyodbc
import pymongo
from datetime import datetime, timezone
from bson.decimal128 import Decimal128
import logging

# Configuración de logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Configuración de la conexión a SQL Server
sql_server_conn_str = 'DRIVER={SQL Server};SERVER=192.168.2.72;DATABASE=digalimentarep2;UID=Test10;PWD=Peru2023'

# Configuración de la conexión a MongoDB
mongo_client = pymongo.MongoClient("mongodb://192.168.2.49:27020/")
mongo_db = mongo_client["tradde-mixtos"]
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
    WHERE (Cp.Fecha >= '{fecha_inicio}') AND (cp.Fecha <= '{fecha_fin}')
        AND Cp.Anulado = 0 
        --AND Producto.IDProveedor = 90005  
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
    WHERE (Cp.Fecha >= '{fecha_inicio}') AND (cp.Fecha <= '{fecha_fin}') 
        AND Cp.Anulado = 0 
        --AND Producto.IDProveedor = 90005  
    GROUP BY Cp.IDPersona, ProductoServicio.IDClaseProductoServicio, cp.Fecha, CpDistribucion.IDFuerzaVentas
) AS ventas
ORDER BY ventas.fecha ASC
'''

def etl_process(fecha_inicio, fecha_fin):
    logging.info(f"Proceso ETL cargar datahistorica comenzando... Fecha inicio: {fecha_inicio}, Fecha fin: {fecha_fin}")
    
    try:
        # Formatear la consulta SQL con las fechas proporcionadas
        formatted_query = sql_query.format(fecha_inicio=fecha_inicio, fecha_fin=fecha_fin)
        
        # Conexión a SQL Server y ejecución de la consulta
        with pyodbc.connect(sql_server_conn_str) as conn:
            cursor = conn.cursor()
            cursor.execute(formatted_query)
            
            # Obtener los resultados
            columns = [column[0] for column in cursor.description]
            results = [dict(zip(columns, row)) for row in cursor.fetchall()]
        
        # Eliminar todos los documentos existentes en la colección de MongoDB
        mongo_collection.delete_many({})
        
        # Insertar los nuevos documentos en MongoDB
        current_time = datetime.now(timezone.utc)
        documents_to_insert = []
        for row in results:
            # Convertir los tipos de datos
            row['IDCliente'] = int(row['IDCliente'])
            row['IDVegaLinea'] = int(row['IDVegaLinea'])
            row['IDFuerzaventa'] = int(row['IDFuerzaventa'])
            # Convertir la fecha de string a datetime
            row['fecha'] = datetime.strptime(row['fecha'], '%Y-%m-%d').replace(tzinfo=timezone.utc)
            row['venta'] = float(row['venta'])
            row['update'] = current_time
            row['create'] = current_time
            documents_to_insert.append(row)
        
        if documents_to_insert:
            mongo_collection.insert_many(documents_to_insert)
        
        logging.info(f"Proceso ETL finalizado cargadatahistorica. Se insertaron {len(documents_to_insert)} documentos en MongoDB.")
    except Exception as e:
        logging.error(f"Error en el proceso ETL: {str(e)}")
        raise

if __name__ == "__main__":
    # Ejemplo: pasar rango de fechas
    etl_process("2025-09-01", "2025-09-03")