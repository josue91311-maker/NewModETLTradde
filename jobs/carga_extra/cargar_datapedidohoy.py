# Importación de librerías necesarias
import pyodbc  # Para conectar con SQL Server
import pymongo  # Para conectar con MongoDB
from datetime import datetime, timezone  # Para manejar fechas y zonas horarias
import logging  # Para registrar eventos y errores
import pandas as pd  # Para manejar datos en formato tabular

# Configuración de la conexión a SQL Server
sql_server_conn_str = 'DRIVER={SQL Server};SERVER=192.168.2.16;DATABASE=digalimenta41;UID=Test10;PWD=Peru2023'

# Configuración de la conexión a MongoDB
mongo_client = pymongo.MongoClient("mongodb://192.168.2.49:27020/")
mongo_db = mongo_client["tradde-mixtos"]
main_collection = mongo_db["ventashoypedidos"]

# La consulta SQL actualizada para obtener los datos de ventas
sql_query = '''
SELECT 
    cast(Cp.IDPersona as varchar(20)) +'-'+cast(ProductoServicio.IDClaseProductoServicio as varchar(20))+'-'+ 
    cast(CpDistribucion.IDFuerzaVentas  as varchar(20)) as llave,
    Cp.IDPersona AS IDCliente,
    ProductoServicio.IDClaseProductoServicio AS IDVegaLinea,
    CpDistribucion.IDFuerzaVentas AS IDFuerzaventa,
    Cp.Fecha AS fecha,
    SUM(ISNULL(ItemCp.Total, 0)) AS venta
FROM SVBD7524.DIGALIMENTA41.dbo.Cp WITH (NOLOCK)
INNER JOIN SVBD7524.DIGALIMENTA41.dbo.Pedido WITH (NOLOCK) ON Cp.PKID = Pedido.PKID
INNER JOIN SVBD7524.DIGALIMENTA41.dbo.CpDistribucion WITH (NOLOCK) ON CpDistribucion.PKID = Pedido.PKID
INNER JOIN SVBD7524.DIGALIMENTA41.dbo.ItemCp WITH (NOLOCK) ON Cp.PKID = ItemCp.IDCp
INNER JOIN SVBD7524.DIGALIMENTA41.dbo.ItemProducto WITH (NOLOCK) ON ItemCp.PKID = ItemProducto.PKID
INNER JOIN SVBD7524.DIGALIMENTA41.dbo.Producto WITH (NOLOCK) ON ItemProducto.IDProducto = Producto.PKID
INNER JOIN SVBD7524.DIGALIMENTA41.dbo.ProductoServicio WITH (NOLOCK) ON Producto.PKID = ProductoServicio.PKID
WHERE 
    (Cp.Fecha >= CONVERT(DATE, GETDATE()))
    AND Cp.Anulado = 0 
    AND Producto.IDProveedor = 90005 
GROUP BY 
    cast(Cp.IDPersona as varchar(20)) +'-'+cast(ProductoServicio.IDClaseProductoServicio as varchar(20))+'-'+ 
    cast(CpDistribucion.IDFuerzaVentas  as varchar(20)),
    Cp.IDPersona,
    ProductoServicio.IDClaseProductoServicio,
    Cp.Fecha,
    CpDistribucion.IDFuerzaVentas
ORDER BY llave
OFFSET {offset} ROWS
FETCH NEXT {batch_size} ROWS ONLY
'''

def etl_process_datahoy():
    """
    Función principal que ejecuta el proceso ETL para actualizar los datos de ventas diarias.
    """
    print("Iniciando proceso ETL VentasHoyPedidos...")
    logging.info("Proceso ETL VentasHoyPedidos comenzando...")
    
    try:
        # Crear una colección temporal con nombre único
        temp_collection_name = f"temp_ventashoypedidos_{datetime.now().strftime('%Y%m%d%H%M%S')}"
        temp_collection = mongo_db[temp_collection_name]
        print(f"Colección temporal creada: {temp_collection_name}")

        offset = 0
        batch_size = 10000
        total_records = 0

        with pyodbc.connect(sql_server_conn_str) as conn:
            print("Conexión establecida con SQL Server")
            while True:
                # Formatear la consulta SQL con offset y batch_size para paginación
                formatted_query = sql_query.format(offset=offset, batch_size=batch_size)
                
                # Leer datos en un DataFrame
                df = pd.read_sql_query(formatted_query, conn)
                
                if df.empty:
                    print("No se encontraron más registros. Proceso de extracción completado.")
                    logging.info("No se encontraron más registros. Proceso completado.")
                    break
                
                print(f"Procesando lote de {len(df)} registros...")
                logging.info(f"Procesando {len(df)} registros...")
                
                # Convertir el DataFrame a una lista de diccionarios
                records = df.to_dict('records')
                
                # Procesar cada registro
                for record in records:
                    # Convertir los tipos de datos
                    record['IDCliente'] = int(record['IDCliente'])
                    record['IDVegaLinea'] = int(record['IDVegaLinea'])
                    record['IDFuerzaventa'] = int(record['IDFuerzaventa'])
                    record['fecha'] = datetime.strptime(str(record['fecha']), '%Y-%m-%d').replace(tzinfo=timezone.utc)
                    record['venta'] = float(record['venta'])
                    record['update'] = datetime.now(timezone.utc) 
                    
                    # Usar la llave como _id en MongoDB
                    record['_id'] = record.pop('llave')
                
                # Insertar o actualizar los registros en la colección temporal
                result = temp_collection.bulk_write([
                    pymongo.UpdateOne({'_id': record['_id']}, {'$set': record}, upsert=True)
                    for record in records
                ])
                
                print(f"Registros insertados/actualizados: {result.upserted_count + result.modified_count}")
                
                # Actualizar el contador de registros
                total_records += len(records)
                print(f"Total de registros procesados hasta ahora: {total_records}")
                logging.info(f"{len(records)} registros procesados en la colección temporal.")
                
                # Incrementar el offset para la siguiente iteración
                offset += batch_size

        # Verificar si la colección temporal tiene datos
        temp_count = temp_collection.count_documents({})
        print(f"Registros en la colección temporal: {temp_count}")
        if temp_count > 0:
            # Renombrar colecciones de forma atómica
            old_collection_name = f"old_ventashoypedidos_{datetime.now().strftime('%Y%m%d%H%M%S')}"
            
            # Renombrar la colección principal actual a old_collection
            main_collection.rename(old_collection_name)
            print(f"Colección principal renombrada a: {old_collection_name}")
            
            # Renombrar la colección temporal a la colección principal
            temp_collection.rename("ventashoypedidos")
            print("Colección temporal renombrada a 'ventashoypedidos'")
            
            logging.info("Actualización completada. La nueva colección está ahora en producción.")
            
            # Eliminar la colección antigua
            mongo_db[old_collection_name].drop()
            print(f"Colección antigua {old_collection_name} eliminada")
        else:
            print("La colección temporal está vacía. No se realizó ninguna actualización.")
            logging.warning("La colección temporal está vacía. No se realizó ninguna actualización.")
            temp_collection.drop()

        print(f"Proceso ETL finalizado. Total de registros procesados: {total_records}")
        logging.info(f"Proceso ETL finalizado. Total de registros procesados: {total_records}")

    except Exception as e:
        print(f"Error en el proceso ETL: {str(e)}")
        logging.error(f"Error en el proceso ETL: {str(e)}")
        # En caso de error, asegurarse de que la colección temporal sea eliminada
        if 'temp_collection' in locals():
            temp_collection.drop()
            print(f"Colección temporal {temp_collection_name} eliminada debido a un error")
        raise

if __name__ == "__main__":
    etl_process_datahoy()