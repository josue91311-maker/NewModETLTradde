import pyodbc
import pymongo
from datetime import datetime, timezone
from bson.decimal128 import Decimal128
import logging
import pandas as pd

# Configuración de la conexión a SQL Server
sql_server_conn_str = 'DRIVER={SQL Server};SERVER=192.168.2.50;DATABASE=distribucion;UID=Test10;PWD=Peru2023'
# Configuración de la conexión a MongoDB
mongo_client = pymongo.MongoClient("mongodb://192.168.2.49:27020/")
mongo_db = mongo_client["tradde-mixtos"]
main_collection = mongo_db["acumuladobonificaciones"]

# La consulta SQL actualizada
sql_query = '''
    											
SELECT 
        cast(Cp.IDPersona as varchar(20))+'-'+cast(DefinicionBonificacion.PKID as varchar(20))+'-'+cast(ItemProducto.IDProducto as varchar(20)) as llave,
        Cp.IDPersona as IDCliente,
        ItemProducto.IDProducto as IDVegaProducto,
        rtrim(DefinicionBonificacion.Codigo) as Codigopromocion,
        SUM(ISNULL(ItemCp.Cantidad, 0)) AS cantidad,
        cp.fecha as fecha
    FROM SVBD7524.digalimenta41.dbo.Pedido WITH (nolock)
    INNER JOIN SVBD7524.digalimenta41.dbo.Cp WITH (nolock) ON Pedido.PKID = Cp.PKID
    INNER JOIN SVBD7524.digalimenta41.dbo.ItemCp WITH (nolock) ON ItemCp.IDCp = Cp.PKID 
    INNER JOIN SVBD7524.digalimenta41.dbo.ItemPedido WITH (nolock) ON ItemPedido.PKID = ItemCp.PKID
    INNER JOIN SVBD7524.digalimenta41.dbo.ItemProducto WITH (nolock) ON ItemProducto.PKID = ItemCp.PKID
    INNER JOIN SVBD7524.digalimenta41.dbo.DefinicionBonificacion WITH (nolock) ON DefinicionBonificacion.PKID = ItemPedido.IDDefinicionBonificacion
    WHERE 
        Cp.Fecha >= '{fecha_inicio}'
        AND Cp.Anulado = 0 
        AND ItemCp.Anulado = 0 
        AND Pedido.EstadoFacturacion in ('Total' ,'PENDIENTE')
        AND DefinicionBonificacion.Codigo LIKE '%%'
    GROUP BY 
        cast(Cp.IDPersona as varchar(20))+'-'+cast(DefinicionBonificacion.PKID as varchar(20))+'-'+cast(ItemProducto.IDProducto as varchar(20)),
        Cp.IDPersona,
        ItemProducto.IDProducto,
        DefinicionBonificacion.Codigo,
        cp.fecha
    ORDER BY llave
    OFFSET {offset} ROWS
    FETCH NEXT {batch_size} ROWS ONLY
'''

def etl_process_s(fecha_inicio):
    logging.info(f"Proceso ETL cargar cantidad promo comenzando... Fecha inicio: {fecha_inicio}")
    
    try:
        # Crear una colección temporal con nombre único
        temp_collection_name = f"temp_acumuladobonificaciones_{datetime.now().strftime('%Y%m%d%H%M%S')}"
        temp_collection = mongo_db[temp_collection_name]

        offset = 0
        batch_size = 10000
        total_records = 0

        with pyodbc.connect(sql_server_conn_str) as conn:
            while True:
                # Formatear la consulta SQL con las fechas, offset y batch_size
                formatted_query = sql_query.format(fecha_inicio=fecha_inicio, offset=offset, batch_size=batch_size)
                
                # Leer datos en un DataFrame
                df = pd.read_sql_query(formatted_query, conn)
                
                if df.empty:
                    logging.info("No se encontraron más registros. Proceso completado.")
                    break
                
                logging.info(f"Procesando {len(df)} registros...")
                
                # Convertir el DataFrame a una lista de diccionarios
                records = df.to_dict('records')
                
                # Procesar cada registro
                for record in records:
                    # Convertir los tipos de datos
                    record['IDCliente'] = int(record['IDCliente'])
                    record['IDVegaProducto'] = int(record['IDVegaProducto'])
                    record['Codigopromocion'] = str(record['Codigopromocion'])
                    record['cantidad'] = float(record['cantidad'])
                    record['fecha'] = datetime.strptime(str(record['fecha']), '%Y-%m-%d').replace(tzinfo=timezone.utc)
                    record['update'] = datetime.now(timezone.utc)
                
                # Insertar los registros en la colección temporal
                temp_collection.insert_many(records)
                
                # Actualizar el contador de registros
                total_records += len(records)
                logging.info(f"{len(records)} registros insertados en la colección temporal.")
                
                # Incrementar el offset
                offset += batch_size

        # Verificar si la colección temporal tiene datos
        if temp_collection.count_documents({}) > 0:
            # Renombrar colecciones de forma atómica
            old_collection_name = f"old_acumuladobonificaciones_{datetime.now().strftime('%Y%m%d%H%M%S')}"
            
            # Renombrar la colección principal actual a old_collection
            main_collection.rename(old_collection_name)
            
            # Renombrar la colección temporal a la colección principal
            temp_collection.rename("acumuladobonificaciones")
            
            logging.info("Actualización completada. La nueva colección está ahora en producción.")
            
            # Aquí puedes agregar lógica para eliminar la colección antigua después de un tiempo prudencial
            # Por ejemplo:
            mongo_db[old_collection_name].drop()
        else:
            logging.warning("La colección temporal está vacía. No se realizó ninguna actualización.")
            temp_collection.drop()

        logging.info(f"Proceso ETL finalizado. Resultados:")
        logging.info(f"Total de registros procesados: {total_records}")

    except Exception as e:
        logging.error(f"Error en el proceso ETL: {str(e)}")
        # En caso de error, asegurarse de que la colección temporal sea eliminada
        if 'temp_collection' in locals():
            temp_collection.drop()
        raise

# Ejemplo de uso
# etl_process_s('2023-01-01')