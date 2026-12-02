import pyodbc
import pymongo
import logging
import pandas as pd
from datetime import datetime, timezone
from bson.decimal128 import Decimal128

class cargarcantidadpromo:
    def ejecutar_respaldo(self):
        logging.info("Proceso ETL cargar cantidad promo comenzando...")
        print("Proceso ETL cargar cantidad promo comenzando...")

        # Configuración de la conexión a SQL Server
        sql_server_conn_str = 'DRIVER={SQL Server};SERVER=192.168.2.16;DATABASE=Digalimenta41;UID=Test10;PWD=Peru2023'

        # Configuración de la conexión a MongoDB
        mongo_client = pymongo.MongoClient("mongodb://192.168.2.49:27020/")
        mongo_db = mongo_client["tradde-mixtos"]
        main_collection = mongo_db["acumuladobonificaciones"]

        # Consulta SQL
        sql_query = '''
            SELECT 
                cast(Cp.IDPersona as varchar(20))+'-'+cast(DefinicionBonificacion.PKID as varchar(20))+'-'+cast(ItemProducto.IDProducto as varchar(20)) as llave,
                Cp.IDPersona as IDCliente,
                ItemProducto.IDProducto as IDVegaProducto,
                rtrim(DefinicionBonificacion.Codigo) as Codigopromocion,
                SUM(ISNULL(ItemCp.Cantidad, 0)) AS cantidad,
                cp.fecha as fecha
            FROM Pedido WITH (nolock)
            INNER JOIN Cp WITH (nolock) ON Pedido.PKID = Cp.PKID
            INNER JOIN itemCp WITH (nolock) ON ItemCp.IDCp = Cp.PKID 
            INNER JOIN ItemPedido WITH (nolock) ON ItemPedido.PKID = ItemCp.PKID
            INNER JOIN ItemProducto WITH (nolock) ON ItemProducto.PKID = ItemCp.PKID
            INNER JOIN DefinicionBonificacion WITH (nolock) ON DefinicionBonificacion.PKID = ItemPedido.IDDefinicionBonificacion
            WHERE 
                Cp.Fecha >= DATEADD(MONTH, -1, DATEFROMPARTS(YEAR(GETDATE()), MONTH(GETDATE()), 1))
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

        try:
            # Crear una colección temporal con nombre único
            temp_collection_name = f"temp_acumuladobonificaciones_{datetime.now().strftime('%Y%m%d%H%M%S')}"
            temp_collection = mongo_db[temp_collection_name]

            offset = 0
            batch_size = 10000
            total_records = 0

            with pyodbc.connect(sql_server_conn_str) as conn:
                while True:
                    formatted_query = sql_query.format(offset=offset, batch_size=batch_size)
                    df = pd.read_sql_query(formatted_query, conn)

                    if df.empty:
                        logging.info("No se encontraron más registros. Proceso completado.")
                        print("No se encontraron más registros. Proceso completado.")
                        break

                    logging.info(f"Procesando {len(df)} registros...")
                    print(f"Procesando {len(df)} registros...")
                    records = df.to_dict('records')

                    for record in records:
                        record['IDCliente'] = int(record['IDCliente'])
                        record['IDVegaProducto'] = int(record['IDVegaProducto'])
                        record['Codigopromocion'] = str(record['Codigopromocion'])
                        record['cantidad'] = float(record['cantidad'])
                        record['fecha'] = pd.to_datetime(record['fecha']).replace(tzinfo=timezone.utc)
                        record['update'] = datetime.now(timezone.utc)

                    temp_collection.insert_many(records)

                    total_records += len(records)
                    logging.info(f"{len(records)} registros insertados en la colección temporal.")

                    offset += batch_size

            if temp_collection.count_documents({}) > 0:
                old_collection_name = f"old_acumuladobonificaciones_{datetime.now().strftime('%Y%m%d%H%M%S')}"
                main_collection.rename(old_collection_name)
                temp_collection.rename("acumuladobonificaciones")

                logging.info("Actualización completada. La nueva colección está ahora en producción.")
                print("Actualización completada. La nueva colección está ahora en producción.")
                mongo_db[old_collection_name].drop()
            else:
                logging.warning("La colección temporal está vacía. No se realizó ninguna actualización.")
                temp_collection.drop()

            logging.info(f"Proceso ETL finalizado. Total de registros procesados: {total_records}")
            print(f"Proceso ETL finalizado. Total de registros procesados: {total_records}")
        except Exception as e:
            logging.error(f"Error en el proceso ETL: {str(e)}")
            if 'temp_collection' in locals():
                temp_collection.drop()
            raise


# Uso del script
if __name__ == "__main__":
    sync = cargarcantidadpromo()
    sync.ejecutar_respaldo()