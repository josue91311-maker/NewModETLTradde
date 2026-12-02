# import pyodbc
# import pymongo
# from datetime import datetime, timezone
# import logging
# from pymongo import UpdateOne

# class StockRadarSync:
#     def __init__(self):
#         # Conexiones
#         self.sql_server_conn_str = 'DRIVER={SQL Server};SERVER=192.168.2.16;DATABASE=Digalimenta41;UID=Test10;PWD=Peru2023'
#         self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
#         self.mongo_db = self.mongo_client['tradde-mixtos']
#         self.mongo_collection = self.mongo_db['nestle_radar_stock']

#         self.sql_query = '''
#             SELECT 
#                 ProductoServicio.pkid as ID_Producto,
#                 Sucursal.PKID AS IDSucursal,
#                 ProductoAlmacen.StockFisico as StockUnidad,
#                 CASE 
#                     WHEN ProductoServicio.Activo = 1 THEN 'True' 
#                     ELSE 'False' 
#                 END as isActive,
#                 CAST(ProductoServicio.pkid AS varchar(40)) + '_' + CAST(Sucursal.PKID AS varchar(40)) as clave_compuesta
#             FROM
#                 Almacen, Persona, Producto, ProductoAlmacen, ProductoServicio, Sucursal, ClaseProductoServicio
#             WHERE 
#                 ProductoServicio.PKID = Producto.PKID AND 
#                 Producto.IDProveedor = Persona.PKID AND 
#                 ProductoServicio.IDClaseProductoServicio = ClaseProductoServicio.PKID AND 
#                 ProductoServicio.PKID = ProductoAlmacen.IDProducto AND 
#                 ProductoAlmacen.IDAlmacen = Almacen.PKID AND 
#                 Almacen.IDSucursal = Sucursal.PKID AND 
#                 (Almacen.Nombre in ('ALMACEN CENTRAL NORTE','ALMACEN CENTRAL CENTRO','ALMACEN CENTRAL ESTE','ALMACEN CENTRAL SUR','ALMACEN CENTRAL PRINCIPAL','ALMACEN CENTRAL HUAURA'))
#         '''

#     def ejecutar_sincronizacion(self):
#         logging.info("Iniciando sincronización de stock...")
#         try:
#             conn = pyodbc.connect(self.sql_server_conn_str)
#             cursor = conn.cursor()
#             cursor.execute(self.sql_query)

#             columns = [col[0] for col in cursor.description]
#             rows = cursor.fetchall()
#             conn.close()

#             bulk_ops = []
#             current_time = datetime.now(timezone.utc)

#             for row in rows:
#                 record = dict(zip(columns, row))
#                 record['ID_Producto'] = int(record['ID_Producto'])
#                 record['IDSucursal'] = int(record['IDSucursal'])
#                 record['StockUnidad'] = int(record['StockUnidad'])
#                 record['isActive'] = record['isActive'] == 'True'
#                 record['update'] = current_time

#                 filter_query = {
#                     "ID_Producto": record['ID_Producto'],
#                     "IDSucursal": record['IDSucursal']
#                 }
#                 update_data = {"$set": record, "$setOnInsert": {"create": current_time}}

#                 bulk_ops.append(UpdateOne(filter_query, update_data, upsert=True))

#             if bulk_ops:
#                 result = self.mongo_collection.bulk_write(bulk_ops, ordered=False)
#                 logging.info(f"Documentos modificados: {result.modified_count}, insertados: {len(result.upserted_ids)}")

#             self.mongo_collection.create_index([("ID_Producto", 1), ("IDSucursal", 1)])
#             logging.info(f"Sincronización completada. Total procesados: {len(rows)}")
#             print(f"Sincronización completada. Total procesados: {len(rows)}")
#         except Exception as e:
#             logging.error(f"Error en sincronización de stock: {str(e)}")

# # Para ejecutar directamente
# if __name__ == '__main__':
#     sync = StockRadarSync()
#     sync.ejecutar_sincronizacion()



import os
import logging
import time
from datetime import datetime, timezone

import pyodbc
import pymongo
from pymongo import UpdateOne

# ----------------------------------------------------------------------------
# Logging
# ----------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("StockRadarSync")

# Tamaño de lote para bulk_write. Con miles de filas, mandarlo todo en un solo
# bulk_write puede generar payloads enormes y timeouts. Se procesa en bloques.
BATCH_SIZE = 2000


class StockRadarSync:
    def __init__(self):
        # Conexiones (credenciales configurables por variable de entorno,
        # con el mismo valor por defecto que ya usabas para no romper nada)
        self.sql_server_conn_str = (
            f"DRIVER={{SQL Server}};"
            f"SERVER={os.getenv('SQL_SERVER', '192.168.2.16')};"
            f"DATABASE={os.getenv('SQL_DATABASE', 'Digalimenta41')};"
            f"UID={os.getenv('SQL_UID', 'Test10')};"
            f"PWD={os.getenv('SQL_PWD', 'Peru2023')}"
        )
        self.mongo_uri = os.getenv('MONGO_URI', 'mongodb://192.168.2.49:27020')

        # Cliente de Mongo se crea una sola vez y se reutiliza (pool de conexiones)
        self.mongo_client = pymongo.MongoClient(self.mongo_uri)
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.mongo_collection = self.mongo_db['nestle_radar_stock']

        # JOIN explícito en vez de coma + WHERE: mismo resultado, pero el
        # optimizador de SQL Server lo procesa de forma más predecible y es
        # más fácil de leer/mantener. Se pide directamente el bit "Activo"
        # (sin CASE a texto) para evitar el viaje de ida y vuelta string -> bool.
        self.sql_query = '''
            SELECT
                ProductoServicio.pkid            AS ID_Producto,
                Sucursal.PKID                    AS IDSucursal,
                ProductoAlmacen.StockFisico       AS StockUnidad,
                ProductoServicio.Activo           AS isActive
            FROM ProductoServicio
            INNER JOIN Producto
                ON ProductoServicio.PKID = Producto.PKID
            INNER JOIN Persona
                ON Producto.IDProveedor = Persona.PKID
            INNER JOIN ClaseProductoServicio
                ON ProductoServicio.IDClaseProductoServicio = ClaseProductoServicio.PKID
            INNER JOIN ProductoAlmacen
                ON ProductoServicio.PKID = ProductoAlmacen.IDProducto
            INNER JOIN Almacen
                ON ProductoAlmacen.IDAlmacen = Almacen.PKID
            INNER JOIN Sucursal
                ON Almacen.IDSucursal = Sucursal.PKID
            WHERE Almacen.Nombre IN (
                'ALMACEN CENTRAL NORTE',
                'ALMACEN CENTRAL CENTRO',
                'ALMACEN CENTRAL ESTE',
                'ALMACEN CENTRAL SUR',
                'ALMACEN CENTRAL PRINCIPAL',
                'ALMACEN CENTRAL HUAURA'
            )
        '''

    def _asegurar_indice(self):
        """Crea el índice compuesto si no existe. Es idempotente y barato
        cuando ya existe, pero solo se llama una vez al inicio (no en cada
        fila ni después de cada sync innecesariamente).

        No se pasa 'name' explícito: la colección ya tenía este índice
        creado con el nombre por defecto (ID_Producto_1_IDSucursal_1).
        Si aquí se pide el mismo índice con un nombre distinto, MongoDB
        lo rechaza con IndexOptionsConflict (código 85)."""
        try:
            self.mongo_collection.create_index(
                [("ID_Producto", 1), ("IDSucursal", 1)]
            )
        except pymongo.errors.OperationFailure as e:
            if e.code == 85:  # IndexOptionsConflict: ya existe, no es un error real
                logger.debug("El índice compuesto ya existe, se omite la creación.")
            else:
                raise

    def _obtener_filas_sql(self):
        """Abre conexión, ejecuta la consulta y devuelve columnas + filas.
        Usa 'with' para garantizar el cierre de conexión aunque falle algo."""
        with pyodbc.connect(self.sql_server_conn_str) as conn:
            cursor = conn.cursor()
            cursor.execute(self.sql_query)
            columns = [col[0] for col in cursor.description]
            rows = cursor.fetchall()
            return columns, rows

    @staticmethod
    def _fila_a_documento(columns, row, current_time):
        """Convierte una fila SQL en el documento Mongo, con el mismo
        formato de salida que el script original (mismos campos y tipos)."""
        record = dict(zip(columns, row))
        id_producto = int(record['ID_Producto'])
        id_sucursal = int(record['IDSucursal'])

        record['ID_Producto'] = id_producto
        record['IDSucursal'] = id_sucursal
        record['StockUnidad'] = int(record['StockUnidad'])
        # Activo llega como bit (0/1) directo de SQL Server -> bool sin pasar por string
        record['isActive'] = bool(record['isActive'])
        # clave_compuesta se arma en Python (evita concatenar strings en SQL)
        record['clave_compuesta'] = f"{id_producto}_{id_sucursal}"
        record['update'] = current_time

        filtro = {"ID_Producto": id_producto, "IDSucursal": id_sucursal}
        return UpdateOne(
            filtro,
            {"$set": record, "$setOnInsert": {"create": current_time}},
            upsert=True
        )

    def _bulk_write_por_lotes(self, ops):
        """Ejecuta bulk_write en bloques de BATCH_SIZE para evitar payloads
        gigantes y timeouts cuando hay muchas filas."""
        total_modificados = 0
        total_insertados = 0

        for i in range(0, len(ops), BATCH_SIZE):
            lote = ops[i:i + BATCH_SIZE]
            resultado = self.mongo_collection.bulk_write(lote, ordered=False)
            total_modificados += resultado.modified_count
            total_insertados += len(resultado.upserted_ids)

        return total_modificados, total_insertados

    def ejecutar_sincronizacion(self):
        logger.info("Iniciando sincronización de stock...")
        inicio = time.perf_counter()

        try:
            columns, rows = self._obtener_filas_sql()
        except Exception as e:
            logger.error(f"Error al consultar SQL Server: {e}")
            return

        if not rows:
            logger.info("La consulta no devolvió filas. Nada que sincronizar.")
            return

        current_time = datetime.now(timezone.utc)
        bulk_ops = [self._fila_a_documento(columns, row, current_time) for row in rows]

        try:
            self._asegurar_indice()
            modificados, insertados = self._bulk_write_por_lotes(bulk_ops)
        except Exception as e:
            logger.error(f"Error en sincronización hacia MongoDB: {e}")
            return

        duracion = time.perf_counter() - inicio
        mensaje = (
            f"Sincronización completada en {duracion:.2f}s. "
            f"Total procesados: {len(rows)}, "
            f"modificados: {modificados}, insertados: {insertados}"
        )
        logger.info(mensaje)
        print(mensaje)


if __name__ == '__main__':
    sync = StockRadarSync()
    sync.ejecutar_sincronizacion()