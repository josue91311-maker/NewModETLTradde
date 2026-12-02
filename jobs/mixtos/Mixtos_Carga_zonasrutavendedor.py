import psycopg2
import pyodbc
import logging

class ZonaRutaVendedorSyncRadar:
    def __init__(self):
        # Configuración conexiones
        self.postgres_config = {
            'host': '34.31.168.85',
            'port': 5432,
            'database': 'postgres',
            'user': 'postgres',
            'password': 'forceplus$2024'
        }

        self.sqlserver_config = {
            'host': '192.168.2.72',
            'database': 'digalimentarep2',
            'user': 'Test10',
            'password': 'Peru2023'
        }

        # String de conexión SQL Server
        self.sql_server_conn_str = f"""
        DRIVER={{ODBC Driver 17 for SQL Server}};
        SERVER={self.sqlserver_config['host']};
        DATABASE={self.sqlserver_config['database']};
        UID={self.sqlserver_config['user']};
        PWD={self.sqlserver_config['password']};
        """

    def obtener_ids_postgres(self):
        """IDs activos en zona_ruta_vendedor"""
        try:
            conn = psycopg2.connect(**self.postgres_config)
            cursor = conn.cursor()
            cursor.execute("SELECT interface_id FROM gvd.zona_ruta_vendedor WHERE estado = true")
            ids = [str(r[0]).strip() for r in cursor.fetchall() if r[0]]
            cursor.close(); conn.close()
            logging.info(f"PostgreSQL - Total de registros activos: {len(ids)}")
            return set(ids)
        except Exception as e:
            logging.error(f"Error obteniendo IDs desde PostgreSQL: {e}")
            return set()

    def obtener_ids_sqlserver(self):
        """IDs en SQL Server (vista force_vZonaRutaVendedorInitial)"""
        try:
            conn = pyodbc.connect(self.sql_server_conn_str)
            cursor = conn.cursor()
            cursor.execute("SELECT PKID FROM [dbo].[force_vZonaRutaVendedorInitial]")
            ids = [str(r[0]).strip() for r in cursor.fetchall() if r[0]]
            cursor.close(); conn.close()
            logging.info(f"SQL Server - Total de registros obtenidos: {len(ids)}")
            return set(ids)
        except Exception as e:
            logging.error(f"Error obteniendo IDs desde SQL Server: {e}")
            return set()

    def obtener_datos_detallados_postgres(self, ids_faltantes):
        """Datos detallados de los faltantes"""
        if not ids_faltantes:
            logging.info("No hay IDs faltantes en PostgreSQL.")
            return []
        try:
            conn = psycopg2.connect(**self.postgres_config)
            cursor = conn.cursor()
            ids_str = "','".join(ids_faltantes)
            ids_clause = f"'{ids_str}'"

            query = f"""
            SELECT 
                z.interface_id as PKID,
                z2.interface_id as IDZona,
                z.dia_de_semana as DiaDeSemana,
                z.codigo as Codigo,
                0 as IDRutaVendedor,
                p.interface_id as VendorId,
                z.asignacion_ruta_zona_vendedor_id as AsignacionRutaZonaVendedorId,
                CASE WHEN z.estado = true THEN 1 ELSE 0 END as Activo
            FROM gvd.zona_ruta_vendedor z
            INNER JOIN gvd.zonas z2  ON z2.id = z.zona_id
            INNER JOIN gvd.personas p ON p.id = z.vendedor_id
            WHERE z.estado = true
            AND z.interface_id IN ({ids_clause})
            """
            cursor.execute(query)
            data = cursor.fetchall()
            cursor.close(); conn.close()
            logging.info(f"PostgreSQL - Datos detallados obtenidos: {len(data)}")
            return data
        except Exception as e:
            logging.error(f"Error obteniendo datos detallados de PostgreSQL: {e}")
            return []

    def insertar_datos_sqlserver(self, datos):
        """Insertar en tabla destino"""
        if not datos:
            logging.info("No hay datos para insertar en SQL Server.")
            return
        try:
            conn = pyodbc.connect(self.sql_server_conn_str)
            cursor = conn.cursor()

            # Limpieza previa
            cursor.execute("DELETE FROM force_zonaRutaVendedor_radareliminados")

            insert_query = """
            INSERT INTO force_zonaRutaVendedor_radareliminados
            (PKID, IDZona, DiaDeSemana, Codigo, IDRutaVendedor, VendorId, AsignacionRutaZonaVendedorId, Activo)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """
            cursor.executemany(insert_query, datos)
            conn.commit()
            cursor.close(); conn.close()
            logging.info(f"Insertados {len(datos)} registros en SQL Server.")
        except Exception as e:
            logging.error(f"Error insertando datos en SQL Server: {e}")

    def ejecutar_sincronizacion(self):
        """Proceso principal"""
        logging.info("Iniciando sincronización ZonaRutaVendedor...")
        try:
            pg_ids = self.obtener_ids_postgres()
            ss_ids = self.obtener_ids_sqlserver()
            ids_faltantes = pg_ids - ss_ids

            logging.info(f"Faltan {len(ids_faltantes)} registros en SQL Server.")

            if ids_faltantes:
                datos = self.obtener_datos_detallados_postgres(ids_faltantes)
                self.insertar_datos_sqlserver(datos)
                logging.info("Sincronización completada")
            else:
                logging.info("No hay registros faltantes. Todo está sincronizado.")
        except Exception as e:
            logging.error(f"Error en la sincronización: {e}")

# Ejecutar directamente
if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s',
        handlers=[
            logging.FileHandler('zonarutavendedor_sync.log'),
            logging.StreamHandler()
        ]
    )
    sync = ZonaRutaVendedorSyncRadar()
    sync.ejecutar_sincronizacion()
