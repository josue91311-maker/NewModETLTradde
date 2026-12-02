import psycopg2
import pyodbc
import pandas as pd
from datetime import datetime
import logging

class ClientesSucursalZonaVentaSyncRadar:
    def __init__(self):
        # Configuración de conexiones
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
        """Conecta a PostgreSQL y obtiene los interface_id de clientes_sucursal_zona_venta activos"""
        try:
            conn = psycopg2.connect(**self.postgres_config)
            cursor = conn.cursor()
            
            query = """
            SELECT interface_id 
            FROM gvd.clientes_sucursal_zona_venta cszv 
            WHERE cszv.estado = true
            """
            cursor.execute(query)
            
            postgres_ids = []
            for row in cursor.fetchall():
                id_val = row[0]
                if id_val is not None:
                    postgres_ids.append(str(id_val).strip())
            
            cursor.close()
            conn.close()
            
            print(f"PostgreSQL - Total de registros activos obtenidos: {len(postgres_ids)}")
            logging.info(f"PostgreSQL - Total de registros activos obtenidos: {len(postgres_ids)}")
            return set(postgres_ids)
            
        except Exception as e:
            error_msg = f"Error conectando a PostgreSQL: {e}"
            print(error_msg)
            logging.error(error_msg)
            return set()

    def obtener_ids_sqlserver(self):
        """Conecta a SQL Server y obtiene los Id de force_vClientes_Sucursal_Zona_VentaInitial"""
        try:
            conn = pyodbc.connect(self.sql_server_conn_str)
            cursor = conn.cursor()
            
            query = "SELECT id FROM [dbo].[force_vClientes_Sucursal_Zona_VentaInitial]"
            cursor.execute(query)
            
            sqlserver_ids = []
            for row in cursor.fetchall():
                id_val = row[0]
                if id_val is not None:
                    sqlserver_ids.append(str(id_val).strip())
            
            cursor.close()
            conn.close()
            
            print(f"SQL Server - Total de registros obtenidos: {len(sqlserver_ids)}")
            logging.info(f"SQL Server - Total de registros obtenidos: {len(sqlserver_ids)}")
            return set(sqlserver_ids)
            
        except Exception as e:
            error_msg = f"Error conectando a SQL Server: {e}"
            print(error_msg)
            logging.error(error_msg)
            return set()

    def obtener_datos_detallados_postgres(self, ids_faltantes):
        """Obtiene los datos detallados de PostgreSQL para los IDs faltantes"""
        try:
            if not ids_faltantes:
                print("No hay IDs faltantes para procesar")
                return []
            
            conn = psycopg2.connect(**self.postgres_config)
            cursor = conn.cursor()
            
            # Crear la lista de IDs para el IN clause
            ids_str = "','".join(ids_faltantes)
            ids_clause = f"'{ids_str}'"
            
            query = f"""
            SELECT 
                c.interface_id as id,
                z.interface_id as zona_id,
                cs.interface_id as cliente_sucursal_id,
                c.estado,
                0 as OrdenVisita,
                0 as estado_tabla,
                0 as activo
            FROM gvd.clientes_sucursal_zona_venta c 
            INNER JOIN gvd.zonas z ON z.id = c.zona_id 
            INNER JOIN gvd.clientes_sucursales cs ON cs.id = c.cliente_sucursal_id 
            WHERE c.estado = true 
            AND c.interface_id IN ({ids_clause})
            """
            
            cursor.execute(query)
            resultados = cursor.fetchall()
            
            cursor.close()
            conn.close()
            
            print(f"PostgreSQL - Datos detallados obtenidos: {len(resultados)}")
            logging.info(f"PostgreSQL - Datos detallados obtenidos: {len(resultados)}")
            return resultados
            
        except Exception as e:
            error_msg = f"Error obteniendo datos detallados de PostgreSQL: {e}"
            print(error_msg)
            logging.error(error_msg)
            return []

    def insertar_datos_sqlserver(self, datos):
        """Inserta los datos en la tabla force_clienteSucursal_radareliminados de SQL Server"""
        try:
            if not datos:
                print("No hay datos para insertar")
                return
            
            conn = pyodbc.connect(self.sql_server_conn_str)
            cursor = conn.cursor()
            
            # Primero eliminar todos los datos de la tabla
            print("Eliminando datos existentes de la tabla force_clienteSucursal_radareliminados...")
            cursor.execute("DELETE FROM force_clienteSucursal_radareliminados")
            
            # Preparar la consulta de inserción
            insert_query = """
            INSERT INTO force_clienteSucursal_radareliminados 
            (id, zona_id, cliente_sucursal_id, OrdenVisita, estado, activo)
            VALUES (?, ?, ?, ?, ?, ?)
            """
            
            # Procesar y formatear los datos para inserción
            datos_formateados = []
            for row in datos:
                # Convertir valores según el formato requerido
                id_val = int(row[0]) if row[0] and str(row[0]).isdigit() else None
                zona_id = int(row[1]) if row[1] and str(row[1]).isdigit() else None
                cliente_sucursal_id = int(row[2]) if row[2] and str(row[2]).isdigit() else None
                orden_visita = int(row[4]) if row[4] is not None else 0  # OrdenVisita (índice 4)
                estado = bool(row[5]) if row[5] is not None else False   # estado_tabla (índice 5)
                activo = bool(row[6]) if row[6] is not None else False   # activo (índice 6)
                
                datos_formateados.append((
                    id_val, zona_id, cliente_sucursal_id, orden_visita, estado, activo
                ))
            
            # Insertar los datos
            cursor.executemany(insert_query, datos_formateados)
            conn.commit()
            
            cursor.close()
            conn.close()
            
            success_msg = f"✅ Se insertaron {len(datos_formateados)} registros en force_clienteSucursal_radareliminados"
            print(success_msg)
            logging.info(success_msg)
            
            # Mostrar algunos ejemplos de datos insertados
            print(f"\nEjemplos de datos insertados:")
            for i, row in enumerate(datos_formateados[:3]):
                print(f"  Registro {i+1}: ID={row[0]}, Zona={row[1]}, Cliente_Sucursal={row[2]}")
            
        except Exception as e:
            error_msg = f"Error insertando datos en SQL Server: {e}"
            print(error_msg)
            logging.error(error_msg)

    def ejecutar_sincronizacion(self):
        """Función principal que procesa los clientes faltantes"""
        print("Iniciando sincronización de Clientes Sucursal Zona Venta...")
        print("-" * 70)
        logging.info("Iniciando sincronización de Clientes Sucursal Zona Venta...")
        
        try:
            # 1. Obtener IDs de ambas bases de datos
            print("1. Obteniendo IDs activos de PostgreSQL...")
            postgres_ids = self.obtener_ids_postgres()
            
            print("2. Obteniendo IDs de SQL Server...")
            sqlserver_ids = self.obtener_ids_sqlserver()
            
            if not postgres_ids:
                print("❌ No se pudieron obtener datos de PostgreSQL")
                return
            
            # 3. Encontrar IDs que están en PostgreSQL pero no en SQL Server
            ids_faltantes = postgres_ids - sqlserver_ids
            
            print(f"\n3. Análisis de diferencias:")
            print(f"   Total activos en PostgreSQL: {len(postgres_ids)}")
            print(f"   Total en SQL Server: {len(sqlserver_ids)}")
            print(f"   🔍 Registros faltantes en SQL Server: {len(ids_faltantes)}")
            
            if not ids_faltantes:
                print("✅ No hay registros faltantes. Las bases están sincronizadas.")
                return
            
            # Mostrar algunos ejemplos de IDs faltantes
            print(f"   Ejemplos de IDs faltantes: {list(ids_faltantes)[:10]}")
            
            # 4. Obtener datos detallados de PostgreSQL para los IDs faltantes
            print(f"\n4. Obteniendo datos detallados de PostgreSQL...")
            datos_detallados = self.obtener_datos_detallados_postgres(ids_faltantes)
            
            if not datos_detallados:
                print("❌ No se pudieron obtener datos detallados de PostgreSQL")
                return
            
            # 5. Insertar datos en SQL Server
            print(f"\n5. Insertando datos en SQL Server...")
            self.insertar_datos_sqlserver(datos_detallados)
            
            print(f"\n{'='*70}")
            print("🎉 SINCRONIZACIÓN COMPLETADA EXITOSAMENTE")
            print(f"{'='*70}")
            print(f"Registros procesados: {len(datos_detallados)}")
            print(f"Tabla destino: force_clienteSucursal_radareliminados")
            
            logging.info(f"Sincronización completada. Total procesados: {len(datos_detallados)}")
            
        except Exception as e:
            error_msg = f"Error en sincronización: {str(e)}"
            print(f"❌ {error_msg}")
            logging.error(error_msg)

# Para ejecutar directamente
if __name__ == "__main__":
    # Configurar logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s',
        handlers=[
            logging.FileHandler('clientes_sync.log'),
            logging.StreamHandler()
        ]
    )
    
    # Ejecutar sincronización
    sync = ClientesSucursalZonaVentaSyncRadar()
    sync.ejecutar_sincronizacion()