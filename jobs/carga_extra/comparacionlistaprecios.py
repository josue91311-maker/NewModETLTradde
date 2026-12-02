import psycopg2
import pyodbc
import pandas as pd
from datetime import datetime

# Configuración de conexiones
postgres_config = {
    'host': '34.31.168.85',
    'port': 5432,
    'database': 'postgres',
    'user': 'postgres',
    'password': 'forceplus$2024'
}

sqlserver_config = {
    'host': '192.168.2.72',
    'database': 'digalimentarep2',
    'user': 'Test10',
    'password': 'Peru2023'
}

def obtener_ids_postgres():
    """Conecta a PostgreSQL y obtiene los interface_id"""
    try:
        conn = psycopg2.connect(**postgres_config)
        cursor = conn.cursor()
        
        query = "SELECT interface_id FROM gvd.lista_precios_unidad_medidas"
        cursor.execute(query)
        
        postgres_ids = []
        for row in cursor.fetchall():
            id_val = row[0]
            if id_val is not None:
                postgres_ids.append(str(id_val).strip())
        
        cursor.close()
        conn.close()
        
        print(f"PostgreSQL - Total de registros obtenidos: {len(postgres_ids)}")
        return set(postgres_ids)
        
    except Exception as e:
        print(f"Error conectando a PostgreSQL: {e}")
        return set()

def obtener_ids_sqlserver():
    """Conecta a SQL Server y obtiene los Id"""
    try:
        conn_str = f"""
        DRIVER={{ODBC Driver 17 for SQL Server}};
        SERVER={sqlserver_config['host']};
        DATABASE={sqlserver_config['database']};
        UID={sqlserver_config['user']};
        PWD={sqlserver_config['password']};
        """
        
        conn = pyodbc.connect(conn_str)
        cursor = conn.cursor()
        
        query = "SELECT Id FROM [force_vListaPreciosUnidadMedidasInitial]"
        cursor.execute(query)
        
        sqlserver_ids = []
        for row in cursor.fetchall():
            id_val = row[0]
            if id_val is not None:
                sqlserver_ids.append(str(id_val).strip())
        
        cursor.close()
        conn.close()
        
        print(f"SQL Server - Total de registros obtenidos: {len(sqlserver_ids)}")
        return set(sqlserver_ids)
        
    except Exception as e:
        print(f"Error conectando a SQL Server: {e}")
        return set()

def obtener_datos_detallados_postgres(ids_faltantes):
    """Obtiene los datos detallados de PostgreSQL para los IDs faltantes"""
    try:
        if not ids_faltantes:
            print("No hay IDs faltantes para procesar")
            return []
        
        conn = psycopg2.connect(**postgres_config)
        cursor = conn.cursor()
        
        # Crear la lista de IDs para el IN clause
        ids_str = "','".join(ids_faltantes)
        ids_clause = f"'{ids_str}'"
        
        query = f"""
        SELECT 
            l.interface_id as id,
            ll.interface_id as lista_precio_id,
            pum.interface_id as unidad_id,
            p.interface_id as producto_servicio_id,
            CASE WHEN l.minimo_factor = true THEN 1 ELSE 0 END as minimofactor,
            l.restricciones,
            l.precio,
            '[]' as factores,
            0 as estado
        FROM gvd.lista_precios_unidad_medidas l 
        INNER JOIN gvd.lista_precios ll ON l.lista_precio_id = ll.id
        INNER JOIN gvd.productos_unidad_medidas pum ON pum.id = l.producto_unidad_medida_id 
        INNER JOIN gvd.productos p ON p.id = pum.producto_id 
        WHERE l.interface_id IN ({ids_clause}) and l.activo=True
        """
        
        cursor.execute(query)
        resultados = cursor.fetchall()
        
        cursor.close()
        conn.close()
        
        print(f"PostgreSQL - Datos detallados obtenidos: {len(resultados)}")
        return resultados
        
    except Exception as e:
        print(f"Error obteniendo datos detallados de PostgreSQL: {e}")
        return []

def insertar_datos_sqlserver(datos):
    """Inserta los datos en la tabla de SQL Server"""
    try:
        if not datos:
            print("No hay datos para insertar")
            return
        
        conn_str = f"""
        DRIVER={{ODBC Driver 17 for SQL Server}};
        SERVER={sqlserver_config['host']};
        DATABASE={sqlserver_config['database']};
        UID={sqlserver_config['user']};
        PWD={sqlserver_config['password']};
        """
        
        conn = pyodbc.connect(conn_str)
        cursor = conn.cursor()
        
        # Primero eliminar todos los datos de la tabla
        print("Eliminando datos existentes de la tabla force_listaprecios_radareliminados...")
        cursor.execute("DELETE FROM force_listaprecios_radareliminados")
        
        # Preparar la consulta de inserción
        insert_query = """
        INSERT INTO force_listaprecios_radareliminados 
        (id, lista_precio_id, unidad_id, producto_servicio_id, minimofactor, 
         restricciones, precio, factores, estado)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        
        # Procesar y formatear los datos para inserción
        datos_formateados = []
        for row in datos:
            # Convertir valores según el formato requerido
            id_val = int(row[0]) if row[0] and str(row[0]).isdigit() else None
            lista_precio_id = int(row[1]) if row[1] and str(row[1]).isdigit() else None
            unidad_id = int(row[2]) if row[2] and str(row[2]).isdigit() else None
            producto_servicio_id = int(row[3]) if row[3] and str(row[3]).isdigit() else None
            minimofactor = int(row[4]) if row[4] is not None else 0
            restricciones = str(row[5])[:140] if row[5] else None  # Límite de 140 caracteres
            precio = float(row[6]) if row[6] is not None else None
            factores = str(row[7]) if row[7] else '[]'
            estado = bool(row[8]) if row[8] is not None else False
            
            datos_formateados.append((
                id_val, lista_precio_id, unidad_id, producto_servicio_id,
                minimofactor, restricciones, precio, factores, estado
            ))
        
        # Insertar los datos
        cursor.executemany(insert_query, datos_formateados)
        conn.commit()
        
        cursor.close()
        conn.close()
        
        print(f"✅ Se insertaron {len(datos_formateados)} registros en force_listaprecios_radareliminados")
        
    except Exception as e:
        print(f"Error insertando datos en SQL Server: {e}")

def procesar_datos_faltantes():
    """Función principal que procesa los datos faltantes"""
    print("Iniciando proceso de sincronización...")
    print("-" * 60)
    
    # 1. Obtener IDs de ambas bases de datos
    print("1. Obteniendo IDs de PostgreSQL...")
    postgres_ids = obtener_ids_postgres()
    
    print("2. Obteniendo IDs de SQL Server...")
    sqlserver_ids = obtener_ids_sqlserver()
    
    if not postgres_ids:
        print("❌ No se pudieron obtener datos de PostgreSQL")
        return
    
    # 3. Encontrar IDs que están en PostgreSQL pero no en SQL Server
    ids_faltantes = postgres_ids - sqlserver_ids
    
    print(f"\n3. Análisis de diferencias:")
    print(f"   Total en PostgreSQL: {len(postgres_ids)}")
    print(f"   Total en SQL Server: {len(sqlserver_ids)}")
    print(f"   🔍 Registros faltantes en SQL Server: {len(ids_faltantes)}")
    
    if not ids_faltantes:
        print("✅ No hay registros faltantes. Las bases están sincronizadas.")
        return
    
    # Mostrar algunos ejemplos de IDs faltantes
    print(f"   Ejemplos de IDs faltantes: {list(ids_faltantes)[:10]}")
    
    # 4. Obtener datos detallados de PostgreSQL para los IDs faltantes
    print(f"\n4. Obteniendo datos detallados de PostgreSQL...")
    datos_detallados = obtener_datos_detallados_postgres(ids_faltantes)
    
    if not datos_detallados:
        print("❌ No se pudieron obtener datos detallados de PostgreSQL")
        return
    
    # 5. Insertar datos en SQL Server
    print(f"\n5. Insertando datos en SQL Server...")
    insertar_datos_sqlserver(datos_detallados)
    
    print(f"\n{'='*60}")
    print("🎉 PROCESO COMPLETADO EXITOSAMENTE")
    print(f"{'='*60}")
    print(f"Registros procesados: {len(datos_detallados)}")
    print(f"Tabla destino: force_listaprecios_radareliminados")

if __name__ == "__main__":
    procesar_datos_faltantes()