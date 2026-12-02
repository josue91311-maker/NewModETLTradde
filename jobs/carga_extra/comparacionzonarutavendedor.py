import psycopg2
import pyodbc

# Configuración conexiones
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
    """IDs activos en zona_ruta_vendedor"""
    conn = psycopg2.connect(**postgres_config)
    cursor = conn.cursor()
    cursor.execute("SELECT interface_id FROM gvd.zona_ruta_vendedor WHERE estado = true")
    ids = [str(r[0]).strip() for r in cursor.fetchall() if r[0]]
    cursor.close(); conn.close()
    return set(ids)

def obtener_ids_sqlserver():
    """IDs en SQL Server (vista force_vZonaRutaVendedorInitial)"""
    conn_str = f"DRIVER={{ODBC Driver 17 for SQL Server}};SERVER={sqlserver_config['host']};DATABASE={sqlserver_config['database']};UID={sqlserver_config['user']};PWD={sqlserver_config['password']};"
    conn = pyodbc.connect(conn_str)
    cursor = conn.cursor()
    cursor.execute("SELECT PKID FROM [dbo].[force_vZonaRutaVendedorInitial]")
    ids = [str(r[0]).strip() for r in cursor.fetchall() if r[0]]
    cursor.close(); conn.close()
    return set(ids)

def obtener_datos_detallados_postgres(ids_faltantes):
    """Datos detallados de los faltantes"""
    if not ids_faltantes:
        return []
    conn = psycopg2.connect(**postgres_config)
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
    return data

def insertar_datos_sqlserver(datos):
    """Insertar en tabla destino"""
    if not datos: return
    conn_str = f"DRIVER={{ODBC Driver 17 for SQL Server}};SERVER={sqlserver_config['host']};DATABASE={sqlserver_config['database']};UID={sqlserver_config['user']};PWD={sqlserver_config['password']};"
    conn = pyodbc.connect(conn_str)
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

def procesar():
    pg_ids = obtener_ids_postgres()
    ss_ids = obtener_ids_sqlserver()
    ids_faltantes = pg_ids - ss_ids
    print(f"Faltan {len(ids_faltantes)} registros")
    if ids_faltantes:
        datos = obtener_datos_detallados_postgres(ids_faltantes)
        insertar_datos_sqlserver(datos)
        print("✅ Sincronización completada")

if __name__ == "__main__":
    procesar()
