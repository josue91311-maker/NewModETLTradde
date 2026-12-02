import psycopg2
import pyodbc
import pandas as pd
import numpy as np
from datetime import date

# ==============================
# Configuración conexiones
# ==============================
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

# ==============================
# Parámetros de fechas (ajusta aquí)
# ==============================
fecha_inicio = '2025-10-01'
fecha_fin = '2025-10-14'

# ==============================
# Consulta en PostgreSQL
# ==============================
query = f"""
select p.numero ,p.id ,pp.producto_id , pp.codigo_producto ,pp.producto_nombre ,pp.usuario_creador, pp.fecha_creacion, 
       pp.usuario_modificador, pp.cantidad ,pp.precio ,pp.fecha_modificacion, pp.promocion_id , 
       p.pedido_movil_id , c.codigo, c.razon_social
from gvd.pedidos_promociones pp
inner join gvd.pedidos p on pp.pedido_id = p.id
inner join gvd.clientes_sucursales cs on cs.id = p.cliente_sucursal_id
inner join gvd.clientes c on c.id = cs.cliente_id
where pp.tipo_bono = 'obsequio'  
  and pp.fecha_creacion::date between '{fecha_inicio}' and '{fecha_fin}'
group by pp.id, p.pedido_movil_id, c.codigo, c.razon_social,p.numero,p.id
order by pp.fecha_creacion desc
"""

# ==============================
# Extraer datos de PostgreSQL
# ==============================
print("🔹 Conectando a PostgreSQL...")
pg_conn = psycopg2.connect(**postgres_config)
df = pd.read_sql_query(query, pg_conn)
pg_conn.close()
print(f"✅ Datos obtenidos de PostgreSQL: {len(df)} filas")
print(df.dtypes)

# ==============================
# Limpieza y manejo especial para 'id' como VARCHAR
# ==============================
print("🧩 Limpiando datos y preparando 'id' como texto...")

df = df.where(pd.notnull(df), None)
if 'id' in df.columns:
    df['id'] = df['id'].apply(lambda x: str(x) if x is not None else None)

# ==============================
# Función que convierte tipos pandas/numpy a tipos nativos Python
# ==============================
def to_native(v):
    if pd.isna(v):
        return None
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    if isinstance(v, (np.integer,)):
        return int(v)
    if isinstance(v, (np.floating,)):
        return float(v)
    if isinstance(v, (np.bool_, bool)):
        return bool(v)
    if isinstance(v, (bytes, bytearray)):
        try:
            return v.decode()
        except Exception:
            return str(v)
    if isinstance(v, (np.str_, str)):
        return str(v)
    return v

# ==============================
# Conectar a SQL Server
# ==============================
print("🔹 Conectando a SQL Server...")
conn_str = (
    f"DRIVER={{ODBC Driver 17 for SQL Server}};"
    f"SERVER={sqlserver_config['host']};"
    f"DATABASE={sqlserver_config['database']};"
    f"UID={sqlserver_config['user']};"
    f"PWD={sqlserver_config['password']}"
)
sql_conn = pyodbc.connect(conn_str)
cursor = sql_conn.cursor()

# ==============================
# Crear tabla si no existe
# ==============================
print("🧱 Verificando existencia de la tabla 'promociones_force'...")
cursor.execute("""
IF OBJECT_ID('promociones_force', 'U') IS NULL
BEGIN
    CREATE TABLE promociones_force (
        numero VARCHAR(50),
        id VARCHAR(100),
        producto_id BIGINT,
        codigo_producto VARCHAR(100),
        producto_nombre VARCHAR(255),
        usuario_creador VARCHAR(100),
        fecha_creacion DATETIME,
        usuario_modificador VARCHAR(100),
        cantidad DECIMAL(18,2),
        precio DECIMAL(18,2),
        fecha_modificacion DATETIME,
        promocion_id VARCHAR(100),
        pedido_movil_id VARCHAR(100),
        codigo VARCHAR(50),
        razon_social VARCHAR(255)
    )
END
""")
sql_conn.commit()

# ==============================
# Eliminar registros del rango de fecha
# ==============================
print(f"🗑️ Eliminando registros existentes entre {fecha_inicio} y {fecha_fin}...")
delete_query = f"""
DELETE FROM promociones_force 
WHERE CAST(fecha_creacion AS date) BETWEEN '{fecha_inicio}' AND '{fecha_fin}';
"""
cursor.execute(delete_query)
sql_conn.commit()

# ==============================
# Insertar datos nuevos
# ==============================
insert_query = """
INSERT INTO promociones_force (
    numero, id, producto_id, codigo_producto, producto_nombre, usuario_creador, fecha_creacion,
    usuario_modificador, cantidad, precio, fecha_modificacion, promocion_id, pedido_movil_id,
    codigo, razon_social
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

print("⬆️ Insertando registros en batch...")
count = 0
errores = 0
batch_commit = 1000

for row in df.itertuples(index=False):
    valores = tuple(to_native(v) for v in row)
    try:
        cursor.execute(insert_query, valores)
        count += 1
        if count % batch_commit == 0:
            sql_conn.commit()
            print(f"   → Insertados {count} registros...")
    except Exception as e:
        errores += 1
        print(f"⚠️ Error al insertar fila {count+1} (error #{errores}): {e}")
        preview = valores[:5]
        print(f"    valores[0:5]: {preview}")
        continue

sql_conn.commit()
cursor.close()
sql_conn.close()

print(f"✅ Finalizado. Insertados: {count} filas. Errores: {errores}.")
