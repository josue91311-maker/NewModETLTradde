import pyodbc
import pandas as pd
from sqlalchemy import create_engine
from datetime import datetime

# =======================
# CONFIGURACIONES
# =======================
sqlserver_config = {
    'host': '192.168.2.72',
    'database': 'digalimentarep2',
    'user': 'Test10',
    'password': 'Peru2023'
}

postgres_config = {
    'host': '34.31.168.85',
    'port': 5432,
    'database': 'postgres',
    'user': 'postgres',
    'password': 'forceplus$2024'
}

# =======================
# CONEXIONES
# =======================
def get_sqlserver_connection():
    return pyodbc.connect(
        f"DRIVER={{ODBC Driver 17 for SQL Server}};"
        f"SERVER={sqlserver_config['host']};"
        f"DATABASE={sqlserver_config['database']};"
        f"UID={sqlserver_config['user']};"
        f"PWD={sqlserver_config['password']}"
    )

def get_postgres_engine():
    engine_str = (
        f"postgresql+psycopg2://{postgres_config['user']}:{postgres_config['password']}"
        f"@{postgres_config['host']}:{postgres_config['port']}/{postgres_config['database']}"
    )
    return create_engine(engine_str)

# =======================
# EXTRACCIÓN DE DATOS
# =======================
def get_sqlserver_data():
    query = """
        SELECT 
            ID, 
            IDListaprecios, 
            IDProducto, 
            IDGrupoVentas, 
            Estado, 
            ultimaFechaModificacion
        FROM force_vListaPreciosGrupoVentasInitial
    """
    conn = get_sqlserver_connection()
    df = pd.read_sql(query, conn)
    conn.close()
    return df

def get_postgres_data():
    query = """
        SELECT 
            interface_id AS "ID",
            lista_precio_id AS "IDListaprecios",
            producto_id AS "IDProducto",
            grupo_venta_id AS "IDGrupoVentas",
            1 AS "Estado",
            fecha_creacion AS "ultimaFechaModificacion"
        FROM gvd.listas_precio_grupos_venta
    """
    engine = get_postgres_engine()
    df = pd.read_sql(query, engine)
    engine.dispose()
    return df

# =======================
# LIMPIEZA DE FECHAS
# =======================
def limpiar_fechas(df):
    if "ultimaFechaModificacion" not in df.columns:
        return df

    df["ultimaFechaModificacion"] = pd.to_datetime(
        df["ultimaFechaModificacion"], errors="coerce"
    )

    # Reemplazar fechas inválidas por fecha actual
    df["ultimaFechaModificacion"] = df["ultimaFechaModificacion"].apply(
        lambda x: x if pd.notnull(x) and x.year >= 1753 else datetime.now()
    )
    return df

# =======================
# COMPARACIÓN
# =======================
def comparar_datos(df_sqlserver, df_postgres):
    keys = ['ID', 'IDListaprecios', 'IDProducto', 'IDGrupoVentas']

    for key in keys:
        if key in df_sqlserver.columns:
            df_sqlserver[key] = df_sqlserver[key].astype(str).str.strip()
        if key in df_postgres.columns:
            df_postgres[key] = df_postgres[key].astype(str).str.strip()

    # Detectar nuevos
    nuevos = df_sqlserver.merge(df_postgres[keys], on=keys, how='left', indicator=True)
    nuevos = nuevos[nuevos['_merge'] == 'left_only'].drop(columns=['_merge'])
    nuevos['Estado'] = 1

    # Detectar eliminados
    eliminados = df_postgres.merge(df_sqlserver[keys], on=keys, how='left', indicator=True)
    eliminados = eliminados[eliminados['_merge'] == 'left_only'].drop(columns=['_merge'])
    eliminados['Estado'] = 0

    # Unir ambos
    final = pd.concat([nuevos, eliminados], ignore_index=True)
    final = limpiar_fechas(final)

    print(f"🟢 Nuevos: {len(nuevos)} | 🔴 Eliminados: {len(eliminados)} | Total: {len(final)}")
    return final

# =======================
# CARGA EN SQL SERVER
# =======================
def cargar_resultado(df_final):
    df_final = limpiar_fechas(df_final)
    conn = get_sqlserver_connection()
    cursor = conn.cursor()

    try:
        # Limpiar tabla destino
        cursor.execute("DELETE FROM force_listaprecios_nuevoseliminado_gv")
        conn.commit()

        insert_query = """
            INSERT INTO force_listaprecios_nuevoseliminado_gv 
            (ID, IDListaprecios, IDProducto, IDGrupoVentas, Estado, ultimaFechaModificacion)
            VALUES (?, ?, ?, ?, ?, ?)
        """

        count = 0
        for _, row in df_final.iterrows():
            try:
                cursor.execute(insert_query, (
                    row.get('ID'),
                    row.get('IDListaprecios'),
                    row.get('IDProducto'),
                    row.get('IDGrupoVentas'),
                    row.get('Estado'),
                    datetime.now()  # 👈 fecha actual del momento de inserción
                ))
                count += 1
            except Exception as e:
                print(f"⚠️ Error al insertar fila ID={row.get('ID')}: {e}")

        conn.commit()
        print(f"✅ {count} registros insertados correctamente.")
    finally:
        cursor.close()
        conn.close()

# =======================
# MAIN
# =======================
if __name__ == "__main__":
    print("📥 Cargando datos desde SQL Server...")
    df_sql = get_sqlserver_data()
    print(f"   → {len(df_sql)} registros obtenidos de SQL Server")

    print("📥 Cargando datos desde PostgreSQL...")
    df_pg = get_postgres_data()
    print(f"   → {len(df_pg)} registros obtenidos de PostgreSQL")

    print("⚖️  Comparando datos...")
    df_final = comparar_datos(df_sql, df_pg)

    print("📤 Cargando resultado en SQL Server...")
    cargar_resultado(df_final)

    print("🏁 Proceso completado exitosamente.")
