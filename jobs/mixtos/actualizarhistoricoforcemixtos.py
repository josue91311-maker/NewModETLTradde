import psycopg2

postgres_config = {
    'host': '34.31.168.85',
    'port': 5432,
    'database': 'postgres',
    'user': 'postgres',
    'password': 'forceplus$2024'
}

def refresh_materialized_view():
    conn = None
    try:
        conn = psycopg2.connect(**postgres_config)
        conn.autocommit = True

        with conn.cursor() as cur:
            cur.execute("""
                REFRESH MATERIALIZED VIEW CONCURRENTLY
                gvd.mv_pedido_day_filter_two_v3;
            """)

        print("✅ Vista materializada actualizada correctamente.")

    except Exception as e:
        print(f"❌ Error al actualizar la vista materializada: {e}")

    finally:
        if conn:
            conn.close()

if __name__ == "__main__":
    refresh_materialized_view()