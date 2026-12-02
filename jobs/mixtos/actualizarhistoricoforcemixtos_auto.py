import time
import schedule
import psycopg2

postgres_config = {
    'host': '34.31.168.85',
    'port': 5432,
    'database': 'postgres',
    'user': 'postgres',
    'password': 'forceplus$2024'
}

def refresh_materialized_view():
    try:
        with psycopg2.connect(**postgres_config) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("""
                    REFRESH MATERIALIZED VIEW CONCURRENTLY
                    gvd.mv_pedido_day_filter_two_v3;
                """)
        print("✅ Vista materializada actualizada.")
    except Exception as e:
        print(f"❌ Error: {e}")
        raise

if __name__ == "__main__":
    # Ejecutar todos los días a las 02:00
    schedule.every().day.at("02:00").do(refresh_materialized_view)

    print("Esperando la hora programada...")

    while True:
        schedule.run_pending()
        time.sleep(30)