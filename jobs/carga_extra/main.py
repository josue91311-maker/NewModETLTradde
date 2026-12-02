import schedule
import time
import threading
import logging
from datetime import datetime, timedelta 
from flask import Flask, jsonify
from asgiref.wsgi import WsgiToAsgi
import uvicorn
from cargar_datahistorica import etl_process
from cargar_datapedidohoy import etl_process_datahoy
from cargar_data_cuota_rebatte import etl_process_cuotareabtte
from cargar_data_cuota_rebatte_DETERGENTE import etl_process_cuotareabtte_DETERGENTE
from cargar_data_cuota_rebatte_MAQUINA import etl_process_cuotareabtte_MAQUINA
from carga_precios_valvoline import etl_process_lista_precios_pg
from cargar_data_stock import etl_process_stock
from cargar_data_cantidadpromo import etl_process_s
from carga_precios_mixtos_reemplazar import etl_process_lista_precios_complete_refresh


app = Flask(__name__)

def obtener_fechas_por_defecto():
    hoy = datetime.now()
    primer_dia_mes_anterior = (hoy.replace(day=1) - timedelta(days=1)).replace(day=1)
    fecha_inicio = primer_dia_mes_anterior.strftime('%Y/%m/%d')
    fecha_fin = hoy.strftime('%Y/%m/%d')
    return fecha_inicio, fecha_fin

def execute_etl_process():
    fecha_inicio, fecha_fin = obtener_fechas_por_defecto()
    try:
        etl_process(fecha_inicio, fecha_fin)
        logging.info(f"ETL process executed successfully at data historica {datetime.now()}")
    except Exception as e:
        logging.error(f"Error in ETL process  datahistorica: {str(e)}")

def execute_etl_datahoy():
    fecha_inicio, fecha_fin = obtener_fechas_por_defecto()
    try:
        etl_process_datahoy()
        logging.info(f"ETL Data hoy se actualizo bien {datetime.now()}")
    except Exception as e:
        logging.error(f"Error in ETL process datahoy: {str(e)}")
        
def execute_etl_cuotarebatte():
    fecha_inicio, fecha_fin = obtener_fechas_por_defecto()
    try:
        etl_process_cuotareabtte()
        logging.info(f"ETL cuota rebatte se actualizo bien {datetime.now()}")
    except Exception as e:
        logging.error(f"Error in ETL process cuotarebatte: {str(e)}")

def execute_etl_cuotarebatte_DETERGENTE():
    fecha_inicio, fecha_fin = obtener_fechas_por_defecto()
    try:
        etl_process_cuotareabtte_DETERGENTE()
        logging.info(f"ETL cuota rebatte DETERGENTE se actualizo bien {datetime.now()}")
    except Exception as e:
        logging.error(f"Error in ETL process cuotarebatte DETERGENTE: {str(e)}")
        
        
def execute_etl_cuotarebatte_MAQUINA():
    fecha_inicio, fecha_fin = obtener_fechas_por_defecto()
    try:
        etl_process_cuotareabtte_MAQUINA()
        logging.info(f"ETL cuota rebatte MAQUINA se actualizo bien {datetime.now()}")
    except Exception as e:
        logging.error(f"Error in ETL process cuotarebatte MAQUINA: {str(e)}")


def ejecutar_etl_precios():
    # Sin estadísticas para evitar errores de conexión
    # Más rápida y confiable
    success = etl_process_lista_precios_complete_refresh()
    return success



def execute_etl_lista_precios_pg():
    fecha_inicio, fecha_fin = obtener_fechas_por_defecto()
    try:
        etl_process_lista_precios_pg()
        logging.info(f"ETL lista de precios se actualizo bien {datetime.now()}")
    except Exception as e:
        logging.error(f"Error in ETL process lista de precios: {str(e)}")

def execute_etl_lista_stock_pg():
    fecha_inicio, fecha_fin = obtener_fechas_por_defecto()
    try:
        etl_process_stock()
        logging.info(f"ETL lista de stock se actualizo bien {datetime.now()}")
    except Exception as e:
        logging.error(f"Error in ETL process lista de stock: {str(e)}")
        
def execute_etl_promo_cantidad():
    fecha_inicio, fecha_fin = obtener_fechas_por_defecto()
    try:
        etl_process_s(fecha_inicio)
        logging.info(f"ETL cargar promocantidad bien {datetime.now()}")
    except Exception as e:
        logging.error(f"Error in ETL process lista de promocantidad: {str(e)}")

def scheduled_etl_process():
    ejecutar_etl_precios()


def scheduled_etl_process_CUOTAS():
    execute_etl_promo_cantidad(),
    execute_etl_process(),
    ##execute_etl_cuotarebatte(),
    ##execute_etl_cuotarebatte_DETERGENTE(),
    ##execute_etl_cuotarebatte_MAQUINA(),
    ##execute_etl_datahoy(),
    execute_etl_lista_stock_pg()
    ##execute_etl_lista_precios_pg()

def scheduled_etl_process_precios():
    execute_etl_lista_precios_pg()

def datahoy():
    execute_etl_datahoy()

# Scheduler Thread
def run_schedule():
    while True:
        schedule.run_pending()
        time.sleep(1)

# Endpoints
@app.route('/estado_ejecucion')
def estado_ejecucion():
    return jsonify({"estado": "Ejecución programada activa"})

@app.route('/ejecutar_ahora', methods=['POST'])
def ejecutar_ahora():
    try:
        scheduled_etl_process()
        mensaje = "Script ejecutado exitosamente."
        return jsonify({"mensaje": mensaje, "fecha_ejecucion": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}), 200
    except Exception as e:
        logging.error(f"Error executing script: {str(e)}")
        return jsonify({"error": str(e)}), 500

# Schedule jobs


#schedule.every().day.at("06:04").do(scheduled_etl_process_precios)
#schedule.every(10).minutes.between("06:00", "19:00").do(scheduled_etl_process_precios)

#schedule.every(10).minutes.between("06:00", "19:00").do(scheduled_etl_process_CUOTAS)

schedule.every().day.at("04:30").do(scheduled_etl_process_CUOTAS)
##schedule.every().day.at("21:57").do(scheduled_etl_process_CUOTAS)

schedule.every().day.at("05:20").do(scheduled_etl_process)
schedule.every().day.at("08:20").do(scheduled_etl_process)
schedule.every().day.at("09:20").do(scheduled_etl_process)
schedule.every().day.at("10:20").do(scheduled_etl_process)
schedule.every().day.at("12:20").do(scheduled_etl_process)
schedule.every().day.at("14:15").do(scheduled_etl_process)
schedule.every().day.at("15:15").do(scheduled_etl_process)
schedule.every().day.at("16:15").do(scheduled_etl_process)
schedule.every().day.at("17:15").do(scheduled_etl_process)
schedule.every().day.at("18:15").do(scheduled_etl_process)
schedule.every().day.at("19:15").do(scheduled_etl_process)




#schedule.every().day.at("19:20").do(scheduled_etl_process_CUOTAS)

def main():
    # Thread for scheduler
    schedule_thread = threading.Thread(target=run_schedule)
    schedule_thread.start()

    # Convert Flask app to ASGI
    asgi_app = WsgiToAsgi(app)

    # Run Flask app with Uvicorn
    uvicorn.run(asgi_app, host='0.0.0.0', port=3084)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()