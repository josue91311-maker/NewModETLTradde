import pymongo  # Agregar esta importación
import pyodbc
from pymongo import ASCENDING, IndexModel
import schedule
import time
import threading
from flask import Flask, jsonify
from werkzeug.middleware.proxy_fix import ProxyFix
from asgiref.wsgi import WsgiToAsgi
import uvicorn
import logging
from datetime import datetime, date
import traceback

logging.basicConfig(
    level=logging.INFO, 
    format='%(asctime)s - %(levelname)s - %(message)s',
    filename='migration_log.txt',
    filemode='a'
)
console_handler = logging.StreamHandler()
console_handler.setLevel(logging.INFO)
logging.getLogger().addHandler(console_handler)

class SQLServerToMongoMigration:
    def __init__(self):
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=Digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.main_collection = self.mongo_db['conversion_tablaclientes']
        self.temp_collection = self.mongo_db['conversion_tablaclientesv2_temp']
        self.migration_status_collection = self.mongo_db['migration_status']

    @staticmethod
    def parse_date(date_val):
        if not date_val:
            return None
        if isinstance(date_val, datetime):
            return date_val
        if isinstance(date_val, date):
            return datetime(date_val.year, date_val.month, date_val.day)
        try:
            s = str(date_val).strip()
            if len(s) >= 10:
                return datetime(int(s[:4]), int(s[5:7]), int(s[8:10]))
            return datetime.strptime(s, '%Y-%m-%d')
        except Exception:
            return None

    def migrate_data(self):
        start_time = datetime.now()
        logging.info("🚀 Starting data migration process...")
        
        try:
            # Clear temporary collection
            logging.info("🧹 Clearing temporary collection...")
            self.temp_collection.delete_many({})

            with pyodbc.connect(self.sql_conn_str) as sql_conn:
                cursor = sql_conn.cursor()
                
                # Your existing SQL query here
                query = """

			                    select p.PKID as 'ID_Vega',p.PKID as 'PKID_Cliente',p.IDTipoTercero as 'IDVegaClienteTipoTercero',c.IDTipoCliente as 'IDVegaTipoCliente',
               c.IDCategoriaCliente as  'IDVegaClienteCategoria',c.IDCategoriaCliente as 'IDVegaClienteCategoria2',0 as 'IDVegaClientePlanamiento',0 as 'IDVegaClientePanalero',
                0 as 'IDVegaClienteMigrado',0 as 'IDVegaClienteVerificacion' ,rtrim(p.ApellidoMaterno) as 'ClienteApellidoMaterno',rtrim(p.ApellidoPaterno) as 'ClienteApellidoPaterno',
                rtrim(p.PrimerNombre) as 'ClientePrimerNombre' , rtrim(p.SegundoNombre) as 'ClienteSegundoNombre', rtrim(p.Nombre) as 'ClienteNombreCompleto',
                rtrim(p.DocIdentidad) as 'ClienteDocIdentidad' , rtrim(p.CuentaBancaria) as 'ClienteCuentaBancaria', 
                p.ExceptuadoDePercepcion as 'ClienteExceptuadoDePercepcion', 
                 p.Extranjero as 'ClienteExtranjero', p.Descriptivo  as 'ClienteDescriptivo' ,rtrim(p.Codigo) as 'ClienteCodigo' ,
                rtrim(p.Email) as 'ClienteEmail', rtrim(p.Web) as 'ClienteWeb',
                 p.Activo as 'ClienteActivo',
                p.FechaAniversario as 'ClienteFechaAniversario' , p.FechaCumpleaños as 'ClienteFechaCumpleaños' ,
                c.DiasCredito as 'ClienteDiasCredito' , case when c.CreditoContado = 0 then 'false' else 'true' 
                end as 'ClienteCreditoContado' ,rtrim(c.Campo1) as 'ClienteCampo1' ,rtrim(c.Campo2) as 'ClienteCampo2',rtrim(c.Campo3) as 'ClienteCampo3',
                rtrim(c.Campo4) as 'ClienteCampo4' ,c.IDCaracteristica4 as 'ClienteCaracteristica4',c.IDCaracteristica21 as 'ClienteCaracteristica21',
                c.IDCaracteristica22 as 'ClienteCaracteristica22' , c.IDCaracteristica23 as 'ClienteCaracteristica23',
                c.IDCaracteristica24 as 'ClienteCaracteristica24',
                c.IDCaracteristica25 as 'ClienteCaracteristica25',
                c.IDCaracteristica26 as 'ClienteCaracteristica26',
                c.IDCaracteristica27 as 'ClienteCaracteristica27',
                c.IDCaracteristica28 as 'ClienteCaracteristica28',
                c.IDCaracteristica29 as 'ClienteCaracteristica29',
                c.IDCaracteristica30 as 'ClienteCaracteristica30',
                 c.InhabilitadoBonificacion  as 'ClienteInhabilitadoBonificacion',
                 c.InhabilitadoDescuento  as 'ClienteInhabilitadoDescuento'
                from Cliente c WITH (NOLOCK)
inner join persona p WITH (NOLOCK) on c.PKID = p.PKID
                """
                
                logging.info("🔍 Executing SQL query...")
                cursor.execute(query)
                columns = [column[0] for column in cursor.description]
                
                batch_size = 50000
                total_records = 0
                
                logging.info("📥 Loading data into temporary collection...")
                while True:
                    rows = cursor.fetchmany(batch_size)
                    if not rows:
                        break
                    
                    now = datetime.now()
                    batch = []
                    for row in rows:
                        record = dict(zip(columns, row))
                        record['ClienteFechaAniversario'] = self.parse_date(record['ClienteFechaAniversario'])
                        record['ClienteFechaCumpleaños'] = self.parse_date(record['ClienteFechaCumpleaños'])
                        record['migration_timestamp'] = now
                        batch.append(record)
                    
                    self.temp_collection.insert_many(batch, ordered=False)
                    total_records += len(batch)
                    logging.info(f"📊 Inserted {total_records} records into temp collection...")
                
                # Verify temporary collection data
                temp_count = self.temp_collection.count_documents({})
                logging.info(f"✔️ Temporary collection verification: {temp_count} records")
                
                if temp_count > 0:
                    # Rename collections to swap temp and main
                    logging.info("🔄 Swapping temporary and main collections...")
                    try:
                        # Drop the old main collection if it exists
                        try:
                            self.main_collection.drop()
                        except Exception:
                            pass
                        # Rename temp to main using dropTarget=True to avoid NamespaceExists
                        self.temp_collection.rename('conversion_tablaclientes', dropTarget=True)
                        self.main_collection = self.mongo_db['conversion_tablaclientes']
                        logging.info("✅ Collection swap completed successfully")
                    except Exception as e:
                        logging.error(f"❌ Collection swap failed: {e}")
                        raise
                else:
                    raise Exception("Temporary collection is empty - aborting swap")
            
            end_time = datetime.now()
            duration = end_time - start_time
            
            migration_status = {
                'migration_type': 'clientes_v2',
                'start_time': start_time,
                'end_time': end_time,
                'total_records': total_records,
                'duration_seconds': duration.total_seconds()
            }
            
            self.migration_status_collection.update_one(
                {'migration_type': 'clientes_v2'},
                {'$set': migration_status},
                upsert=True
            )
            indexes = []
            columns = self.main_collection.find_one().keys()

# Creamos los índices para todas las columnas, excepto '_id'
            for column in columns:
                if column != '_id':
                    indexes.append(IndexModel([(column, ASCENDING)], background=True))

            # Creamos los índices de una sola vez
            try:
                self.main_collection.create_indexes(indexes)
                logging.info("Índices creados exitosamente.")
            except Exception as e:
                logging.error(f"No se pudieron crear los índices: {e}")

            logging.info("Proceso de creación de índices completado.")
            
            logging.info(f"✅ Migration completed successfully!")
            logging.info(f"📈 Total Records Migrated: {total_records}")
            logging.info(f"⏱️ Total Duration: {duration}")
            
        except Exception as e:
            logging.error("❌ Migration failed!")
            logging.error(traceback.format_exc())
            raise

# Flask Application Setup
app = Flask(__name__)
app.wsgi_app = ProxyFix(app.wsgi_app)

migration_manager = SQLServerToMongoMigration()

def ejecutar_migracion():
    try:
        migration_manager.migrate_data()
    except Exception as e:
        logging.error(f"Scheduled migration failed: {e}")

def tarea_programada():
    # Obtener la hora actual
    current_time = datetime.now().time()
    # Verificar si estamos dentro del intervalo de 6:30 AM a 7:30 PM
    start_time = datetime.strptime("06:30", "%H:%M").time()
    end_time = datetime.strptime("20:30", "%H:%M").time()
    
    if start_time <= current_time <= end_time:
        ejecutar_migracion()
    else:
        logging.info("Fuera del intervalo de tiempo programado para migración.")

def run_schedule():
    while True:
        schedule.run_pending()
        time.sleep(1)

@app.route('/estado_ejecucion')
def estado_ejecucion():
    return jsonify({
        "estado": "Ejecución programada activa", 
        "ultima_migracion": str(datetime.now())
    })

if __name__ == "__main__":
    schedule.every(10).minutes.do(tarea_programada)
    schedule_thread = threading.Thread(target=run_schedule)
    schedule_thread.daemon = True
    schedule_thread.start()
    uvicorn.run(asgi_app, host='0.0.0.0', port=3080)