import pymongo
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
from datetime import datetime
import traceback
import decimal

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
            "DATABASE=digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.product_collection = self.mongo_db['vista_General_mercaderia']
        self.temp_product_collection = self.mongo_db['vista_General_mercaderiav2_temp']
        self.migration_status_collection = self.mongo_db['migration_status']

    def convert_decimal_to_float(self, value):
        if isinstance(value, decimal.Decimal):
            return float(value)
        return value

    def migrate_product_data(self):
        start_time = datetime.now()
        logging.info("Starting product data migration process...")
        
        try:
            self.temp_product_collection.delete_many({})

            with pyodbc.connect(self.sql_conn_str) as sql_conn:
                cursor = sql_conn.cursor()
                
                query = """
                select 
                case when rtrim(a.Descripcion) ='Sin Caracteristica' then 'SIN SUBPROVEEDOR' ELSE rtrim(a.Descripcion) END as 'ProductoNombreSubProveedor',
                rtrim(prop.Nombre) as 'ProductoNombreProveedor',
                'SIN DocIdentidad' as 'ProductoDocIdentidad',
                rtrim(tp.Descripcion) as 'ProductoNombreTipo',
                p.nivelreposicion as 'ProductoNivelReposicion',
                p.stockmaximo as 'ProductoStockMaximo',
                p.stockminimo as 'ProductoStockMinimo',
                p.pkid as 'ID_Vega',
                rtrim(ps.codigo) as 'ProductoCodigo',
                rtrim(ps.descripcion) as 'ProductoNombre',
                rtrim(m.Descripcion) as 'ProductoMarcaDescripcion',
                rtrim(cl.Descripcion) as 'ProductoLineaDescripcion',
                ps.activo as 'ProductoActivo',
                p.GestionaStock as 'ProductoGestionaStock',
                isnull(p.EsInafecto,0) as 'ProductoEsInafecto',
                p.agrupacion as 'ProductoAgrupacion',
                rtrim(p.Observacion) as 'ProductoObservacion',
                ps.idunidadbase as 'ProductoIDUnidadBase',
                ps.idunidadreferencia as 'ProductoIDUnidadReferencia'
              FROM producto p WITH (NOLOCK)
INNER JOIN productoservicio ps WITH (NOLOCK) 
    ON p.pkid = ps.pkid
INNER JOIN caracteristica a WITH (NOLOCK) 
    ON a.pkid = p.IDCaracteristica4
INNER JOIN Proveedor pr WITH (NOLOCK) 
    ON pr.PKID = p.IDProveedor
INNER JOIN persona prop WITH (NOLOCK) 
    ON prop.PKID = pr.PKID
INNER JOIN TipoProductoServicio tp WITH (NOLOCK) 
    ON tp.PKID = ps.IDTipoProductoServicio
INNER JOIN ClaseProductoServicio cl WITH (NOLOCK) 
    ON cl.PKID = ps.IDClaseProductoServicio
INNER JOIN Marca m WITH (NOLOCK) 
    ON m.PKID = p.IDMarca;
                """
                
                logging.info("Executing SQL query...")
                cursor.execute(query)
                columns = [column[0] for column in cursor.description]
                
                batch_size = 50000
                total_records = 0
                decimal_type = decimal.Decimal
                
                logging.info("📥 Starting streaming data conversion and batch processing...")
                while True:
                    rows = cursor.fetchmany(batch_size)
                    if not rows:
                        break
                    
                    now = datetime.now()
                    batch = []
                    for row in rows:
                        clean_row = [float(v) if isinstance(v, decimal_type) else v for v in row]
                        record = dict(zip(columns, clean_row))
                        record['migration_timestamp'] = now
                        batch.append(record)
                    
                    self.temp_product_collection.insert_many(batch, ordered=False)
                    total_records += len(batch)
                    logging.info(f"Inserted {total_records} records...")
                
                temp_count = self.temp_product_collection.count_documents({})
                logging.info(f"Temporary collection verification: {temp_count} records")
                
                if temp_count > 0:
                    try:
                        self.product_collection.drop()
                    except Exception:
                        pass
                    self.temp_product_collection.rename('vista_General_mercaderia', dropTarget=True)
                    self.product_collection = self.mongo_db['vista_General_mercaderia']
                    logging.info("Collection swap completed")
                else:
                    raise Exception("Temporary collection is empty - aborting swap")
            
            end_time = datetime.now()
            duration = end_time - start_time
            
            self.migration_status_collection.update_one(
                {'migration_type': 'productos_vistav2'},
                {'$set': {
                    'migration_type': 'productos_vistav2',
                    'start_time': start_time,
                    'end_time': end_time,
                    'total_records': total_records,
                    'duration_seconds': duration.total_seconds()
                }},
                upsert=True
            )
            
            indexes = [IndexModel([(column, ASCENDING)], background=True) 
                      for column in self.product_collection.find_one().keys() 
                      if column != '_id']
            
            try:
                self.product_collection.create_indexes(indexes)
                logging.info("Indexes created successfully")
            except Exception as e:
                logging.error(f"Index creation failed: {e}")
            
            logging.info(f"Migration completed: {total_records} records in {duration}")
            
        except Exception as e:
            logging.error("Migration failed!")
            logging.error(traceback.format_exc())
            raise

# Flask application setup
app = Flask(__name__)
app.wsgi_app = ProxyFix(app.wsgi_app)

migration_manager = SQLServerToMongoMigration()

def ejecutar_migracion_productos():
    try:
        migration_manager.migrate_product_data()
    except Exception as e:
        logging.error(f"Scheduled migration failed: {e}")

def tarea_programada():
    current_time = datetime.now().time()
    start_time = datetime.strptime("06:30", "%H:%M").time()
    end_time = datetime.strptime("20:30", "%H:%M").time()
    
    if start_time <= current_time <= end_time:
        ejecutar_migracion_productos()
    else:
        logging.info("Outside scheduled migration window")

def run_schedule():
    while True:
        schedule.run_pending()
        time.sleep(1)

if __name__ == "__main__":
    schedule.every(1).minutes.do(tarea_programada)
    schedule_thread = threading.Thread(target=run_schedule)
    schedule_thread.daemon = True
    schedule_thread.start()
    uvicorn.run(asgi_app, host='0.0.0.0', port=3097)