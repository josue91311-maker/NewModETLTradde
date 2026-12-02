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
            "DATABASE=Digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        self.product_collection = self.mongo_db['conversion_tablamercaderias']
        self.temp_product_collection = self.mongo_db['conversion_tablamercaderiasv2_temp']
        self.migration_status_collection = self.mongo_db['migration_status']

    def convert_decimal_to_float(self, value):
        """Convert Decimal to float to ensure MongoDB compatibility."""
        if isinstance(value, decimal.Decimal):
            return float(value)
        return value

    def migrate_product_data(self):
        start_time = datetime.now()
        logging.info("🚀 Starting product data migration process...")
        
        try:
            # Clear temporary collection
            logging.info("🧹 Clearing temporary product collection...")
            self.temp_product_collection.delete_many({})

            with pyodbc.connect(self.sql_conn_str) as sql_conn:
                cursor = sql_conn.cursor()
                
                query = """
                  select p.pkid as 'ID_Vega',p.idmarca as 'IDVegaMarca',ps.idclaseproductoservicio as 'IDVegaLinea',rtrim(ps.codigo) as 'ProductoCodigo',ps.IDTipoProductoServicio as 'IDVegaTipoProducto',
ps.activo as 'ProductoActivo',p.GestionaStock as 'ProductoGestionaStock',p.agrupacion as 'ProductoAgrupacion',p.nivelreposicion as 'ProductoNivelReposicion',rtrim(ps.descripcion) as 'ProductoNombre'
,p.stockmaximo as 'ProductoStockMaximo',p.stockminimo as 'ProductoStockMinimo', rtrim(ps.codigoafinidad) as 'ProductoCodigoAfinidad',rtrim(ps.codigoafinidad) as 'ProductoCodigoAfinidad2',
rtrim(ps.codigoproductosunat) as 'ProductoCodigoSunat',rtrim(ps.descripcionresumida) as 'ProductoDescripcionResumida',rtrim(p.Observacion) as 'ProductoObservacion',ps.idunidadbase as 'ProductoIDUnidadBase',ps.idunidadreferencia as 'ProductoIDUnidadReferencia',
p.IDProveedor as 'IDVegaProveedor'
FROM producto p WITH (NOLOCK)
INNER JOIN productoservicio ps WITH (NOLOCK) 
    ON p.pkid = ps.pkid;
                """
                
                logging.info("🔍 Executing SQL query...")
                cursor.execute(query)
                columns = [column[0] for column in cursor.description]
                
                batch_size = 50000
                total_records = 0
                decimal_type = decimal.Decimal
                
                logging.info("📥 Loading product data into temporary collection...")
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
                    logging.info(f"📊 Inserted {total_records} product records into temp collection...")
                
                # Verify temporary collection data
                temp_count = self.temp_product_collection.count_documents({})
                logging.info(f"✔️ Temporary product collection verification: {temp_count} records")
                
                if temp_count > 0:
                    # Rename collections to swap temp and main
                    logging.info("🔄 Swapping temporary and main product collections...")
                    try:
                        # Drop the old main collection if it exists
                        try:
                            self.product_collection.drop()
                        except Exception:
                            pass
                        # Rename temp to main using dropTarget=True to avoid NamespaceExists
                        self.temp_product_collection.rename('conversion_tablamercaderias', dropTarget=True)
                        self.product_collection = self.mongo_db['conversion_tablamercaderias']
                        logging.info("✅ Product collection swap completed successfully")
                    except Exception as e:
                        logging.error(f"❌ Product collection swap failed: {e}")
                        raise
                else:
                    raise Exception("Temporary product collection is empty - aborting swap")
            
            end_time = datetime.now()
            duration = end_time - start_time
            
            migration_status = {
                'migration_type': 'productos_v2',
                'start_time': start_time,
                'end_time': end_time,
                'total_records': total_records,
                'duration_seconds': duration.total_seconds()
            }
            
            self.migration_status_collection.update_one(
                {'migration_type': 'productos_v2'},
                {'$set': migration_status},
                upsert=True
            )
            
            # Create indexes
            indexes = []
            columns = self.product_collection.find_one().keys()

            # Create indexes for all columns except '_id'
            for column in columns:
                if column != '_id':
                    indexes.append(IndexModel([(column, ASCENDING)], background=True))

            try:
                self.product_collection.create_indexes(indexes)
                logging.info("Product collection indexes created successfully.")
            except Exception as e:
                logging.error(f"Could not create product collection indexes: {e}")
            
            logging.info(f"✅ Product migration completed successfully!")
            logging.info(f"📈 Total Product Records Migrated: {total_records}")
            logging.info(f"⏱️ Total Duration: {duration}")
            
        except Exception as e:
            logging.error("❌ Product migration failed!")
            logging.error(traceback.format_exc())
            raise

# Flask Application Setup remains the same
app = Flask(__name__)
app.wsgi_app = ProxyFix(app.wsgi_app)

migration_manager = SQLServerToMongoMigration()

def ejecutar_migracion_productos():
    try:
        migration_manager.migrate_product_data()
    except Exception as e:
        logging.error(f"Scheduled product migration failed: {e}")

def tarea_programada():
    # Obtener la hora actual
    current_time = datetime.now().time()
    # Verificar si estamos dentro del intervalo de 6:30 AM a 7:30 PM
    start_time = datetime.strptime("06:30", "%H:%M").time()
    end_time = datetime.strptime("20:30", "%H:%M").time()
    
    if start_time <= current_time <= end_time:
        ejecutar_migracion_productos()
    else:
        logging.info("Fuera del intervalo de tiempo programado para migración de productos.")

def run_schedule():
    while True:
        schedule.run_pending()
        time.sleep(1)

if __name__ == "__main__":
    schedule.every(1).minutes.do(tarea_programada)
    schedule_thread = threading.Thread(target=run_schedule)
    schedule_thread.daemon = True
    schedule_thread.start()
    uvicorn.run(asgi_app, host='0.0.0.0', port=3089)