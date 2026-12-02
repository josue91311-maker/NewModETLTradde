import pyodbc
import pymongo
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

# Configure logging with more detailed output
logging.basicConfig(
    level=logging.INFO, 
    format='%(asctime)s - %(levelname)s - %(message)s',
    filename='migration_log.txt',
    filemode='a'  # Append mode
)
console_handler = logging.StreamHandler()
console_handler.setLevel(logging.INFO)
logging.getLogger().addHandler(console_handler)

class SQLServerToMongoMigration:
    def __init__(self):
        # SQL Server Connection Parameters
        self.sql_conn_str = (
            "DRIVER={SQL Server};"
            "SERVER=192.168.2.16;"
            "DATABASE=Digalimenta41;"
            "UID=Test10;"
            "PWD=Peru2023;"
        )
        
        # MongoDB Connection Parameters
        self.mongo_client = pymongo.MongoClient('mongodb://192.168.2.49:27020')
        self.mongo_db = self.mongo_client['tradde-mixtos']
        
        # Original and Temporary Collection Names
        self.original_collection_name = 'vista_General_cliente'
        self.temp_collection_name = 'vista_General_clientev2_temp'
        
        # Reference to original and temporary collections
        self.original_collection = self.mongo_db[self.original_collection_name]
        self.temp_collection = self.mongo_db[self.temp_collection_name]
        
        # Tracking Collection for Migration Status
        self.migration_status_collection = self.mongo_db['migration_status']

    def migrate_data(self):
        """Migrate data from SQL Server to MongoDB using a temporary collection."""
        start_time = datetime.now()
        logging.info("🚀 Starting data migration process...")
        
        try:
            # Drop temporary collection if it exists
            logging.info("🧹 Preparing temporary collection...")
            self.temp_collection.drop()
            
            # Establish SQL Server Connection
            with pyodbc.connect(self.sql_conn_str) as sql_conn:
                cursor = sql_conn.cursor()
                
                # Updated SQL Query (same as before)
                query = """
                  select 
                 rtrim(p.Nombre) as 'ClienteNombreCompleto' ,
                 rtrim(c4.Descripcion) as 'ClienteCaracteristica4',
                  rtrim(c27.Descripcion) as 'ClienteCaracteristica27',
                   rtrim(c20.Descripcion) as 'ClienteCaracteristica20',
                    rtrim(c21.Descripcion) as 'ClienteCaracteristica21',
                     rtrim(c22.Descripcion) as 'ClienteCaracteristica22',
                      rtrim(c23.Descripcion) as 'ClienteCaracteristica23',
                      p.PKID as 'ID_Vega',
                       rtrim(c24.Descripcion) as 'ClienteCaracteristica24',
                        rtrim(c25.Descripcion) as 'ClienteCaracteristica25',
                         rtrim(c26.Descripcion) as 'ClienteCaracteristica26',
                          rtrim(c28.Descripcion) as 'ClienteCaracteristica28',
                           rtrim(c29.Descripcion) as 'ClienteCaracteristica29',
                            rtrim(c30.Descripcion) as 'ClienteCaracteristica30',
                        rtrim(p.ApellidoMaterno) as 'ClienteApellidoMaterno',rtrim(p.ApellidoPaterno) as 'ClienteApellidoPaterno',
                         p.Activo as 'ClienteActivo',
                        rtrim(p.Codigo) as 'ClienteCodigo',
                        rtrim(p.Email) as 'ClienteEmail',
                        rtrim(p.DocIdentidad) as 'ClienteDocIdentidad' ,
                        rtrim(tc.Descripcion) as 'ClienteNombreTipo',
                        rtrim(cc.Descripcion) as 'ClienteNombreCategoria',
                        c.DiasCredito as 'ClienteDiasCredito' ,  c.CreditoContado  as 'ClienteCreditoContado',
                    rtrim(c.Campo1) as 'ClienteCampo1' ,rtrim(c.Campo2) as 'ClienteCampo2',rtrim(c.Campo3) as 'ClienteCampo3',
                    rtrim(c.Campo4) as 'ClienteCampo4',
                     c.InhabilitadoBonificacion
                     as 'ClienteInhabilitadoBonificacion',
                     c.InhabilitadoDescuento  as 'ClienteInhabilitadoDescuento' 
                     from Cliente c WITH (NOLOCK)
inner join persona p WITH (NOLOCK) on c.PKID=p.pkid
inner join TipoPersona tp WITH (NOLOCK) on tp.PKID=p.IDTipoTercero
inner join TipoCliente tc WITH (NOLOCK) on tc.PKID=c.IDTipoCliente
inner join CategoriaCliente cc WITH (NOLOCK) on cc.PKID=c.IDCategoriaCliente
inner join Caracteristica c4  WITH (NOLOCK) on c4.PKID=c.IDCaracteristica4
inner join Caracteristica c27 WITH (NOLOCK) on c27.PKID=c.IDCaracteristica27
inner join Caracteristica c20 WITH (NOLOCK) on c20.PKID=c.IDCaracteristica20
inner join Caracteristica c21 WITH (NOLOCK) on c21.PKID=c.IDCaracteristica21
inner join Caracteristica c22 WITH (NOLOCK) on c22.PKID=c.IDCaracteristica22
inner join Caracteristica c23 WITH (NOLOCK) on c23.PKID=c.IDCaracteristica23
inner join Caracteristica c24 WITH (NOLOCK) on c24.PKID=c.IDCaracteristica24
inner join Caracteristica c25 WITH (NOLOCK) on c25.PKID=c.IDCaracteristica25
inner join Caracteristica c26 WITH (NOLOCK) on c26.PKID=c.IDCaracteristica26
inner join Caracteristica c28 WITH (NOLOCK) on c28.PKID=c.IDCaracteristica28
inner join Caracteristica c29 WITH (NOLOCK) on c29.PKID=c.IDCaracteristica29
inner join Caracteristica c30 WITH (NOLOCK) on c30.PKID=c.IDCaracteristica30
                """
                
                logging.info("🔍 Executing SQL query...")
                cursor.execute(query)
                columns = [column[0] for column in cursor.description]
                
                # Streaming batch insert to optimize memory and throughput
                batch_size = 50000
                total_records = 0
                
                logging.info("📥 Starting streaming data conversion and batch processing...")
                while True:
                    rows = cursor.fetchmany(batch_size)
                    if not rows:
                        break
                    
                    now = datetime.now()
                    batch = []
                    for row in rows:
                        record = dict(zip(columns, row))
                        record['migration_timestamp'] = now
                        batch.append(record)
                    
                    self.temp_collection.insert_many(batch, ordered=False)
                    total_records += len(batch)
                    logging.info(f"📊 Inserted {total_records} records into temporary collection...")
            
            # Drop original collection and rename temporary collection
            logging.info("🔄 Performing atomic collection rename...")
            try:
                try:
                    self.original_collection.drop()
                except Exception:
                    pass
                self.temp_collection.rename(self.original_collection_name, dropTarget=True)
                self.original_collection = self.mongo_db[self.original_collection_name]
                logging.info("✅ Collection swap completed successfully")
            except Exception as e:
                logging.error(f"❌ Collection swap failed: {e}")
                raise
            
            # Calculate and log migration duration
            end_time = datetime.now()
            duration = end_time - start_time
            
            # Update migration status
            migration_status = {
                'migration_type': self.original_collection_name,
                'start_time': start_time,
                'end_time': end_time,
                'total_records': total_records,
                'duration_seconds': duration.total_seconds()
            }
            
            # Insert or update migration status
            self.migration_status_collection.update_one(
                {'migration_type': self.original_collection_name},
                {'$set': migration_status},
                upsert=True
            )
            
            try:
                indexes = [
                    pymongo.IndexModel([(column, pymongo.ASCENDING)], background=True)
                    for column in self.original_collection.find_one().keys()
                    if column != '_id'
                ]
                self.original_collection.create_indexes(indexes)
                logging.info(f"Índices ({len(indexes)}) creados en lote exitosamente.")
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

if __name__ == "__main__":
    schedule.every(10).minutes.do(tarea_programada)
    schedule_thread = threading.Thread(target=run_schedule)
    schedule_thread.daemon = True
    schedule_thread.start()
    uvicorn.run(asgi_app, host='0.0.0.0', port=3079)