import pyodbc
import pymongo
from datetime import datetime, timezone
from bson.decimal128 import Decimal128

# Configuración de la conexión a SQL Server
sql_server_conn_str = 'DRIVER={SQL Server};SERVER=192.168.2.36;DATABASE=distribucion;UID=Test10;PWD=Peru2023'

# Configuración de la conexión a MongoDB
mongo_client = pymongo.MongoClient("mongodb://192.168.2.49:27017/")
mongo_db = mongo_client["analytics-b2b"]
mongo_collection = mongo_db["pg_2_cuotasclientes_detergentes"]

# La consulta SQL actualizada
sql_query = '''
SELECT 
    PKID,
    rtrim(ClienteCodigo) as ClienteCodigo,
    PeriodoDescripcion,
    Cuota,
    PorcentajeDescuento,
    rtrim(Sucursal) as Sucursal,
    Inicio,
    Fin
FROM SVBD7524.DIGALIMENTA41.[GrupoVega].[PG_REBATE_DETERGENTE]
'''

def etl_process_cuotareabtte_DETERGENTE():
    print("Proceso ETL comenzando cuota rebatte...")
    
    # Conexión a SQL Server y ejecución de la consulta
    conn = pyodbc.connect(sql_server_conn_str)
    cursor = conn.cursor()
    cursor.execute(sql_query)
    
    # Obtener los resultados
    columns = [column[0] for column in cursor.description]
    results = []
    for row in cursor.fetchall():
        results.append(dict(zip(columns, row)))
    
    conn.close()
    
    # Eliminar todos los documentos existentes en la colección de MongoDB
    mongo_collection.delete_many({})
    
    # Insertar los nuevos documentos en MongoDB
    current_time = datetime.now(timezone.utc)
    for row in results:
        # Convertir los tipos de datos
        row['PKID'] = int(row['PKID'])
        row['ClienteCodigo'] = str(row['ClienteCodigo'])
        row['PeriodoDescripcion'] = str(row['PeriodoDescripcion'])
        row['Cuota'] = float(row['Cuota'])  # Convertir a Decimal128 para precisión
        row['PorcentajeDescuento'] = float(row['PorcentajeDescuento'])  # Convertir a Decimal128 para precisión
        row['Sucursal'] = str(row['Sucursal'])
        
        # Convertir las fechas de string a datetime
        row['Inicio'] = datetime.strptime(row['Inicio'], '%Y-%m-%d').replace(tzinfo=timezone.utc)
        row['Fin'] = datetime.strptime(row['Fin'], '%Y-%m-%d').replace(tzinfo=timezone.utc)
        
        row['update'] = current_time
        row['create'] = current_time
        
        mongo_collection.insert_one(row)
    
    print(f"Proceso ETL finalizado cuota rebbate detergente. Se insertaron {len(results)} documentos en MongoDB.")

if __name__ == "__main__":
    etl_process_cuotareabtte_DETERGENTE()
