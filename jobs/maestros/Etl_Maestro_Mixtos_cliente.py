import pyodbc
import schedule
import threading
import time
from flask import Flask, jsonify
from asgiref.wsgi import WsgiToAsgi
import pymongo
from pymongo import MongoClient, UpdateOne
from datetime import datetime, timedelta
from flask_cors import CORS
import subprocess
import os
import sys
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed



app = Flask(__name__)
CORS(app)
# Definir las cadenas de conexión para las bases de datos origen y destino
conexion_origen_str = 'DRIVER={SQL Server};SERVER=192.168.2.16;DATABASE=Digalimenta41;UID=Test10;PWD=Peru2023'
conexion_destino_str = 'DRIVER={SQL Server};SERVER=192.168.2.50;DATABASE=Distribucion;UID=Test10;PWD=Peru2023'

# Configuración de MongoDB AUDITORIA
client = MongoClient('mongodb://192.168.2.49:27020/')
db = client['tradde-mixtos']
coleccion = db['Auditoria_Api']
NOMBRE_APP1 = "ETL_MIXTOS_MASTER_DISTRITO"
NOMBRE_APP2 = "ETL_MIXTOS_MASTER_PROVINCIA"
NOMBRE_APP3 = "ETL_MIXTOS_MASTER_DEPARTAMENTO"
NOMBRE_APP4 = "ETL_MIXTOS_MASTER_TIPOTERCERO"
NOMBRE_APP5 = "ETL_MIXTOS_MASTER_TIPODOCUMENTO"
NOMBRE_APP6 = "ETL_MIXTOS_MASTER_ZONA"
NOMBRE_APP7 = "ETL_MIXTOS_MASTER_DIRCLIENTE"
NOMBRE_APP8 = "ETL_MIXTOS_MASTER_CL_PERSONA"
NOMBRE_APP9 = "ETL_MIXTOS_CATEGORIACLIENTE"
NOMBRE_APP10 = "ETL_MIXTOS_TIPOCLIENTE"
NOMBRE_APP11 = "ETL_MIXTOS_CLIENTE"
NOMBRE_APP12 = "ETL_MIXTOS_MASTER_DIRECCION"
NOMBRE_APP13 = "ETL_MIXTOS_CARACTERISTICA"

def log_completion(log_file_path):
    """Registra la fecha y hora de finalización del proceso en un archivo de texto."""
    with open(log_file_path, 'a') as log_file:
        completion_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        log_message = f"Proceso completado a las: {completion_time}\n"
        log_file.write(log_message)
    print("Registro de finalización escrito en el archivo de log.")
    
def registrar_o_actualizar_mongodb(nombre_app, inicio_ejecucion, fin_ejecucion, duracion, resultado, error=None):
    duracion_hms = str(timedelta(seconds=duracion))
    # Asumiendo que el campo "nombre_app" es único y queremos mantener un documento por aplicación
    documento = {
        "$set": {
            "inicio_ejecucion": inicio_ejecucion,
            "fin_ejecucion": fin_ejecucion,
            "duracion_hms": duracion_hms,  # Nuevo campo para la duración en formato hh:mm:ss
            "duracion": duracion,
            "resultado": resultado,
            "error": error,
            # "proxima_ejecucion": Aquí deberías calcular la próxima ejecución si fuera posible
        }
    }
    coleccion.update_one({"nombre_app": nombre_app}, documento, upsert=True)
    print("Registro de ejecución actualizado en MongoDB.")

def generar_csv_distrito():
    print("Comenzando la ejecución del script para la tabla Distrito...")
    
    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['Distrito']

    try:
        # Obtener datos de la tabla origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('SELECT d.PKID, d.IDProvincia, rtrim(d.Descripcion) as Descripcion, rtrim(d.Ubigeo) as Ubigeo FROM Distrito d')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.PKID,
                "IDProvincia": fila.IDProvincia,
                "Descripcion": fila.Descripcion,
                "Ubigeo": fila.Ubigeo
            }

            # Buscar si el documento ya existe en MongoDB
            resultado = coleccion.update_one(
                {"ID_Vega": fila.PKID},
                {"$set": documento},
                upsert=True
            )

            if resultado.matched_count == 0:
                num_docs_insertados += 1
            elif resultado.modified_count > 0:
                num_docs_actualizados += 1

        # Mensaje final
        mensaje = f"Script ejecutado exitosamente. Se insertaron {num_docs_insertados} documentos y se actualizaron {num_docs_actualizados} documentos."
        print(mensaje)

        # Obtener la fecha y hora de fin de la ejecución
        fin_ejecucion = datetime.now()

        # Calcular la duración de la ejecución
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()

        # Definir el resultado de la ejecución
        resultado = "Éxito"

        # Llamar a la función para registrar o actualizar en MongoDB
        registrar_o_actualizar_mongodb(NOMBRE_APP1, inicio_ejecucion, fin_ejecucion, duracion, resultado)

        # Retornar el número de documentos insertados y actualizados
        return num_docs_insertados, num_docs_actualizados

    except Exception as e:
        # En caso de error, registrar el error en el registro de auditoría
        fin_ejecucion = datetime.now()
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()
        registrar_o_actualizar_mongodb(NOMBRE_APP1, inicio_ejecucion, fin_ejecucion, duracion, "Error", str(e))
        raise  # Re-raise the exception to propagate it further
        
    finally:
        # Cerrar cursor y conexión de SQL Server
        cursor_origen.close()
        conexion_origen.close()
        # Cerrar conexión de MongoDB
        client.close()

 

def generar_csv_provincia():
    # Mensaje de inicio de la ejecución
    print("Comenzando la ejecución del script para la tabla Provincia...")
    
    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['Provincia']

    try:
        # Obtener datos de la tabla origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('SELECT p1.PKID, p1.IDDepartamento, rtrim(p1.Descripcion) as Descripcion, rtrim(p1.Ubigeo) as Ubigeo '
                              'FROM Provincia p1 '                )
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.PKID,
                "IDDepartamento": fila.IDDepartamento,
                "Descripcion": fila.Descripcion,
                "Ubigeo": fila.Ubigeo
            }

            # Buscar si el documento ya existe en MongoDB
            resultado = coleccion.update_one(
                {"ID_Vega": fila.PKID},
                {"$set": documento},
                upsert=True
            )

            if resultado.matched_count == 0:
                num_docs_insertados += 1
            elif resultado.modified_count > 0:
                num_docs_actualizados += 1

        # Mensaje final
        mensaje = f"Script ejecutado exitosamente. Se insertaron {num_docs_insertados} documentos y se actualizaron {num_docs_actualizados} documentos."
        print(mensaje)

        # Obtener la fecha y hora de fin de la ejecución
        fin_ejecucion = datetime.now()

        # Calcular la duración de la ejecución
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()

        # Definir el resultado de la ejecución
        resultado = "Éxito"

        # Llamar a la función para registrar o actualizar en MongoDB
        registrar_o_actualizar_mongodb(NOMBRE_APP2, inicio_ejecucion, fin_ejecucion, duracion, resultado)

        # Retornar el número de documentos insertados y actualizados
        return num_docs_insertados, num_docs_actualizados

    except Exception as e:
        # En caso de error, registrar el error en el registro de auditoría
        fin_ejecucion = datetime.now()
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()
        registrar_o_actualizar_mongodb(NOMBRE_APP2, inicio_ejecucion, fin_ejecucion, duracion, "Error", str(e))
        raise  # Re-lanzar la excepción

    finally:
        # Cerrar cursor y conexión de SQL Server
        cursor_origen.close()
        conexion_origen.close()
        # Cerrar conexión de MongoDB
        client.close()

    
def generar_csv_departamento():
    print("Comenzando la ejecución del script para la tabla Departamento...")
    
    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['Departamento']

    try:
        # Obtener datos de la tabla origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('SELECT PKID, RTRIM(Descripcion) AS Descripcion, RTRIM(Ubigeo) AS Ubigeo FROM Departamento')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.PKID,
                "Descripcion": fila.Descripcion,
                "Ubigeo": fila.Ubigeo
            }

            # Buscar si el documento ya existe en MongoDB
            resultado = coleccion.update_one(
                {"ID_Vega": fila.PKID},
                {"$set": documento},
                upsert=True
            )

            if resultado.matched_count == 0:
                num_docs_insertados += 1
            elif resultado.modified_count > 0:
                num_docs_actualizados += 1

        # Mensaje final
        mensaje = f"Script ejecutado exitosamente. Se insertaron {num_docs_insertados} documentos y se actualizaron {num_docs_actualizados} documentos."
        print(mensaje)

        # Obtener la fecha y hora de fin de la ejecución
        fin_ejecucion = datetime.now()

        # Calcular la duración de la ejecución
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()

        # Definir el resultado de la ejecución
        resultado = "Éxito"

        # Llamar a la función para registrar o actualizar en MongoDB
        registrar_o_actualizar_mongodb(NOMBRE_APP3, inicio_ejecucion, fin_ejecucion, duracion, resultado)

        # Retornar el número de documentos insertados y actualizados
        return num_docs_insertados, num_docs_actualizados

    except Exception as e:
        # En caso de error, registrar el error en el registro de auditoría
        fin_ejecucion = datetime.now()
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()
        registrar_o_actualizar_mongodb(NOMBRE_APP3, inicio_ejecucion, fin_ejecucion, duracion, "Error", str(e))
        raise  # Re-raise the exception to propagate it further

    finally:
        # Cerrar cursor y conexión de SQL Server
        cursor_origen.close()
        conexion_origen.close()
        # Cerrar conexión de MongoDB
        client.close()

        
def generar_csv_tipo_tercero():
    print("Comenzando la ejecución del script para la vista TipoTercero...")
    
    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['TipoTercero']

    try:
        # Obtener datos de la vista TipoTercero en la base de datos origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('SELECT PKID, RTRIM(Codigo) AS Codigo, RTRIM(Descripcion) AS Descripcion FROM TipoTercero')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.PKID,
                "Codigo": fila.Codigo,
                "Descripcion": fila.Descripcion
            }

            # Buscar si el documento ya existe en MongoDB
            resultado = coleccion.update_one(
                {"ID_Vega": fila.PKID},
                {"$set": documento},
                upsert=True
            )

            if resultado.matched_count == 0:
                num_docs_insertados += 1
            elif resultado.modified_count > 0:
                num_docs_actualizados += 1

        # Mensaje final
        mensaje = f"Script ejecutado exitosamente. Se insertaron {num_docs_insertados} documentos y se actualizaron {num_docs_actualizados} documentos."
        print(mensaje)

        # Obtener la fecha y hora de fin de la ejecución
        fin_ejecucion = datetime.now()

        # Calcular la duración de la ejecución
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()

        # Definir el resultado de la ejecución
        resultado = "Éxito"

        # Llamar a la función para registrar o actualizar en MongoDB
        registrar_o_actualizar_mongodb(NOMBRE_APP4, inicio_ejecucion, fin_ejecucion, duracion, resultado)

        # Retornar el número de documentos insertados y actualizados
        return num_docs_insertados, num_docs_actualizados

    except Exception as e:
        # En caso de error, registrar el error en el registro de auditoría
        fin_ejecucion = datetime.now()
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()
        registrar_o_actualizar_mongodb(NOMBRE_APP4, inicio_ejecucion, fin_ejecucion, duracion, "Error", str(e))
        raise  # Re-raise the exception to propagate it further
        
    finally:
        # Cerrar cursor y conexión de SQL Server
        cursor_origen.close()
        conexion_origen.close()
        # Cerrar conexión de MongoDB
        client.close()

def generar_csv_tipo_doc_identidad():
    print("Comenzando la ejecución del script para la vista TipoDocIdentidad...")

    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['TipoDocIdentidad']

    try:
        # Obtener datos de la vista TipoDocIdentidad en la base de datos origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('SELECT PKID, RTRIM(Codigo) AS Codigo, RTRIM(Descripcion) AS Descripcion, Longitud, Abreviacion FROM TipoDocIdentidad')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.PKID,
                "Codigo": str(fila.Codigo),  # Asegurarse de que Código sea una cadena
                "Descripcion": str(fila.Descripcion),  # Asegurarse de que Descripción sea una cadena
                "Longitud": int(fila.Longitud) if fila.Longitud is not None else None,  # Convertir Longitud a entero
                "Abreviacion": str(fila.Abreviacion)  # Asegurarse de que Abreviación sea una cadena
            }

            # Buscar si el documento ya existe en MongoDB
            resultado = coleccion.update_one(
                {"ID_Vega": fila.PKID},
                {"$set": documento},
                upsert=True
            )

            if resultado.matched_count == 0:
                num_docs_insertados += 1
            elif resultado.modified_count > 0:
                num_docs_actualizados += 1

        # Mensaje final
        mensaje = f"Script ejecutado exitosamente. Se insertaron {num_docs_insertados} documentos y se actualizaron {num_docs_actualizados} documentos."
        print(mensaje)

        # Obtener la fecha y hora de fin de la ejecución
        fin_ejecucion = datetime.now()

        # Calcular la duración de la ejecución
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()

        # Definir el resultado de la ejecución
        resultado = "Éxito"

        # Llamar a la función para registrar o actualizar en MongoDB
        registrar_o_actualizar_mongodb(NOMBRE_APP5, inicio_ejecucion, fin_ejecucion, duracion, resultado)

        # Retornar el número de documentos insertados y actualizados
        return num_docs_insertados, num_docs_actualizados

    except Exception as e:
        # En caso de error, registrar el error en el registro de auditoría
        fin_ejecucion = datetime.now()
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()
        registrar_o_actualizar_mongodb(NOMBRE_APP5, inicio_ejecucion, fin_ejecucion, duracion, "Error", str(e))
        raise  # Re-raise the exception to propagate it further
        
    finally:
        # Cerrar cursor y conexión de SQL Server
        cursor_origen.close()
        conexion_origen.close()
        # Cerrar conexión de MongoDB
        client.close()

        
def generar_csv_zona():
    print("Comenzando la ejecución del script para la vista Zona...")

    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['Zona']

    try:
        inicio_ejecucion = datetime.now()

        # Leer datos de SQL Server en chunks
        chunksize = 100000  # Ajusta este valor según la memoria disponible
        query = 'SELECT PKID, IDZonaPadre, Descripcion, Codigo, Activo, Nivel, SubZonas, CodigoPostal, Venta, Reparto, GestionaRecargos, PorcentajeRecargo, Cobranza FROM Zona'
        
        num_docs_insertados = 0
        num_docs_actualizados = 0

        def process_chunk(chunk):
            operations = []
            for _, row in chunk.iterrows():
                documento = {
                    "ID_Vega": int(row.PKID),
                    "IDZonaPadre": int(row.IDZonaPadre) if pd.notna(row.IDZonaPadre) else None,
                    "Descripcion": str(row.Descripcion),
                    "Codigo": str(row.Codigo),
                    "Activo": bool(row.Activo) if pd.notna(row.Activo) else None,
                    "Nivel": int(row.Nivel) if pd.notna(row.Nivel) else None,
                    "SubZonas": bool(row.SubZonas),
                    "CodigoPostal": str(row.CodigoPostal),
                    "Venta": bool(row.Venta) if pd.notna(row.Venta) else None,
                    "Reparto": bool(row.Reparto) if pd.notna(row.Reparto) else None,
                    "GestionaRecargos": str(row.GestionaRecargos) if pd.notna(row.GestionaRecargos) else None,
                    "PorcentajeRecargo": float(row.PorcentajeRecargo) if pd.notna(row.PorcentajeRecargo) else None,
                    "Cobranza": bool(row.Cobranza)
                }
                operations.append(UpdateOne({"ID_Vega": documento["ID_Vega"]}, {"$set": documento}, upsert=True))
            
            result = coleccion.bulk_write(operations, ordered=False)
            return result.upserted_count, result.modified_count

        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = []
            for chunk in pd.read_sql(query, conexion_origen, chunksize=chunksize):
                futures.append(executor.submit(process_chunk, chunk))
            
            for future in as_completed(futures):
                inserted, updated = future.result()
                num_docs_insertados += inserted
                num_docs_actualizados += updated

        mensaje = f"Script ejecutado exitosamente. Se insertaron {num_docs_insertados} documentos y se actualizaron {num_docs_actualizados} documentos."
        print(mensaje)

        fin_ejecucion = datetime.now()
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()
        resultado = "Éxito"

        registrar_o_actualizar_mongodb(NOMBRE_APP6, inicio_ejecucion, fin_ejecucion, duracion, resultado)

        return num_docs_insertados, num_docs_actualizados

    except Exception as e:
        fin_ejecucion = datetime.now()
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()
        registrar_o_actualizar_mongodb(NOMBRE_APP6, inicio_ejecucion, fin_ejecucion, duracion, "Error", str(e))
        raise

    finally:
        conexion_origen.close()
        client.close()


def obtener_ruta_script(nombre_script):
    """Busca el script secundario priorizando la carpeta local cargas_independientes."""
    base_dir = os.path.dirname(os.path.abspath(__file__))
    posibles = [
        os.path.join(base_dir, 'cargas_independientes', nombre_script),
        os.path.abspath(os.path.join(base_dir, '..', 'cargas_independientes', nombre_script)),
        rf'C:\EtlTradde\Proyecto_davinci_back\NuevoJobs\ETLHub\jobs\maestros\cargas_independientes\{nombre_script}',
        rf'C:\EtlTradde\Proyecto_davinci_back\NuevoJobs\ETLHub\jobs\cargas_independientes\{nombre_script}',
        rf'C:\EtlTradde\Proyecto_davinci_back\Carga_Mixtos\cargas_independientes\{nombre_script}',
        rf'C:\EtlTradde\Proyecto_davinci_back\Carga_valvoline\cargas_independientes\{nombre_script}',
        rf'C:\EtlTradde\Proyecto_davinci_back\Carga_vegatiendas\cargas_independientes\{nombre_script}',
    ]
    for p in posibles:
        if os.path.exists(p):
            return p
    return posibles[0]


def generar_csv_direccion_cliente():
    print("Iniciando la generación del CSV de dirección del cliente...")
    try:
        script_path = obtener_ruta_script('carga_direccion_cliente.py')
        result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, encoding='utf-8', errors='replace')
        if result.returncode == 0:
            print("Ejecución exitosa de direccion_cliente")
            print(result.stdout)
        else:
            print("Error en la ejecución de direccion_cliente")
            print(result.stderr)
    except Exception as e:
        print(f"Error al intentar ejecutar direccion_cliente: {e}")

def generar_csv_persona_master_cliente():
    print("Iniciando la generación del master cliente...")
    try:
        script_path = obtener_ruta_script('carga_master_cliente.py')
        result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, encoding='utf-8', errors='replace')
        if result.returncode == 0:
            print("Ejecución exitosa de carga_master_cliente")
            print(result.stdout)
        else:
            print("Error en la ejecución de carga_master_cliente")
            print(result.stderr)
    except Exception as e:
        print(f"Error al intentar ejecutar carga_master_cliente: {e}")

def generar_csv_categoria_cliente():
    print("Comenzando la ejecución del script para la tabla CategoriaCliente...")

    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['CategoriaCliente']

    try:
        # Obtener datos de la tabla CategoriaCliente en la base de datos origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('''
            SELECT RTRIM(Descripcion) AS Descripcion, PorDefecto, Activo, Codigo, PKID 
            FROM CategoriaCliente
        ''')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.PKID,
                "Descripcion": str(fila.Descripcion),
                "PorDefecto": bool(fila.PorDefecto),
                "Activo": bool(fila.Activo),
                "Codigo": str(fila.Codigo)
            }

            # Buscar si el documento ya existe en MongoDB y actualizarlo o insertarlo
            resultado = coleccion.update_one(
                {"ID_Vega": fila.PKID},
                {"$set": documento},
                upsert=True
            )

            if resultado.matched_count == 0:
                num_docs_insertados += 1
            elif resultado.modified_count > 0:
                num_docs_actualizados += 1

        # Mensaje final
        mensaje = f"Script ejecutado exitosamente. Se insertaron {num_docs_insertados} documentos y se actualizaron {num_docs_actualizados} documentos."
        print(mensaje)

        # Obtener la fecha y hora de fin de la ejecución
        fin_ejecucion = datetime.now()

        # Calcular la duración de la ejecución
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()

        # Definir el resultado de la ejecución
        resultado = "Éxito"

        # Llamar a la función para registrar o actualizar en MongoDB
        registrar_o_actualizar_mongodb(NOMBRE_APP9, inicio_ejecucion, fin_ejecucion, duracion, resultado)

        # Retornar el número de documentos insertados y actualizados
        return num_docs_insertados, num_docs_actualizados

    except Exception as e:
        # En caso de error, registrar el error en el registro de auditoría
        fin_ejecucion = datetime.now()
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()
        registrar_o_actualizar_mongodb(NOMBRE_APP9, inicio_ejecucion, fin_ejecucion, duracion, "Error", str(e))
        raise  # Re-raise the exception to propagate it further

    finally:
        # Cerrar cursor y conexión de SQL Server
        cursor_origen.close()
        conexion_origen.close()
        # Cerrar conexión de MongoDB
        client.close()

def generar_csv_tipo_cliente():
    print("Comenzando la ejecución del script para la tabla TipoCliente...")

    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['TipoCliente']

    try:
        # Obtener datos de la tabla TipoCliente en la base de datos origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('''
            SELECT RTRIM(Codigo) AS Codigo, RTRIM(Descripcion) AS Descripcion, PKID
            FROM TIPOCLIENTE
        ''')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.PKID,
                "Codigo": str(fila.Codigo),  # Asegurarse de que Código sea una cadena
                "Descripcion": str(fila.Descripcion)  # Asegurarse de que Descripción sea una cadena
            }

            # Buscar si el documento ya existe en MongoDB
            resultado = coleccion.update_one(
                {"ID_Vega": fila.PKID},
                {"$set": documento},
                upsert=True
            )

            if resultado.matched_count == 0:
                num_docs_insertados += 1
            elif resultado.modified_count > 0:
                num_docs_actualizados += 1

        # Mensaje final
        mensaje = f"Script ejecutado exitosamente. Se insertaron {num_docs_insertados} documentos y se actualizaron {num_docs_actualizados} documentos."
        print(mensaje)

        # Obtener la fecha y hora de fin de la ejecución
        fin_ejecucion = datetime.now()

        # Calcular la duración de la ejecución
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()

        # Definir el resultado de la ejecución
        resultado = "Éxito"

        # Llamar a la función para registrar o actualizar en MongoDB
        registrar_o_actualizar_mongodb(NOMBRE_APP10, inicio_ejecucion, fin_ejecucion, duracion, resultado)

        # Retornar el número de documentos insertados y actualizados
        return num_docs_insertados, num_docs_actualizados

    except Exception as e:
        # En caso de error, registrar el error en el registro de auditoría
        fin_ejecucion = datetime.now()
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()
        registrar_o_actualizar_mongodb(NOMBRE_APP10, inicio_ejecucion, fin_ejecucion, duracion, "Error", str(e))
        raise  # Re-raise the exception to propagate it further
        
    finally:
        # Cerrar cursor y conexión de SQL Server
        cursor_origen.close()
        conexion_origen.close()
        # Cerrar conexión de MongoDB
        client.close()


def generar_csv_cliente():
    print("Iniciando la generación del cliente...")
    try:
        script_path = obtener_ruta_script('carga_cliente.py')
        result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, encoding='utf-8', errors='replace')
        if result.returncode == 0:
            print("Ejecución exitosa de carga_cliente")
            print(result.stdout)
        else:
            print("Error en la ejecución de carga_cliente")
            print(result.stderr)
    except Exception as e:
        print(f"Error al intentar ejecutar carga_cliente: {e}")



def generar_csv_direccion():
    print("Iniciando la generación del direccion...")
    try:
        script_path = obtener_ruta_script('carga_direccion.py')
        result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, encoding='utf-8', errors='replace')
        if result.returncode == 0:
            print("Ejecución exitosa de carga_direccion")
            print(result.stdout)
        else:
            print("Error en la ejecución de carga_direccion")
            print(result.stderr)
    except Exception as e:
        print(f"Error al intentar ejecutar carga_direccion: {e}")



#-----
def generar_csv_caracteristica():
    print("Comenzando la ejecución del script para la tabla caracteristica...")

    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['caracteristica']

    try:
        # Obtener datos de la tabla TipoCliente en la base de datos origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('''
            SELECT c.PKID as ID_Vega, rtrim(t.Descripcion) as TipoCaracteristica, c.Descripcion as Caracteristica
            FROM Caracteristica c 
            INNER JOIN TipoCaracteristica t ON c.IDTipoCaracteristica = t.PKID
            WHERE c.IDTipoCaracteristica IN (300000029, 0, 300000075, 300000031,300000025)
        ''')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.ID_Vega,
                "TipoCaracteristica": str(fila.TipoCaracteristica),  # Asegurarse de que Código sea una cadena
                "Caracteristica": str(fila.Caracteristica)  # Asegurarse de que Descripción sea una cadena
            }

            # Buscar si el documento ya existe en MongoDB
            resultado = coleccion.update_one(
                {"ID_Vega": fila.ID_Vega},
                {"$set": documento},
                upsert=True
            )

            if resultado.matched_count == 0:
                num_docs_insertados += 1
            elif resultado.modified_count > 0:
                num_docs_actualizados += 1

        # Mensaje final
        mensaje = f"Script ejecutado exitosamente. Se insertaron {num_docs_insertados} documentos y se actualizaron {num_docs_actualizados} documentos."
        print(mensaje)

        # Obtener la fecha y hora de fin de la ejecución
        fin_ejecucion = datetime.now()

        # Calcular la duración de la ejecución
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()

        # Definir el resultado de la ejecución
        resultado = "Éxito"

        # Llamar a la función para registrar o actualizar en MongoDB
        registrar_o_actualizar_mongodb(NOMBRE_APP13, inicio_ejecucion, fin_ejecucion, duracion, resultado)

        # Retornar el número de documentos insertados y actualizados
        return num_docs_insertados, num_docs_actualizados

    except Exception as e:
        # En caso de error, registrar el error en el registro de auditoría
        fin_ejecucion = datetime.now()
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()
        registrar_o_actualizar_mongodb(NOMBRE_APP10, inicio_ejecucion, fin_ejecucion, duracion, "Error", str(e))
        raise  # Re-raise the exception to propagate it further
        
    finally:
        # Cerrar cursor y conexión de SQL Server
        cursor_origen.close()
        conexion_origen.close()
        # Cerrar conexión de MongoDB
        client.close()

#------
def update_mongodb_conversiontablaclientes():
    print("Iniciando la generación del conversion_tablaclientes...")
    try:
        script_path = obtener_ruta_script('conversion_clientes.py')
        result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, encoding='utf-8', errors='replace')
        if result.returncode == 0:
            print("Ejecución exitosa de conversion_tablaclientes")
            print(result.stdout)
            log_file_path = r'C:\EtlTradde\Proyecto_davinci_back\Carga_valvoline\log\process_log_cliente.txt' 
            try:
                log_completion(log_file_path)
            except Exception:
                pass
        else:
            print("Error en la ejecución de conversion_tablaclientes")
            print(result.stderr)
    except Exception as e:
        print(f"Error al intentar ejecutar conversion_tablaclientes: {e}")
    
def update_mongodb_vista_cliente():
    print("Iniciando la generación del vista cliente...")
    try:
        script_path = obtener_ruta_script('vista_general_cliente.py')
        result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, encoding='utf-8', errors='replace')
        if result.returncode == 0:
            print("Ejecución exitosa de vista cliente")
            log_file_path = r'C:\EtlTradde\Proyecto_davinci_back\Carga_valvoline\log\process_log_cliente_vistageneral.txt' 
            try:
                log_completion(log_file_path)
            except Exception:
                pass
        else:
            print("Error en la ejecución de vistacliente")
            print(result.stderr)
    except Exception as e:
        print(f"Error al intentar ejecutar vistacliente: {e}")


def ejecutar_tareas():
    # Lista de funciones a ejecutar en secuencia
    funciones = [
        generar_csv_provincia,
        generar_csv_departamento,
        generar_csv_distrito,
        generar_csv_tipo_tercero,
        generar_csv_tipo_doc_identidad,
        generar_csv_zona,
        generar_csv_categoria_cliente,
        generar_csv_tipo_cliente,
        generar_csv_direccion_cliente,
        generar_csv_persona_master_cliente,
        generar_csv_cliente,
        generar_csv_direccion,
        generar_csv_caracteristica,
       # update_mongodb_conversiontablaclientes,
       # update_mongodb_vista_cliente
    ]

    try:
        # Ejecutar cada función en la lista
        for funcion in funciones:
            funcion()
    except Exception as e:
        print(f"Error en ejecutar_tareas: {e}")


# Programación de la tarea
#schedule.every().monday.at("19:50").do(generar_csv_distrito)
#schedule.every().tuesday.at("08:00").do(generar_csv_distrito)
#schedule.every().wednesday.at("08:00").do(generar_csv_distrito)
#schedule.every().thursday.at("08:00").do(generar_csv_distrito)
#schedule.every().friday.at("08:00").do(generar_csv_distrito)
#schedule.every().saturday.at("08:00").do(generar_csv_distrito)
#schedule.every().thursday.at("13:07").do(generar_csv_caracteristica)

def run_schedule():
   while True:
        schedule.run_pending()
        time.sleep(1)

if __name__ == "__main__":
    schedule.every().day.at("05:03").do(ejecutar_tareas)
    schedule.every().day.at("15:27").do(ejecutar_tareas)
    schedule.every().day.at("23:02").do(ejecutar_tareas)
    schedule_thread = threading.Thread(target=run_schedule, daemon=True)
    schedule_thread.start()

@app.route('/estado_ejecucion')
def estado_ejecucion():
    try:
        return jsonify({"estado": "Ejecución programada activa"})
    except Exception:
        return {"estado": "Ejecución programada activa"}

@app.route('/ejecutar_ahora')
def ejecutar_ahora():
    try:
        ejecutar_tareas()
        try:
            return jsonify({"mensaje": "Script ejecutado exitosamente."}), 200
        except Exception:
            return {"mensaje": "Script ejecutado exitosamente."}
    except Exception as e:
        try:
            return jsonify({"error": str(e)}), 500
        except Exception:
            raise


asgi_app = WsgiToAsgi(app)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(asgi_app, host='0.0.0.0', port=3075)
