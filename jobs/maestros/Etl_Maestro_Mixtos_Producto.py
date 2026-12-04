import pyodbc
import schedule
import threading
import time
from flask import Flask, jsonify
from asgiref.wsgi import WsgiToAsgi
import pymongo
from pymongo import MongoClient
from datetime import datetime, timedelta
from flask_cors import CORS
import pandas as pd
from decimal import Decimal
import subprocess
import os
import sys

app = Flask(__name__)
CORS(app)
# Definir las cadenas de conexión para las bases de datos origen y destino
conexion_origen_str = 'DRIVER={SQL Server};SERVER=192.168.2.16;DATABASE=Digalimenta41;UID=Test10;PWD=Peru2023'
conexion_destino_str = 'DRIVER={SQL Server};SERVER=192.168.2.50;DATABASE=Distribucion;UID=Test10;PWD=Peru2023'

# Configuración de MongoDB AUDITORIA
client = MongoClient('mongodb://192.168.2.49:27020/')
db = client['tradde-mixtos']
coleccion = db['Auditoria_Api']
NOMBRE_APP1 = "ETL_VEGATIENDAS_TIPOMERCADERIA"
NOMBRE_APP2 = "ETL_VEGATIENDAS_MARCA"
NOMBRE_APP3 = "ETL_VEGATIENDAS_LINEA"
NOMBRE_APP4 = "ETL_VEGATIENDAS_SUBPROVEEDOR"
NOMBRE_APP5 = "ETL_VEGATIENDAS_PROVEEDOR"
NOMBRE_APP6 = "ETL_VEGATIENDAS_PROVEEDOR2"
NOMBRE_APP7 = "ETL_VEGATIENDAS_UNIDAD"
NOMBRE_APP8 = "ETL_VEGATIENDAS_MERCADERIA"
NOMBRE_APP9 = "ETL_VEGATIENDAS_UNIDAD_2"
NOMBRE_APP10 = "ETL_VEGATIENDAS_TIPOCLIENTE"
NOMBRE_APP11 = "ETL_VEGATIENDAS_CLIENTE"
NOMBRE_APP12 = "ETL_VEGATIENDAS_MASTER_DIRECCION"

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

def generar_csv_tipo_mercaderia():

    print("Comenzando la ejecución del script para la tabla TipoMercaderia...")
    
    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['TipoMercaderia']

    try:
        # Obtener datos de la tabla origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('SELECT rtrim(Codigo) as Codigo, Rtrim(Descripcion) as Descripcion, PKID as ID_Vega FROM TipoProductoServicio')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.ID_Vega,
                "Codigo": fila.Codigo,
                "Descripcion": fila.Descripcion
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

 
def generar_csv_marca():        
    print("Comenzando la ejecución del script para la vista Marca...")

    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['marca']

    try:
        # Obtener datos de la vista Marca en la base de datos origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('SELECT rtrim(Descripcion) AS Descripcion, Activo, RTRIM(Codigo) as Codigo, PKID as ID_Vega  FROM Marca')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.ID_Vega,
                "Codigo": str(fila.Codigo),  # Asegurarse de que Código sea una cadena
                "Descripcion": str(fila.Descripcion),  # Asegurarse de que Descripción sea una cadena
                "Activo": bool(fila.Activo) if fila.Activo is not None else None,  # Convertir Longitud a entero
               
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
        registrar_o_actualizar_mongodb(NOMBRE_APP2, inicio_ejecucion, fin_ejecucion, duracion, resultado)

        # Retornar el número de documentos insertados y actualizados
        return num_docs_insertados, num_docs_actualizados

    except Exception as e:
        # En caso de error, registrar el error en el registro de auditoría
        fin_ejecucion = datetime.now()
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()
        registrar_o_actualizar_mongodb(NOMBRE_APP2, inicio_ejecucion, fin_ejecucion, duracion, "Error", str(e))
        raise  # Re-raise the exception to propagate it further
        
    finally:
        # Cerrar cursor y conexión de SQL Server
        cursor_origen.close()
        conexion_origen.close()
        # Cerrar conexión de MongoDB
        client.close()


def generar_csv_linea():
    print("Comenzando la ejecución del script para la vista Linea...")

    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['linea']

    try:
        # Obtener datos de la vista Marca en la base de datos origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('SELECT rtrim(CodigoClase) as Codigo, rtrim(Descripcion) as Descripcion, Activo, PKID as ID_Vega FROM ClaseProductoServicio')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.ID_Vega,
                "Codigo": str(fila.Codigo),  # Asegurarse de que Código sea una cadena
                "Descripcion": str(fila.Descripcion),  # Asegurarse de que Descripción sea una cadena
                "Activo": bool(fila.Activo) if fila.Activo is not None else None,  # Convertir Longitud a entero
               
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

def generar_csv_subproveedor():
    print("Comenzando la ejecución del script para la vista SubProveedor...")

    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['SubProveedor']

    try:
        # Obtener datos de la vista Marca en la base de datos origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('''
        SELECT RTRIM(Descripcion) AS Descripcion, 1 AS Activo, RTRIM(Codigo) AS Codigo, PKID as ID_Vega
        FROM Caracteristica
        WHERE IDTipoCaracteristica = 300000052
        ''')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.ID_Vega,
                "Codigo": str(fila.Codigo),  # Asegurarse de que Código sea una cadena
                "Descripcion": str(fila.Descripcion),  # Asegurarse de que Descripción sea una cadena
                "Activo": bool(fila.Activo) if fila.Activo is not None else None,  # Convertir Longitud a entero
               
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
        
def generar_csv_persona_Proveedor():
    print("Comenzando la ejecución del script para la vista Persona_proveedor...")

    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['master_persona']

    try:
        # Obtener datos de la vista Marca en la base de datos origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('''
       SELECT  p.IDTipoTercero as IDTipoTercero,p.IDTipoDocIdentidad AS IDTipoDocIdentidad,RTRIM(P.Email) AS Email,RTRIM(P.Web) AS Web
,RTRIM(P.Observacion ) AS Observacion,
	RTRIM(P.DocIdentidad) AS DocIdentidad,RTRIM(P.Codigo) AS Codigo,rtrim(Nombre) AS Nombre,
RTRIM(P.ApellidoPaterno) AS ApellidoPaterno,RTRIM(P.ApellidoMaterno) AS ApellidoMaterno,RTRIM(P.PrimerNombre) AS PrimerNombre ,
RTRIM(P.SegundoNombre) AS SegundoNombre,P.Descriptivo,P.Activo,P.Extranjero,P.CuentaBancaria,P.FechaAniversario,
P.FechaCumpleaños,p.IDDireccionPrincipal AS IDDireccionPrincipal,P.ExceptuadoDePercepcion,p.PKID as ID_Vega FROM Persona P INNER JOin Proveedor c on p.PKID=c.PKID

        ''')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                
                "IDTipoTercero": int(fila.IDTipoTercero),  # Asegurarse de que Código sea una cadena
                "IDTipoDocIdentidad": int(fila.IDTipoDocIdentidad),  # Asegurarse de que Descripción sea una cadena
                "Email": str(fila.Email),  # Asegurarse de que Descripción sea una cadena
                "Web": str(fila.Web),  # Asegurarse de que Descripción sea una cadena
                "Observacion": str(fila.Observacion),  # Asegurarse de que Descripción sea una cadena
                "DocIdentidad": str(fila.DocIdentidad),  # Asegurarse de que Descripción sea una cadena
                "Codigo": str(fila.Codigo),  # Asegurarse de que Descripción sea una cadena
                "Nombre": str(fila.Nombre),  # Asegurarse de que Descripción sea una cadena
                "ApellidoPaterno": str(fila.ApellidoPaterno),  # Asegurarse de que Descripción sea una cadena
                "ApellidoMaterno": str(fila.ApellidoMaterno),  # Asegurarse de que Descripción sea una cadena
                "PrimerNombre": str(fila.PrimerNombre),  # Asegurarse de que Descripción sea una cadena
                "SegundoNombre": str(fila.SegundoNombre) if fila.SegundoNombre is not None else None,  # Convertir Longitud a entero
                "Descriptivo": bool(fila.Descriptivo),  # Asegurarse de que Descripción sea una cadena
                "Activo": bool(fila.Activo),  # Asegurarse de que Descripción sea una cadena
                "Extranjero": bool(fila.Extranjero),  # Asegurarse de que Descripción sea una cadena
                "CuentaBancaria": str(fila.CuentaBancaria),  # Asegurarse de que Descripción sea una cadena
                "FechaAniversario": str(fila.FechaAniversario),  # Asegurarse de que Descripción sea una cadenas
                "FechaCumpleaños": str(fila.FechaCumpleaños),  # Asegurarse de que Descripción sea una cadena
                "IDDireccionPrincipal": int(fila.IDDireccionPrincipal),  # Asegurarse de que Descripción sea una cadena
                "ExceptuadoDePercepcion": bool(fila.ExceptuadoDePercepcion),  # Asegurarse de que Descripción sea una cadena
                "ID_Vega": fila.ID_Vega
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
        
def generar_csv_Proveedor_2():
    print("Comenzando la ejecución del script para la vista Proveedor 2...")

    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['Proveedor']

    try:
        # Obtener datos de la vista Marca en la base de datos origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('''
         SELECT p.PKID as ID_Vega, P.DiasCredito, P.Restrictivo, P.CreditoContado 
            FROM Proveedor P 
            
        ''')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.ID_Vega,
                "DiasCredito": int(fila.DiasCredito),  # Asegurarse de que Código sea una cadena
                "Restrictivo": bool(fila.Restrictivo),  # Asegurarse de que Descripción sea una cadena
                "CreditoContado": bool(fila.CreditoContado) if fila.CreditoContado is not None else None,  # Convertir Longitud a entero
               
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
        registrar_o_actualizar_mongodb(NOMBRE_APP6, inicio_ejecucion, fin_ejecucion, duracion, resultado)

        # Retornar el número de documentos insertados y actualizados
        return num_docs_insertados, num_docs_actualizados

    except Exception as e:
        # En caso de error, registrar el error en el registro de auditoría
        fin_ejecucion = datetime.now()
        duracion = (fin_ejecucion - inicio_ejecucion).total_seconds()
        registrar_o_actualizar_mongodb(NOMBRE_APP6, inicio_ejecucion, fin_ejecucion, duracion, "Error", str(e))
        raise  # Re-raise the exception to propagate it further
        
    finally:
        # Cerrar cursor y conexión de SQL Server
        cursor_origen.close()
        conexion_origen.close()
        # Cerrar conexión de MongoDB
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
        rf'C:\EtlTradde\Proyecto_davinci_back\Carga_vegatiendas\cargas_independientes\{nombre_script}',
    ]
    for p in posibles:
        if os.path.exists(p):
            return p
    return posibles[0]


def generar_csv_Unidad():
    print("Iniciando la generación del unidad vista general ...")
    try:
        script_path = obtener_ruta_script('carga_unidad.py')
        result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, encoding='utf-8', errors='replace')
        if result.returncode == 0:
            print("Ejecución exitosa de unidad vista general")
            print(result.stdout)
        else:
            print("Error en la ejecución de unidad")
            print(result.stderr)
    except Exception as e:
        print(f"Error al intentar ejecutar unidad: {e}")
        
        
def generar_csv_Mercaderia():
    print("Iniciando la generación del mercaderia vista general ...")
    try:
        script_path = obtener_ruta_script('carga_mercaderia.py')
        result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, encoding='utf-8', errors='replace')
        if result.returncode == 0:
            print("Ejecución exitosa de mercaderia vista general")
            print(result.stdout)
        else:
            print("Error en la ejecución de mercaderia")
            print(result.stderr)
    except Exception as e:
        print(f"Error al intentar ejecutar mercaderia: {e}")
        
        

def update_mongodb_conversion_tablamercaderias():
    print("Iniciando la generación del conversion_productos...")
    try:
        script_path = obtener_ruta_script('conversion_productos.py')
        result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, encoding='utf-8', errors='replace')
        if result.returncode == 0:
            print("Ejecución exitosa de conversion_tablaproductos")
            print(result.stdout)
            log_file_path = r'C:\EtlTradde\Proyecto_davinci_back\Carga_vegatiendas\log\process_log_producto.txt' 
            try:
                log_completion(log_file_path)
            except Exception:
                pass
        else:
            print("Error en la ejecución de conversion_tablaproductos")
            print(result.stderr)
    except Exception as e:
        print(f"Error al intentar ejecutar conversion_tablaproductos: {e}")
        
def update_mongodb_conversion_vista_general_mercaderias():
    print("Iniciando la generación del conversion_productos vista general ...")
    try:
        script_path = obtener_ruta_script('vista_general_mercaderia.py')
        result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, encoding='utf-8', errors='replace')
        if result.returncode == 0:
            print("Ejecución exitosa de conversion_tablaproductos vista general")
            print(result.stdout)
            log_file_path = r'C:\EtlTradde\Proyecto_davinci_back\Carga_vegatiendas\log\process_log_producto_vistageneral.txt' 
            try:
                log_completion(log_file_path)
            except Exception:
                pass
        else:
            print("Error en la ejecución de conversion_tablaproductos vista general")
            print(result.stderr)
    except Exception as e:
        print(f"Error al intentar ejecutar conversion_tablaproductos vista general: {e}")

def ejecutar_tareas():
    # Lista de funciones a ejecutar en secuencia
    funciones = [
        generar_csv_tipo_mercaderia,
        generar_csv_marca,
        generar_csv_linea,
        generar_csv_subproveedor,
        generar_csv_persona_Proveedor,
        generar_csv_Proveedor_2,
        generar_csv_Unidad,
        generar_csv_Mercaderia,
        #update_mongodb_conversion_tablamercaderias,
        #update_mongodb_conversion_vista_general_mercaderias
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
#schedule.every().sunday.at("08:00").do(generar_csv_distrito)

def run_schedule():
   while True:
        schedule.run_pending()
        time.sleep(1)

if __name__ == "__main__":
    schedule.every().day.at("06:15").do(ejecutar_tareas)
    schedule.every().day.at("09:15").do(ejecutar_tareas)
    schedule.every().day.at("11:52").do(ejecutar_tareas)
    schedule.every().day.at("14:27").do(ejecutar_tareas)
    schedule.every().day.at("16:15").do(ejecutar_tareas)
    schedule.every().day.at("23:04").do(ejecutar_tareas)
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
        generar_csv_tipo_mercaderia()
        generar_csv_marca()
        generar_csv_linea()
        generar_csv_subproveedor()
        generar_csv_persona_Proveedor()
        generar_csv_Proveedor_2()
        generar_csv_Unidad()
        generar_csv_Mercaderia()
        generar_csv_Unidad_Reproce()

        mensaje = "Script ejecutado exitosamente."
        try:
            return jsonify({"mensaje": mensaje}), 200
        except Exception:
            return {"mensaje": mensaje}
    except Exception as e:
        try:
            return jsonify({"error": str(e)}), 500
        except Exception:
            raise


asgi_app = WsgiToAsgi(app)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(asgi_app, host='0.0.0.0', port=3034)
