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
import subprocess
import os
import sys

app = Flask(__name__)
CORS(app)

# Definir las cadenas de conexión para las bases de datos origen y destino
conexion_origen_str = 'DRIVER={SQL Server};SERVER=192.168.2.16;DATABASE=digalimenta41;UID=Test10;PWD=Peru2023'
conexion_destino_str = 'DRIVER={SQL Server};SERVER=192.168.2.50;DATABASE=Distribucion;UID=Test10;PWD=Peru2023'

# Configuración de MongoDB AUDITORIA
client = MongoClient('mongodb://192.168.2.49:27020/')
db = client['tradde-mixtos']
coleccion = db['Auditoria_Api']
NOMBRE_APP1 = "ETL_MIXTO_SUCURSAL"
NOMBRE_APP2 = "ETL_MIXTO_FUERZAVENTAS"
NOMBRE_APP3 = "ETL_MIXTO_EQUIPOVENTAS"
NOMBRE_APP4 = "ETL_MIXTO_MR_VENDEDOR"
NOMBRE_APP5 = "ETL_MIXTO_VENDEDOR2"
NOMBRE_APP6 = "ETL_MIXTO_PROVEEDOR2"
NOMBRE_APP7 = "ETL_MIXTO_UNIDAD"
NOMBRE_APP8 = "ETL_MIXTO_MERCADERIA"
NOMBRE_APP9 = "ETL_MIXTO_UNIDAD_2"
NOMBRE_APP10 = "ETL_MIXTO_TIPOCLIENTE"
NOMBRE_APP11 = "ETL_MIXTO_CLIENTE"
NOMBRE_APP12 = "ETL_MIXTO_MASTER_DIRECCION"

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

def generar_csv_Sucursal():
    # Mensaje de inicio de la ejecución
    print("Comenzando la ejecución del script para la vista Sucursal...")

    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['Sucursal']

    try:
        # Obtener datos de la vista Marca en la base de datos origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('''
       SELECT rtrim(Nombre) as Nombre, rtrim(Direccion) as Direccion, Activo, rtrim(Codigo) as Codigo, S.IDDistrito as 
IDDistrito, s.Correo, s.Telefono, s.PKID AS ID_Vega FROM Sucursal s 
            
        ''')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.ID_Vega,
                "Nombre": str(fila.Nombre),  # Asegurarse de que Código sea una cadena
                "Direccion": str(fila.Direccion),  # Asegurarse de que Descripción sea una cadena
                "Activo": bool(fila.Activo) if fila.Activo is not None else None,  # Convertir Longitud a entero
                "Codigo": str(fila.Codigo),  # Asegurarse de que Descripción sea una cadena
                "IDDistrito": int(fila.IDDistrito),  # Asegurarse de que Descripción sea una cadena
                "Correo": str(fila.Correo),  # Asegurarse de que Descripción sea una cadena
                "Telefono" : str(fila.Telefono),
               
                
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

def generar_csv_fuerzaventas():

    # Mensaje de inicio de la ejecución
    print("Comenzando la ejecución del script para la vista fuerzaventas...")

    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['fuerzaventas']

    try:
        # Obtener datos de la vista Marca en la base de datos origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('''
    SELECT rtrim(IDDivision) AS IDDivision, Rtrim(Codigo) AS Codigo, Rtrim(Nombre) AS Nombre, Rtrim(Observacion) AS Observacion, PKID as ID_Vega FROM FuerzaVentas
            
        ''')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.ID_Vega,
                "IDDivision": int(fila.IDDivision),  # Asegurarse de que Código sea una cadena
                "Codigo": str(fila.Codigo),  # Asegurarse de que Descripción sea una cadena
                "Nombre": str(fila.Nombre) if fila.Nombre is not None else None,  # Convertir Longitud a entero
                "Observacion": str(fila.Observacion),  # Asegurarse de que Descripción sea una cadena
                
               
                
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

def generar_csv_Equipoventas():
    # Mensaje de inicio de la ejecución
    print("Comenzando la ejecución del script para la vista Equipoventas...")

    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['Equipoventas']

    try:
        # Obtener datos de la vista Marca en la base de datos origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('''
    SELECT g.IDFuerzaVentas AS IDFuerzaVentas, rtrim(g.IDSupervisor) AS IDSupervisor, rtrim(g.Codigo) AS Codigo, rtrim(g.Nombre) AS Nombre, 
    rtrim(g.Observacion) AS Observacion, g.PKID as ID_Vega FROM GrupoVentas g 
            
        ''')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "ID_Vega": fila.ID_Vega,
                "IDFuerzaVentas": int(fila.IDFuerzaVentas),  # Asegurarse de que Código sea una cadena
                "IDSupervisor": int(fila.IDSupervisor),  # Asegurarse de que Descripción sea una cadena
                "Codigo": str(fila.Codigo) if fila.Codigo is not None else None,  # Convertir Longitud a entero
                "Nombre": str(fila.Nombre),  # Asegurarse de que Descripción sea una cadena
                "Observacion": str(fila.Observacion),  # Asegurarse de que Descripción sea una cadena
               
                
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

def generar_csv_Master_Vendedor():

    # Mensaje de inicio de la ejecución
    print("Comenzando la ejecución del script para la vista Persona_VendedorMestro...")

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
   SELECT  p.IDTipoTercero as IDTipoTercero,p.IDTipoDocIdentidad AS IDTipoDocIdentidad,RTRIM(P.Email) AS Email,RTRIM(P.Web) AS Web,
   RTRIM(P.Observacion ) AS Observacion,
	RTRIM(P.DocIdentidad) AS DocIdentidad,RTRIM(P.Codigo) AS Codigo,rtrim(Nombre) AS Nombre,
RTRIM(P.ApellidoPaterno) AS ApellidoPaterno,RTRIM(P.ApellidoMaterno) AS ApellidoMaterno,RTRIM(P.PrimerNombre) AS PrimerNombre ,
RTRIM(P.SegundoNombre) AS SegundoNombre,P.Descriptivo,P.Activo,P.Extranjero,P.CuentaBancaria,P.FechaAniversario,
P.FechaCumpleaños,p.IDDireccionPrincipal AS IDDireccionPrincipal,P.ExceptuadoDePercepcion,p.PKID as ID_Vega FROM Persona P INNER JOin vendedor c 
on p.PKID=c.PKID

            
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
        
def generar_csv_Vendedor2():


    # Mensaje de inicio de la ejecución
    print("Comenzando la ejecución del script para la vista Vendedor2...")

    # Conectar a la base de datos origen (SQL Server)
    conexion_origen = pyodbc.connect(conexion_origen_str)
    cursor_origen = conexion_origen.cursor()

    # Conectar a MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/')
    db = client['tradde-mixtos']
    coleccion = db['Vendedor']

    try:
        # Obtener datos de la vista Marca en la base de datos origen
        inicio_ejecucion = datetime.now()
        cursor_origen.execute('''
  SELECT v.PKID AS ID_Vega, v.IDGrupoVentas AS IDGrupoVentas, V.FueraDeRuta, v.IDSucursal AS IDAgencia 
            FROM Vendedor V

            
        ''')
        filas_origen = cursor_origen.fetchall()

        # Variables para contar el número de documentos insertados y actualizados
        num_docs_insertados = 0
        num_docs_actualizados = 0

        # Iterar sobre las filas obtenidas de la tabla origen
        for fila in filas_origen:
            documento = {
                "IDGrupoVentas": int(fila.IDGrupoVentas),  # Asegurarse de que Código sea una cadena
                "FueraDeRuta": bool(fila.FueraDeRuta),  # Asegurarse de que Descripción sea una cadena
                "IDAgencia": int(fila.IDAgencia),  # Asegurarse de que Descripción sea una cadena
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


def obtener_ruta_script(nombre_script):
    """Busca el script secundario priorizando la carpeta local cargas_independientes."""
    base_dir = os.path.dirname(os.path.abspath(__file__))
    posibles = [
        os.path.join(base_dir, 'cargas_independientes', nombre_script),
        os.path.abspath(os.path.join(base_dir, '..', 'cargas_independientes', nombre_script)),
        rf'C:\EtlTradde\Proyecto_davinci_back\NuevoJobs\ETLHub\jobs\maestros\cargas_independientes\{nombre_script}',
        rf'C:\EtlTradde\Proyecto_davinci_back\NuevoJobs\ETLHub\jobs\cargas_independientes\{nombre_script}',
        rf'C:\EtlTradde\Proyecto_davinci_back\Carga_Mixtos\cargas_independientes\{nombre_script}',
    ]
    for p in posibles:
        if os.path.exists(p):
            return p
    return posibles[0]


def update_mongodb_conversion_tablavendedores():
    print("Iniciando la generación del conversion_vendedor...")
    script_path = obtener_ruta_script('conversion_vendedores.py')
    result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, encoding='utf-8', errors='replace')
    if result.stdout:
        print(result.stdout)
    if result.returncode == 0:
        print("Ejecución exitosa de conversion_tablavendedor")
        log_file_path = r'C:\EtlTradde\Proyecto_davinci_back\Carga_Mixtos\log\process_log_vendedor.txt' 
        try:
            log_completion(log_file_path)
        except Exception:
            pass
    else:
        err_msg = result.stderr.strip() or result.stdout.strip() or f"returncode={result.returncode}"
        print(f"Error en la ejecución de conversion_tablavendedor: {err_msg}", file=sys.stderr)
        raise RuntimeError(f"Error en conversion_tablavendedor: {err_msg}")

def update_mongodb_conversion_vistavendedores():
    print("Iniciando la generación del vista_vendedor...")
    script_path = obtener_ruta_script('vista_general_vendedor.py')
    result = subprocess.run([sys.executable, script_path], capture_output=True, text=True, encoding='utf-8', errors='replace')
    if result.stdout:
        print(result.stdout)
    if result.returncode == 0:
        print("Ejecución exitosa de vista_vendedor")
        log_file_path = r'C:\EtlTradde\Proyecto_davinci_back\Carga_Mixtos\log\process_log_vendedor_vistageneral.txt' 
        try:
            log_completion(log_file_path)
        except Exception:
            pass
    else:
        err_msg = result.stderr.strip() or result.stdout.strip() or f"returncode={result.returncode}"
        print(f"Error en la ejecución de vista_vendedor: {err_msg}", file=sys.stderr)
        raise RuntimeError(f"Error en vista_vendedor: {err_msg}")


 
def ejecutar_tareas():
    # Lista de funciones a ejecutar en secuencia
    funciones = [
        generar_csv_Sucursal,
        generar_csv_fuerzaventas,
        generar_csv_Equipoventas,
        generar_csv_Master_Vendedor,
        generar_csv_Vendedor2,
        update_mongodb_conversion_tablavendedores,
        update_mongodb_conversion_vistavendedores
    ]

    try:
        # Ejecutar cada función en la lista
        for funcion in funciones:
            funcion()
    except Exception as e:
        print(f"Error en ejecutar_tareas: {e}", file=sys.stderr)
        raise
        
# Programación de la tarea
#schedule.every().monday.at("19:50").do(generar_csv_distrito)
#schedule.every().tuesday.at("08:00").do(generar_csv_distrito)
#schedule.every().wednesday.at("08:00").do(generar_csv_distrito)
#schedule.every().thursday.at("08:00").do(generar_csv_distrito)
#schedule.every().friday.at("08:00").do(generar_csv_distrito)
#schedule.every().saturday.at("08:00").do(generar_csv_distrito)
#schedule.every().sunday.at("08:00").do(generar_csv_distrito)

if __name__ == "__main__":
    schedule.every().day.at("16:24").do(ejecutar_tareas)
    schedule_thread = threading.Thread(target=run_schedule, daemon=True)
    schedule_thread.start()

def run_schedule():
   while True:
        schedule.run_pending()
        time.sleep(1)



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
    uvicorn.run(asgi_app, host='0.0.0.0', port=3099)
