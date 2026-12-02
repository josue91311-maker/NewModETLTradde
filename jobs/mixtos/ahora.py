import pyodbc
import xml.etree.ElementTree as ET
from datetime import datetime
import pandas as pd

def conectar_db():
    """Establecer conexión a la base de datos SQL Server"""
    try:
        # Configuración de conexión
        server = '192.168.2.16'
        database = 'digalimenta41'
        username = 'test10'
        password = 'Peru2023'
        
        # Cadena de conexión para SQL Server
        connection_string = f'DRIVER={{ODBC Driver 17 for SQL Server}};SERVER={server};DATABASE={database};UID={username};PWD={password}'
        
        # Establecer conexión
        conn = pyodbc.connect(connection_string)
        print("✅ Conexión establecida exitosamente")
        return conn
    
    except Exception as e:
        print(f"❌ Error al conectar a la base de datos: {e}")
        return None

def ejecutar_consulta(conn):
    """Ejecutar la consulta SQL y obtener los datos"""
    try:
        query = """
        SELECT IDEntidad, fecha, ContenidoXML
        FROM Auditoria 
        WHERE NombreTipo = 'cliente' 
        AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
        """
        
        cursor = conn.cursor()
        cursor.execute(query)
        
        # Obtener todos los resultados
        results = cursor.fetchall()
        print(f"📊 Se encontraron {len(results)} registros")
        
        return results
    
    except Exception as e:
        print(f"❌ Error al ejecutar la consulta: {e}")
        return []

def extraer_direccion_zona(xml_content):
    """Extraer información de DireccionZona del XML"""
    try:
        # Parsear el XML
        root = ET.fromstring(xml_content)
        
        # Buscar todos los elementos DireccionZona
        direcciones_zona = []
        
        # Buscar recursivamente en todo el XML
        for direccion_zona in root.iter('DireccionZona'):
            # Extraer todos los atributos del elemento DireccionZona
            atributos = direccion_zona.attrib
            direcciones_zona.append(atributos)
        
        return direcciones_zona
    
    except ET.ParseError as e:
        print(f"❌ Error al parsear XML: {e}")
        return []
    except Exception as e:
        print(f"❌ Error inesperado al procesar XML: {e}")
        return []

def procesar_datos():
    """Función principal para procesar todos los datos"""
    # Conectar a la base de datos
    conn = conectar_db()
    if not conn:
        return
    
    try:
        # Ejecutar consulta
        resultados = ejecutar_consulta(conn)
        
        if not resultados:
            print("❌ No se encontraron datos para procesar")
            return
        
        # Procesar cada registro
        todos_los_datos = []
        
        for row in resultados:
            id_entidad = row[0]
            fecha = row[1]
            contenido_xml = row[2]
            
            print(f"\n🔍 Procesando IDEntidad: {id_entidad}, Fecha: {fecha}")
            
            # Extraer DireccionZona del XML
            direcciones_zona = extraer_direccion_zona(contenido_xml)
            
            if direcciones_zona:
                print(f"✅ Se encontraron {len(direcciones_zona)} elementos DireccionZona:")
                
                for i, direccion in enumerate(direcciones_zona, 1):
                    print(f"   📍 DireccionZona #{i}:")
                    for atributo, valor in direccion.items():
                        print(f"      {atributo}: {valor}")
                    
                    # Agregar a la lista completa con información adicional
                    registro_completo = {
                        'IDEntidad': id_entidad,
                        'fecha': fecha,
                        'DireccionZona_Numero': i,
                        **direccion  # Desempaquetar todos los atributos
                    }
                    todos_los_datos.append(registro_completo)
            else:
                print("❌ No se encontraron elementos DireccionZona en este registro")
        
        # Crear DataFrame para análisis
        if todos_los_datos:
            df = pd.DataFrame(todos_los_datos)
            print(f"\n📋 Resumen de datos extraídos:")
            print(f"   Total de registros DireccionZona: {len(df)}")
            print(f"   Columnas disponibles: {list(df.columns)}")
            
            # Mostrar primeras filas
            print("\n📋 Primeros registros:")
            print(df.head().to_string())
            
            # Guardar en CSV para análisis posterior
            nombre_archivo = f"direcciones_zona_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
            df.to_csv(nombre_archivo, index=False)
            print(f"\n💾 Datos guardados en: {nombre_archivo}")
            
            return df
        else:
            print("❌ No se extrajo ningún dato de DireccionZona")
            return None
    
    except Exception as e:
        print(f"❌ Error durante el procesamiento: {e}")
    
    finally:
        # Cerrar conexión
        conn.close()
        print("\n🔒 Conexión cerrada")

def analizar_direcciones_zona(df):
    """Análisis adicional de los datos de DireccionZona"""
    if df is None or df.empty:
        return
    
    print("\n📊 ANÁLISIS DE DIRECCIONES ZONA:")
    print("=" * 50)
    
    # Análisis de eliminaciones/cambios
    print("🗑️ ANÁLISIS DE ELIMINACIONES:")
    entidades_con_multiples = df.groupby('IDEntidad').size()
    clientes_multiples = entidades_con_multiples[entidades_con_multiples > 1]
    
    if not clientes_multiples.empty:
        print(f"   📍 Clientes con múltiples DireccionZona: {len(clientes_multiples)}")
        print(f"   📊 Distribución de DireccionZona por cliente:")
        
        for entidad, cantidad in clientes_multiples.items():
            print(f"      • IDEntidad {entidad}: {cantidad} DireccionZona")
            
            # Mostrar detalles de cada DireccionZona para ese cliente
            cliente_data = df[df['IDEntidad'] == entidad]
            print(f"        Detalles:")
            for _, row in cliente_data.iterrows():
                print(f"          - ID: {row.get('ID', 'N/A')}, IDZona: {row.get('IDZona', 'N/A')}")
        
        print(f"\n🔢 Total de DireccionZona que podrían eliminarse: {clientes_multiples.sum() - len(clientes_multiples)}")
        print(f"   (Manteniendo 1 por cliente, se eliminarían {clientes_multiples.sum() - len(clientes_multiples)} registros)")
    else:
        print("   ✅ No se encontraron clientes con múltiples DireccionZona")
    
    # Análisis por columnas
    print(f"\n🔍 Columnas encontradas en DireccionZona:")
    for col in df.columns:
        if col not in ['IDEntidad', 'fecha', 'DireccionZona_Numero']:
            valores_unicos = df[col].nunique()
            print(f"   {col}: {valores_unicos} valores únicos")
            
            # Mostrar algunos valores ejemplo
            valores_ejemplo = df[col].value_counts().head(3)
            if not valores_ejemplo.empty:
                print(f"      Ejemplos más frecuentes: {dict(valores_ejemplo)}")
    
    # Resumen general
    print(f"\n🏢 RESUMEN GENERAL:")
    total_entidades = df['IDEntidad'].nunique()
    total_direcciones = len(df)
    print(f"   Total de entidades únicas: {total_entidades}")
    print(f"   Total de DireccionZona: {total_direcciones}")
    print(f"   Promedio de DireccionZona por entidad: {total_direcciones/total_entidades:.2f}")
    
    # Identificar duplicados potenciales
    duplicados_zona = df.groupby(['IDEntidad', 'IDZona']).size()
    duplicados_reales = duplicados_zona[duplicados_zona > 1]
    if not duplicados_reales.empty:
        print(f"\n⚠️ DUPLICADOS DETECTADOS:")
        print(f"   Entidades con IDZona duplicado: {len(duplicados_reales)}")
        for (entidad, zona), cantidad in duplicados_reales.items():
            print(f"      • IDEntidad {entidad}, IDZona {zona}: {cantidad} veces")

if __name__ == "__main__":
    print("🚀 Iniciando extracción de DireccionZona...")
    print("=" * 50)
    
    # Procesar los datos
    df_resultado = procesar_datos()
    
    # Realizar análisis adicional
    analizar_direcciones_zona(df_resultado)
    
    print("\n✅ Proceso completado")