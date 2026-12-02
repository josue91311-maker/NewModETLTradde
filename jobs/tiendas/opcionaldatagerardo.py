import pyodbc
import csv
from datetime import datetime

# Configuración de SQL Server
sqlserver_config = {
    'host': '192.168.2.72',
    'database': 'digalimentarep2',
    'user': 'Test10',
    'password': 'Peru2023'
}

# Consulta SQL
query = """
SELECT 
    rtrim(p.Nombre) as 'Razon social / Nombre',
    rtrim(tt.Descripcion) as 'Tipo Doc',
    rtrim(p.DocIdentidad) as 'Nro. Doc',
    LTRIM(RTRIM(
        REPLACE(
            REPLACE(
                REPLACE(d.Descripcion, CHAR(13), ''),
                CHAR(10), ''
            ),
            CHAR(9), ''
        )
    )) as 'Dirección',
    '' as 'Zona',
    rtrim(a.Distrito) as 'Distrito',
    '' as 'Coordenadas',
    rtrim(tc.Descripcion) as 'Clase de cliente',
    '' as 'Sub Clase de Cliente',
    rtrim(ca.Descripcion) as 'Tipo Negocio',
    rtrim(a.linea) as 'Clase Prod',
    '' as 'Sub Clase Prod',
    rtrim(a.Descripcion) as 'Producto',
    MAX(a.Factor) as 'Unidad',
    SUM(a.cantidadunitaria) as 'U/Vendidas',	
    SUM(a.Total) as 'Total S/'
FROM ACUMULADOGENERAL3 a 
INNER JOIN Persona p on p.PKID=a.PKIDCliente
INNER JOIN cliente c on c.pkid=p.PKID
INNER JOIN CategoriaCliente ca on ca.PKID=c.IDCategoriaCliente
INNER JOIN Direccion d on d.IDPersona=p.PKID
INNER JOIN TipoDocIdentidad tt on tt.PKID=p.IDTipoDocIdentidad
INNER JOIN TipoCliente tc on tc.PKID=c.IDTipoCliente
WHERE YEAR(A.Fecha) = '2025' 
    AND MONTH(a.Fecha) IN ('9','8','7')
    AND d.DireccionPrincipal=1 
AND (
    a.Codigo LIKE '%A%' 
    OR a.Codigo LIKE '%B%' 
    OR a.Codigo LIKE '%C%'
)
GROUP BY 
    rtrim(p.Nombre),
    rtrim(tt.Descripcion),
    rtrim(p.DocIdentidad),
    LTRIM(RTRIM(
        REPLACE(
            REPLACE(
                REPLACE(d.Descripcion, CHAR(13), ''),
                CHAR(10), ''
            ),
            CHAR(9), ''
        )
    )),
    rtrim(a.Distrito),
    rtrim(tc.Descripcion),
    rtrim(ca.Descripcion),
    rtrim(a.linea),
    rtrim(a.Descripcion)
"""

try:
    # Crear cadena de conexión
    connection_string = (
        f"DRIVER={{ODBC Driver 17 for SQL Server}};"
        f"SERVER={sqlserver_config['host']};"
        f"DATABASE={sqlserver_config['database']};"
        f"UID={sqlserver_config['user']};"
        f"PWD={sqlserver_config['password']}"
    )
    
    # Conectar a SQL Server
    print("Conectando a SQL Server...")
    conn = pyodbc.connect(connection_string)
    cursor = conn.cursor()
    
    # Ejecutar consulta
    print("Ejecutando consulta...")
    cursor.execute(query)
    
    # Obtener nombres de columnas
    columns = [column[0] for column in cursor.description]
    
    # Nombre del archivo con timestamp
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"DataClienteProduct_{timestamp}.csv"
    
    # Exportar a CSV
    print(f"Exportando datos a {filename}...")
    with open(filename, 'w', newline='', encoding='utf-8-sig') as csvfile:
        writer = csv.writer(csvfile, delimiter='|', quoting=csv.QUOTE_MINIMAL)
        
        # Escribir encabezados
        writer.writerow(columns)
        
        # Escribir datos, limpiando cualquier salto de línea o tabulación remanente
        row_count = 0
        for row in cursor:
            clean_row = []
            for value in row:
                if value is None:
                    clean_row.append('')
                elif isinstance(value, str):
                    # Limpiar cualquier caracter especial remanente
                    clean_value = value.replace('\r', '').replace('\n', '').replace('\t', '').strip()
                    clean_row.append(clean_value)
                else:
                    clean_row.append(str(value))
            writer.writerow(clean_row)
            row_count += 1
    
    print(f"Exportación completada exitosamente!")
    print(f"Total de registros exportados: {row_count}")
    print(f"Archivo generado: {filename}")
    
    # Cerrar conexión
    cursor.close()
    conn.close()
    
except pyodbc.Error as e:
    print(f"Error de SQL Server: {e}")
except Exception as e:
    print(f"Error general: {e}")