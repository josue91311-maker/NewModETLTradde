import pyodbc
import pandas as pd
import pyarrow.parquet as pq
import pyarrow as pa

# Function to save query results to a Parquet file
def save_data_to_parquet():
    conn_string = 'DRIVER={SQL Server};SERVER=192.168.2.72;DATABASE=digalimentarep2;UID=Test10;PWD=Peru2023'
    query = """
    SELECT 
        d2.PKID AS PKID, D1.PKID AS IDDistrito, p3.PKID AS IDProvincia, 
        d4.PKID AS IDDepartamento, p1.PKID AS IDPersona, RTRIM(d.Descripcion) AS Descripcion, 
        d.DireccionPrincipal, RTRIM(d.Sucursal) AS Sucursal, d.ID2, d.Activo 
    FROM 
        Direccion d 
        INNER JOIN SVBD101.Distribucion.dbo.Master_Persona p1 ON p1.ID_VEGA = d.IDPersona 
        INNER JOIN SVBD101.Distribucion.dbo.direccioncliente d2 ON d2.COD_VEGA = d.PKID 
        INNER JOIN SVBD101.Distribucion.dbo.departamento d4 ON d4.ID_VEGA = d.IDDepartamento 
        INNER JOIN SVBD101.Distribucion.dbo.distrito d1 ON d1.ID_VEGA = d.IDDistrito 
        INNER JOIN SVBD101.Distribucion.dbo.provincia p3 ON p3.ID_VEGA = d.IDProvincia
    """
    output_path = 'C:\\ETL_PROMOCIONES\\direccion_data.parquet'

    conn = pyodbc.connect(conn_string)
    df = pd.read_sql(query, conn)
    
    table = pa.Table.from_pandas(df)
    pq.write_table(table, output_path)
    
    conn.close()
    print(f"Data saved to {output_path}")

# Function to merge Parquet data with SQL Server table
def merge_data_from_parquet():
    conn_string = 'DRIVER={SQL Server};SERVER=192.168.2.50;DATABASE=Distribucion;UID=Test10;PWD=Peru2023'
    parquet_file = 'C:\\ETL_PROMOCIONES\\direccion_data.parquet'
    table_name = 'Direccion'
    
    conn = pyodbc.connect(conn_string)
    cursor = conn.cursor()
    
    print("Reading the Parquet file.")
    df = pq.read_table(parquet_file).to_pandas()
    print("Parquet file read.")

    temp_table = "#TempDireccion"
    cursor.execute(f"""
    CREATE TABLE {temp_table} (
        PKID INT NULL,
        IDDistrito INT NULL,
        IDProvincia INT NULL,
        IDDepartamento INT NULL,
        IDPersona INT NULL,
        Descripcion VARCHAR(255) NULL,
        DireccionPrincipal VARCHAR(255) NULL,
        Sucursal VARCHAR(255) NULL,
        ID2 INT NULL,
        Activo BIT NULL
    )
    """)
    
    print("Inserting data into the temporary table.")
    insert_query = f"""
    INSERT INTO {temp_table} 
    (PKID, IDDistrito, IDProvincia, IDDepartamento, IDPersona, Descripcion, DireccionPrincipal, 
     Sucursal, ID2, Activo) 
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """
    
    for index, row in df.iterrows():
        cursor.execute(insert_query, 
                       int(row['PKID']) if pd.notnull(row['PKID']) else None,
                       int(row['IDDistrito']) if pd.notnull(row['IDDistrito']) else None,
                       int(row['IDProvincia']) if pd.notnull(row['IDProvincia']) else None,
                       int(row['IDDepartamento']) if pd.notnull(row['IDDepartamento']) else None,
                       int(row['IDPersona']) if pd.notnull(row['IDPersona']) else None,
                       str(row['Descripcion'])[:255] if pd.notnull(row['Descripcion']) else None,
                       str(row['DireccionPrincipal'])[:255] if pd.notnull(row['DireccionPrincipal']) else None,
                       str(row['Sucursal'])[:255] if pd.notnull(row['Sucursal']) else None,
                       int(row['ID2']) if pd.notnull(row['ID2']) else None,
                       bool(row['Activo']) if pd.notnull(row['Activo']) else None)
    conn.commit()
    
    print("Executing MERGE.")
    merge_query = f"""
    MERGE INTO {table_name} AS target
    USING {temp_table} AS source
    ON (target.PKID = source.PKID)
    WHEN MATCHED THEN
        UPDATE SET
            target.IDDistrito = source.IDDistrito,
            target.IDProvincia = source.IDProvincia,
            target.IDDepartamento = source.IDDepartamento,
            target.IDPersona = source.IDPersona,
            target.Descripcion = source.Descripcion,
            target.DireccionPrincipal = source.DireccionPrincipal,
            target.Sucursal = source.Sucursal,
            target.ID2 = source.ID2,
            target.Activo = source.Activo
    WHEN NOT MATCHED THEN
        INSERT (PKID, IDDistrito, IDProvincia, IDDepartamento, IDPersona, Descripcion, 
                DireccionPrincipal, Sucursal, ID2, Activo)
        VALUES (source.PKID, source.IDDistrito, source.IDProvincia, source.IDDepartamento, 
                source.IDPersona, source.Descripcion, source.DireccionPrincipal, source.Sucursal, 
                source.ID2, source.Activo);
    """
    cursor.execute(merge_query)
    conn.commit()
    
    cursor.execute(f"DROP TABLE {temp_table}")
    conn.commit()
    
    cursor.close()
    conn.close()
    print("MERGE completed.")

if __name__ == '__main__':
    print("Saving data to Parquet file...")
    save_data_to_parquet()
    print("Data saved to Parquet file.")
    print("Starting MERGE process...")
    merge_data_from_parquet()
    print("MERGE process completed.")