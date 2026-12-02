from pymongo import MongoClient,ASCENDING
import pandas as pd
import os

# Configuración
MONGO_URI = 'mongodb://192.168.2.49:27018/'
DATABASE_NAME = 'tradde-nestle'
EXPORT_DIR = r'C:\ETL_PROMOCIONES\Carga_nestle'
EXPORT_FILES = {
    'cliente': 'cliente.parquet',
    'master_persona': 'master_persona.parquet',
    'TipoCliente': 'TipoCliente.parquet',
    'CategoriaCliente': 'CategoriaCliente.parquet',
    'vista_general_cliente': 'vista_general_cliente.parquet'
}

def export_to_parquet(collection_name, file_name):
    try:
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        db = client[DATABASE_NAME]
        collection = db[collection_name]
        
        # Convertir los documentos a un DataFrame
        data = list(collection.find({}))
        if not data:
            print(f"No hay datos en la colección {collection_name}.")
            return
        
        df = pd.DataFrame(data)
        
        # Eliminar el campo _id si existe
        if '_id' in df.columns:
            df = df.drop(columns=['_id'])
        
        df.to_parquet(os.path.join(EXPORT_DIR, file_name), index=False)
        print(f"{collection_name} exportado a {file_name}")
    except Exception as e:
        print(f"Error al exportar {collection_name}: {e}")

def process_and_combine():
    try:
        # Leer archivos Parquet
        file_paths = {name: os.path.join(EXPORT_DIR, file) for name, file in EXPORT_FILES.items() if 'vista_general_cliente' not in name}
        
        for name, path in file_paths.items():
            if not os.path.isfile(path):
                raise FileNotFoundError(f"El archivo {path} no se encuentra en el directorio.")

        # Leer DataFrames
        dfs = {name: pd.read_parquet(path) for name, path in file_paths.items()}
        
        # Imprimir columnas para depuración
        for name, df in dfs.items():
            print(f"Columnas en {name}: {df.columns.tolist()}")

        # Renombrar columnas para claridad y consistencia antes de la combinación
        dfs['cliente'] = dfs['cliente'].rename(columns={
            'PKID': 'ID_Vega',
            'Caracteristica4': 'ClienteCaracteristica4',
            'Caracteristica27': 'ClienteCaracteristica27',
            'Caracteristica20': 'ClienteCaracteristica20',
            'Caracteristica21': 'ClienteCaracteristica21',
            'Caracteristica22': 'ClienteCaracteristica22',
            'Caracteristica23': 'ClienteCaracteristica23',
            'Caracteristica24': 'ClienteCaracteristica24',
            'Caracteristica25': 'ClienteCaracteristica25',
            'Caracteristica26': 'ClienteCaracteristica26',
            'Caracteristica28': 'ClienteCaracteristica28',
            'Caracteristica29': 'ClienteCaracteristica29',
            'Caracteristica30': 'ClienteCaracteristica30',
            'DiasCredito': 'ClienteDiasCredito',
            'CreditoContado': 'ClienteCreditoContado',
            'Campo1': 'ClienteCampo1',
            'Campo2': 'ClienteCampo2',
            'Campo3': 'ClienteCampo3',
            'Campo4': 'ClienteCampo4',
            'InhabilitadoBonificacion': 'ClienteInhabilitadoBonificacion',
            'InhabilitadoDescuento': 'ClienteInhabilitadoDescuento'
        })

        dfs['master_persona'] = dfs['master_persona'].rename(columns={
            'Nombre': 'ClienteNombreCompleto',
            'ApellidoMaterno': 'ClienteApellidoMaterno',
            'ApellidoPaterno': 'ClienteApellidoPaterno',
            'Activo': 'ClienteActivo',
            'Codigo': 'ClienteCodigo',
            'Email': 'ClienteEmail',
            'DocIdentidad': 'ClienteDocIdentidad'
        })

        dfs['TipoCliente'] = dfs['TipoCliente'].rename(columns={
            'Descripcion': 'ClienteNombreTipo'
        })

        dfs['CategoriaCliente'] = dfs['CategoriaCliente'].rename(columns={
            'Descripcion': 'ClienteNombreCategoria',
            'Activo': 'ClienteActivoCategoria'
        })

        # Realizar uniones
        clientes_df = dfs['cliente']
        master_persona_df = dfs['master_persona']
        tipo_cliente_df = dfs['TipoCliente']
        categoria_cliente_df = dfs['CategoriaCliente']

        print("Columnas en clientes_df antes de la unión:")
        print(clientes_df.columns.tolist())
        print("\nColumnas en master_persona_df antes de la unión:")
        print(master_persona_df.columns.tolist())

        # Unir DataFrames
        merged_df = clientes_df.merge(master_persona_df, on='ID_Vega', how='left')
        merged_df = merged_df.merge(tipo_cliente_df, left_on='IDTipoCliente', right_on='ID_Vega', how='left', suffixes=('', '_tipo_cliente'))
        merged_df = merged_df.merge(categoria_cliente_df, left_on='IDCategoriaCliente', right_on='ID_Vega', how='left', suffixes=('', '_categoria_cliente'))

        print("\nColumnas en merged_df después de todas las uniones:")
        print(merged_df.columns.tolist())

        # Seleccionar y renombrar columnas deseadas
        final_df = merged_df[[
            'ClienteNombreCompleto', 'ClienteCaracteristica4', 'ClienteCaracteristica27', 'ClienteCaracteristica20', 
            'ClienteCaracteristica21', 'ClienteCaracteristica22', 'ClienteCaracteristica23',
            'ID_Vega', 'ClienteCaracteristica24', 'ClienteCaracteristica25', 'ClienteCaracteristica26', 
            'ClienteCaracteristica28', 'ClienteCaracteristica29', 'ClienteCaracteristica30',
            'ClienteApellidoMaterno', 'ClienteApellidoPaterno', 'ClienteActivo', 'ClienteCodigo', 'ClienteEmail', 
            'ClienteDocIdentidad', 'ClienteNombreTipo', 'ClienteNombreCategoria', 'ClienteDiasCredito', 
            'ClienteCreditoContado', 'ClienteCampo1', 'ClienteCampo2', 'ClienteCampo3', 'ClienteCampo4',
            'ClienteInhabilitadoBonificacion', 'ClienteInhabilitadoDescuento'
        ]]

        # Aplicar condiciones a las columnas que requieren transformación
        final_df['ClienteCreditoContado'] = final_df['ClienteCreditoContado'].apply(lambda x: 'SI' if x else 'NO')
        final_df['ClienteActivo'] = final_df['ClienteActivo'].apply(lambda x: 'SI' if x else 'NO')
        final_df['ClienteInhabilitadoBonificacion'] = final_df['ClienteInhabilitadoBonificacion'].apply(lambda x: 'SI' if x else 'NO')
        final_df['ClienteInhabilitadoDescuento'] = final_df['ClienteInhabilitadoDescuento'].apply(lambda x: 'SI' if x else 'NO')

        # Guardar el DataFrame combinado en un archivo Parquet
        final_file = os.path.join(EXPORT_DIR, EXPORT_FILES['vista_general_cliente'])
        final_df.to_parquet(final_file, index=False)
        print("Datos combinados guardados en 'vista_general_cliente.parquet'")
    except Exception as e:
        print(f"Error al procesar y combinar datos: {e}")
        print("Detalles del error:")
        import traceback
        traceback.print_exc()

def import_from_parquet(file_name, collection_name):
    try:
        file_path = os.path.join(EXPORT_DIR, file_name)
        if not os.path.isfile(file_path):
            raise FileNotFoundError(f"El archivo {file_name} no se encuentra en el directorio.")
        
        df = pd.read_parquet(file_path)
        records = df.to_dict('records')
        
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        db = client[DATABASE_NAME]
        collection = db[collection_name]
        
        # Limpiar la colección antes de la importación
        collection.delete_many({})
        collection.insert_many(records)
        
        print(f"Datos importados a '{collection_name}' exitosamente.")

        # Crear índices para todas las columnas excepto _id
        for column in df.columns:
            if column != '_id':
                try:
                    collection.create_index([(column, ASCENDING)], background=True)
                    print(f"Índice creado para la columna: {column}")
                except OperationFailure as e:
                    print(f"No se pudo crear el índice para la columna {column}: {e}")

        print("Proceso de creación de índices completado.")
    except Exception as e:
        print(f"Error al importar datos a {collection_name}: {e}")

def main():
    # Exportar las colecciones a archivos Parquet
    export_to_parquet('cliente', EXPORT_FILES['cliente'])
    export_to_parquet('master_persona', EXPORT_FILES['master_persona'])
    export_to_parquet('TipoCliente', EXPORT_FILES['TipoCliente'])
    export_to_parquet('CategoriaCliente', EXPORT_FILES['CategoriaCliente'])

    # Procesar y combinar los archivos Parquet
    process_and_combine()

    # Importar los datos combinados a MongoDB
    import_from_parquet(EXPORT_FILES['vista_general_cliente'], 'vista_General_cliente')

if __name__ == '__main__':
    main()
