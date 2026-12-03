import sys
from pymongo import MongoClient,ASCENDING
from pymongo.errors import ServerSelectionTimeoutError, OperationFailure
import pandas as pd

try:
    # Conexión a la base de datos MongoDB
    client = MongoClient('mongodb://192.168.2.49:27020/', serverSelectionTimeoutMS=5000)
    db = client['tradde-mixtos']

    # Verificar si la conexión es exitosa
    client.admin.command('ping')
    print("Conexión exitosa a MongoDB")

    # Colección principal
    mercaderia_collection = db['Vendedor']

    # Consulta de agregación
    pipeline = [
        # Lookup para combinar Nestle_Vendedor con Nestle_master_persona
        {
            '$lookup': {
                'from': 'master_persona',
                'localField': 'ID_Vega',
                'foreignField': 'ID_Vega',
                'as': 'mp'
            }
        },
        {
            '$unwind': {
                'path': '$mp',
                'preserveNullAndEmptyArrays': True
            }
        },
        # Lookup para combinar Nestle_Vendedor con Nestle_Sucursal
        {
            '$lookup': {
                'from': 'Sucursal',
                'localField': 'IDAgencia',
                'foreignField': 'ID_Vega',
                'as': 'Sucursal'
            }
        },
        {
            '$unwind': {
                'path': '$Sucursal',
                'preserveNullAndEmptyArrays': True
            }
        },
        # Lookup para combinar Nestle_Vendedor con Nestle_Equipoventas
        {
            '$lookup': {
                'from': 'Equipoventas',
                'localField': 'IDGrupoVentas',
                'foreignField': 'ID_Vega',
                'as': 'Equipoventas'
            }
        },
        {
            '$unwind': {
                'path': '$Equipoventas',
                'preserveNullAndEmptyArrays': True
            }
        },
        # Lookup para combinar Nestle_Vendedor con Nestle_FuerzaVentas
        {
            '$lookup': {
                'from': 'fuerzaventas',
                'localField': 'Equipoventas.IDFuerzaVentas',
                'foreignField': 'ID_Vega',
                'as': 'FuerzaVentas'
            }
        },
        {
            '$unwind': {
                'path': '$FuerzaVentas',
                'preserveNullAndEmptyArrays': True
            }
        },
        # Proyección para seleccionar los campos específicos
        {
            '$project': {
                '_id': 0,
                'ID_Vega': '$ID_Vega',
                'VendedorCodigo': '$mp.Codigo',
                'VendedorNombreCompleto': '$mp.Nombre',
                'VendedorActivo': {
                    '$cond': [{'$eq': ['$mp.Activo', True]}, 'SI', 'NO']
                },
                'VendedorEmail': '$mp.Email',
                'VendedorFechaNacimiento': '$mp.FechaCumpleaños',
                'VendedorCodigoFuerzaVentas': '$FuerzaVentas.Codigo',
                'VendedorNombreEquipoVentas': '$Equipoventas.Nombre',
                'VendedorNombreSucursal': '$Sucursal.Nombre',
                
                'VendedorCodigoSucursal': '$Sucursal.Codigo',
                'VendedorNombreFuerzaVentas': '$FuerzaVentas.Nombre',
                'VendedorObservacionFuerzaVentas': '$FuerzaVentas.Observacion',
                'VendedorDocIdentidad': '$mp.DocIdentidad'
                
            }
        },
        # Ordenar por ID_Vega
        {
            '$sort': {
                'ID_Vega': 1
            }
        }
    ]


    # Ejecutar la consulta
    result = list(mercaderia_collection.aggregate(pipeline))

    # Colección de destino
    vista_collection = db['vista_General_vendedor']

    if result:
        # Convertir el resultado a un DataFrame de pandas
        df = pd.DataFrame(result)
        
        # Eliminar documentos existentes en la colección de destino
        vista_collection.delete_many({})
        
        # Insertar los resultados en la colección de destino
        vista_collection.insert_many(result)
        print("Datos insertados en 'nestle_vistageneralvendedores' exitosamente.")

        # Crear índices para todas las columnas, excepto '_id'
        for column in df.columns:
            if column != '_id':
                try:
                    vista_collection.create_index([(column, ASCENDING)], background=True)
                    print(f"Índice creado para la columna: {column}")
                except OperationFailure as e:
                    print(f"No se pudo crear el índice para la columna {column}: {e}")
        print("Proceso de creación de índices completado.")

    else:
        print("No se encontraron resultados con la consulta.")

except ServerSelectionTimeoutError as e:
    print(f"Error de conexión a MongoDB. El servidor no está disponible: {e}", file=sys.stderr)
    sys.exit(1)
except OperationFailure as e:
    print(f"Error en la operación: {e}", file=sys.stderr)
    sys.exit(1)
except Exception as e:
    print(f"Ocurrió un error: {e}", file=sys.stderr)
    sys.exit(1)
finally:
    client.close()