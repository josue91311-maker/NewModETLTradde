from pymongo import MongoClient,ASCENDING
from pymongo.errors import ServerSelectionTimeoutError, OperationFailure
import pandas as pd

try:
    # Conexión a la base de datos MongoDB
    client = MongoClient('mongodb://192.168.2.49:27021/', serverSelectionTimeoutMS=5000)
    db = client['tradde-nestle']

    # Verificar si la conexión es exitosa
    client.admin.command('ping')
    print("Conexión exitosa a MongoDB")

    # Colección principal
    mercaderia_collection = db['Mercaderia_A']

    # Consulta de agregación
    pipeline = [
        # Lookup para combinar Nestle_Mercaderia_A con Nestle_Marca
        {
            '$lookup': {
                'from': 'marca',
                'localField': 'IDMarca',
                'foreignField': 'ID_Vega',
                'as': 'marca'
            }
        },
        {
            '$unwind': {
                'path': '$marca',
                'preserveNullAndEmptyArrays': True
            }
        },
        # Lookup para combinar Nestle_Mercaderia_A con Nestle_Linea
        {
            '$lookup': {
                'from': 'linea',
                'localField': 'IDLinea',
                'foreignField': 'ID_Vega',
                'as': 'linea'
            }
        },
        {
            '$unwind': {
                'path': '$linea',
                'preserveNullAndEmptyArrays': True
            }
        },
        # Lookup para combinar Nestle_Mercaderia_A con Nestle_Master_Persona
        {
            '$lookup': {
                'from': 'master_persona',
                'localField': 'IDProveedor',
                'foreignField': 'ID_Vega',
                'as': 'proveedor'
            }
        },
        {
            '$unwind': {
                'path': '$proveedor',
                'preserveNullAndEmptyArrays': True
            }
        },
        # Lookup para combinar Nestle_Mercaderia_A con Nestle_TipoMercaderia
        {
            '$lookup': {
                'from': 'TipoMercaderia',
                'localField': 'IDTipoMercaderia',
                'foreignField': 'ID_Vega',
                'as': 'tipoMercaderia'
            }
        },
        {
            '$unwind': {
                'path': '$tipoMercaderia',
                'preserveNullAndEmptyArrays': True
            }
        },
        # Lookup para combinar Nestle_Mercaderia_A con Nestle_SubProveedor
        {
            '$lookup': {
                'from': 'SubProveedor',
                'localField': 'IDSubProveedor',
                'foreignField': 'ID_Vega',
                'as': 'subProveedor'
            }
        },
        {
            '$unwind': {
                'path': '$subProveedor',
                'preserveNullAndEmptyArrays': True
            }
        },
        # Proyección para seleccionar los campos específicos
        {
            '$project': {
                'ProductoNombreSubProveedor': {
                  '$cond': {
                    'if': {
                      '$or': [
                        { '$eq': ['$IDSubProveedor', 0] } 
                        
                      ]
                    },
                    'then': 'SIN SUBPROVEEDOR',
                    'else': '$subProveedor.Descripcion'
                  }
                },
                'ProductoNombreProveedor': {
                  '$cond': {
                    'if': {
                      '$or': [
                        { '$eq': ['$IDProveedor', 0] } 
                        
                      ]
                    },
                    'then': 'SIN PROVEEDOR',
                    'else': '$proveedor.Nombre'
                  }
                },
                'ProductoDocIdentidad': {
                  '$cond': {
                    'if': {
                      '$or': [
                        { '$eq': ['$IDProveedor', 0] } 
                        
                      ]
                    },
                    'then': 'SIN DocIdentidad',
                    'else': '$proveedor.DocIdentidad'
                  }
                },
                
                'PKID_Producto': '$PKID',
                'ProductoNombreTipo': '$tipoMercaderia.Descripcion',
                'ProductoNivelReposicion': '$NivelReposicion',
                'ProductoStockMaximo': '$StockMaximo',
                'ProductoStockMinimo': '$StockMinimo',
                'ID_Vega': '$ID_Vega',
                'ProductoCodigo': '$Codigo',
                'ProductoNombre': '$Descripcion',
                'ProductoMarcaDescripcion': '$marca.Descripcion',
                'ProductoLineaDescripcion': '$linea.Descripcion',
                'ProductoActivo': {
                    '$cond': [{'$eq': ['$Activo', True]}, 'SI', 'NO']
                },
                'ProductoGestionaStock': {
                    '$cond': [{'$eq': ['$GestionaStock', True]}, 'SI', 'NO']
                },
                'ProductoEsInafecto': {
                    '$cond': [{'$eq': ['$EsInafecto', True]}, 'SI', 'NO']
                },
                'ProductoAgrupacion': {
                    '$cond': [{'$eq': ['$Agrupacion', True]}, 'SI', 'NO']
                },
                'ProductoObservacion': '$Observacion',
                'ProductoIDUnidadBase': '$IDUnidadBase',
                'ProductoIDUnidadReferencia': '$IDUnidadReferencia',
                
            }
        },
        # Ordenar por PKID del producto
        {
            '$sort': {
                'PKID_Producto': 1
            }
        }
    ]

    # Ejecutar la consulta
    result = list(mercaderia_collection.aggregate(pipeline))

    # Colección de destino
    vista_collection = db['vista_General_mercaderia']

    if result:
        # Convertir el resultado a un DataFrame de pandas
        df = pd.DataFrame(result)
        
        # Eliminar documentos existentes en la colección de destino
        vista_collection.delete_many({})
        
        # Insertar los resultados en la colección de destino
        vista_collection.insert_many(result)
        print("Datos insertados en 'vistageneralmercaderias' exitosamente.")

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

except ServerSelectionTimeoutError:
    print("Error de conexión a MongoDB. El servidor no está disponible.")
except OperationFailure as e:
    print(f"Error en la operación: {e}")
except Exception as e:
    print(f"Ocurrió un error: {e}")
finally:
    client.close()