from pymongo import MongoClient
from pymongo.errors import ServerSelectionTimeoutError, OperationFailure
import pandas as pd

try:
    # Conexión a la base de datos MongoDB
    client = MongoClient('mongodb://192.168.2.49:27018/', serverSelectionTimeoutMS=5000)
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
        # Lookup para combinar Nestle_Mercaderia_A con Nestle_UnidadFactor (para IDUnidadBase)
        {
            '$lookup': {
                'from': 'UnidadFactor',
                'localField': 'IDUnidadBase',
                'foreignField': 'ID_Vega',
                'as': 'unidadBase'
            }
        },
        {
            '$unwind': {
                'path': '$unidadBase',
                'preserveNullAndEmptyArrays': True
            }
        },
        # Lookup para combinar Nestle_Mercaderia_A con Nestle_UnidadFactor (para IDUnidadReferencia)
        {
            '$lookup': {
                'from': 'UnidadFactor',
                'localField': 'IDUnidadReferencia',
                'foreignField': 'ID_Vega',
                'as': 'unidadReferencia'
            }
        },
        {
            '$unwind': {
                'path': '$unidadReferencia',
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
                'ID_Vega': 1,
                'IDVegaMarca': '$marca.ID_Vega',
                'IDVegaLinea': '$linea.ID_Vega',
                'PKID_Producto': '$PKID',
                'ProductoCodigo': '$Codigo',
                'IDVegaProveedor': '$proveedor.ID_Vega',
                'IDVegaSubProveedor': '$subProveedor.ID_Vega',
                'IDVegaTipoProducto': '$tipoMercaderia.ID_Vega',
                'ProductoActivo': '$Activo',
                'ProductoGestionaStock': '$GestionaStock',
                'ProductoEsInafecto': '$EsInafecto',
                'ProductoAgrupacion': '$Agrupacion',
                'ProductoNivelReposicion': '$NivelReposicion',
                'ProductoNombre': '$Descripcion',
                'ProductoStockMaximo': '$StockMaximo',
                'ProductoStockMinimo': '$StockMinimo',
                'ProductoCodigoAfinidad': '$CodigoAfinidad',
                'ProductoCodigoAfinidad2': '$CodigoAfinidad2',
                'ProductoCodigoSunat': '$CodigoProductoSunat',
                'ProductoDescripcionResumida': '$DescripcionResumida',
                'ProductoObservacion': '$Observacion',
                'ProductoIDUnidadBase': '$IDUnidadBase',
                'ProductoIDUnidadReferencia': '$IDUnidadReferencia'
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
    conversion_collection = db['conversion_tablamercaderias']

    if result:
        # Convertir el resultado a un DataFrame de pandas
        df = pd.DataFrame(result)
        
        # Eliminar documentos existentes en la colección de destino
        conversion_collection.delete_many({})
        
        # Insertar los resultados en la colección de destino
        conversion_collection.insert_many(result)
        print("Datos insertados en conversiontablamercaderia exitosamente.")
    else:
        print("No se encontraron resultados con la consulta.")

except ServerSelectionTimeoutError:
    print("Error de conexión a MongoDB. El servidor no está disponible.")
except OperationFailure as e:
    print(f"Error en la operación: {e}")
except Exception as e:
    print(f"Ocurrió un error: {e}")