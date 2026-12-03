import sys
from pymongo import MongoClient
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
    vendedor_collection = db['Vendedor']

    # Consulta de agregación
    pipeline = [
        # Lookup para combinar Nestle_Vendedor con Nestle_Master_Persona
        {
            '$lookup': {
                'from': 'master_persona',
                'localField': 'ID_Vega',
                'foreignField': 'ID_Vega',
                'as': 'master_persona'
            }
        },
        {
            '$unwind': {
                'path': '$master_persona',
                'preserveNullAndEmptyArrays': True
            }
        },
        # Lookup para combinar con Nestle_Sucursal
        {
            '$lookup': {
                'from': 'Sucursal',
                'localField': 'IDAgencia',
                'foreignField': 'ID_Vega',
                'as': 'sucursal'
            }
        },
        {
            '$unwind': {
                'path': '$sucursal',
                'preserveNullAndEmptyArrays': True
            }
        },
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
                        {
            '$lookup': {
                'from': 'fuerzaventas',
                'localField': 'Equipoventas.IDFuerzaVentas',
                'foreignField': 'ID_Vega',
                'as': 'fuerzaventas'
            }
        },
        {
            '$unwind': {
                'path': '$fuerzaventas',
                'preserveNullAndEmptyArrays': True
            }
        },
        # Proyección para seleccionar los campos específicos
        {
            '$project': {
                '_id': 0,
                'PKID_Vendedor': '$master_persona.ID_Vega',  # PKID del vendedor, no de master_persona
                'ID_Vega': '$master_persona.ID_Vega',  # ID_Vega de Nestle_Vendedor
                'IDVegaSucursal': '$sucursal.ID_Vega',
                'VendedorApellidoMaterno': '$master_persona.ApellidoMaterno',
                'VendedorApellidoPaterno': '$master_persona.ApellidoPaterno',
                'IDVegaEquipoVenta': '$Equipoventas.ID_Vega',
                'IDVegaFuerzaVenta': '$fuerzaventas.ID_Vega',
                'VendedorPrimerNombre': '$master_persona.PrimerNombre',
                'VendedorSegundoNombre': '$master_persona.SegundoNombre',
                'VendedorNombreCompleto': '$master_persona.Nombre',
                'VendedorDocIdentidad': '$master_persona.DocIdentidad',
                'VendedorCuentaBancaria': '$master_persona.CuentaBancaria',
                'VendedorCodigo': '$master_persona.Codigo',
                'VendedorExtranjero': '$master_persona.Extranjero',
                'VendedorDescriptivo': '$master_persona.Descriptivo',
                'VendedorEmail': '$master_persona.Email',
                'VendedorWeb': '$master_persona.Web',
                'VendedorActivo': '$master_persona.Activo',
                'VendedorFechaAniversario': '$master_persona.FechaAniversario',
                'VendedorFechaCumpleaños': '$master_persona.FechaCumpleaños',
                'VendedorExceptuadoDePercepcion': '$master_persona.ExceptuadoDePercepcion',
                'VendedorIDTipoDocIdentidad': '$master_persona.IDTipoDocIdentidad',
                'VendedorIDTipoTercero': '$master_persona.IDTipoTercero',
                'VendedorObservacion': '$master_persona.Observacion',
                'VendedorIDDireccionPrincipal': '$master_persona.IDDireccionPrincipal'
            }
        },
        # Ordenar por ID_Vega del vendedor
        {
            '$sort': {
                'ID_Vega': 1
            }
        }
    ]

    # Ejecutar la consulta
    result = list(vendedor_collection.aggregate(pipeline))

    # Colección de destino
    conversion_collection = db['conversion_tablavendedores']

    if result:
        # Convertir el resultado a un DataFrame de pandas
        df = pd.DataFrame(result)
        
        # Eliminar documentos existentes en la colección de destino
        conversion_collection.delete_many({})
        
        # Insertar los resultados en la colección de destino
        conversion_collection.insert_many(result)
        print("Datos insertados en 'Nestle_conversionvendedores' exitosamente.")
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