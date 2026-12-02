from pymongo import MongoClient
from pymongo.errors import ServerSelectionTimeoutError, OperationFailure
import pandas as pd

try:
    # Conexión a la base de datos MongoDB
    client = MongoClient('mongodb://192.168.2.49:27018/', serverSelectionTimeoutMS=5000)  # 5 segundos de espera para la conexión
    db = client['tradde-nestle']

    # Verificar si la conexión es exitosa
    client.admin.command('ping')
    print("Conexión exitosa a MongoDB")

    # Colección principal
    cliente_collection = db['cliente']

    # Consulta de agregación actualizada
    pipeline = [
        # Lookup para combinar Nestle_cliente con Nestle_master_persona
        {
            '$lookup': {
                'from': 'master_persona',
                'localField': 'PKID',
                'foreignField': 'ID_Vega',
                'as': 'mp'
            }
        },
        {
            '$unwind': {
                'path': '$mp',
                'preserveNullAndEmptyArrays': True  # Permitir documentos sin coincidencias
            }
        },
        # Lookup para combinar Nestle_cliente con Nestle_TipoCliente
        {
            '$lookup': {
                'from': 'TipoCliente',
                'localField': 'IDTipoCliente',
                'foreignField': 'ID_Vega',
                'as': 'tc'
            }
        },
        {
            '$unwind': {
                'path': '$tc',
                'preserveNullAndEmptyArrays': True  # Permitir documentos sin coincidencias
            }
        },
        # Lookup para combinar Nestle_cliente con Nestle_CategoriaCliente
        {
            '$lookup': {
                'from': 'CategoriaCliente',
                'localField': 'IDCategoriaCliente',
                'foreignField': 'ID_Vega',
                'as': 'cc'
            }
        },
        {
            '$unwind': {
                'path': '$cc',
                'preserveNullAndEmptyArrays': True  # Permitir documentos sin coincidencias
            }
        },
        # Lookup para combinar Nestle_master_persona con Nestle_TipoDocumento
        {
            '$lookup': {
                'from': 'TipoDocumento',
                'localField': 'mp.IDTipoDocIdentidad',
                'foreignField': 'ID_Vega',
                'as': 'td'
            }
        },
        {
            '$unwind': {
                'path': '$td',
                'preserveNullAndEmptyArrays': True  # Permitir documentos sin coincidencias
            }
        },
        # Lookup para combinar Nestle_master_persona con Nestle_TipoTercero
        {
            '$lookup': {
                'from': 'TipoTercero',
                'localField': 'mp.IDTipoTercero',
                'foreignField': 'ID_Vega',
                'as': 'tt'
            }
        },
        {
            '$unwind': {
                'path': '$tt',
                'preserveNullAndEmptyArrays': True  # Permitir documentos sin coincidencias
            }
        },
        # Proyección para seleccionar los campos específicos
        {
            '$project': {
                'ID_Vega': '$mp.ID_Vega',
                'PKID_Cliente': '$PKID',
                'IDVegaClienteTipoDocIdentidad': '$td.ID_Vega',
                'IDVegaClienteTipoTercero': '$tt.ID_Vega',
                'IDVegaTipoCliente': '$tc.ID_Vega',
                'IDVegaClienteCategoria': '$cc.ID_Vega',
                'IDVegaClienteCategoria2': '$cc.ID_Vega',
                'IDVegaClientePlanamiento': '$IDPlanamiento',
                'IDVegaClientePanalero': '$IDPanalero',
                'IDVegaClienteMigrado': '$IDMigrado',
                'IDVegaClienteVerificacion': '$IDVerificacion',
                'ClienteApellidoMaterno': '$mp.ApellidoMaterno',
                'ClienteApellidoPaterno': '$mp.ApellidoPaterno',
                'ClientePrimerNombre': '$mp.PrimerNombre',
                'ClienteSegundoNombre': '$mp.SegundoNombre',
                'ClienteNombreCompleto': '$mp.Nombre',
                'ClienteDocIdentidad': '$mp.DocIdentidad',
                'ClienteCuentaBancaria': '$mp.CuentaBancaria',
                'ClienteExceptuadoDePercepcion': '$mp.ExceptuadoDePercepcion',
                'ClienteExtranjero': '$mp.Extranjero',
                'ClienteDescriptivo': '$mp.Descriptivo',
                'ClienteCodigo': '$mp.Codigo',
                'ClienteEmail': '$mp.Email',
                'ClienteWeb': '$mp.Web',
                'ClienteActivo': '$mp.Activo',
                'ClienteFechaAniversario': '$mp.FechaAniversario',
                'ClienteFechaCumpleaños': '$mp.FechaCumpleaños',
                'ClienteDiasCredito': '$DiasCredito',
                'ClienteCreditoContado': '$CreditoContado',
                'ClienteCampo1': '$Campo1',
                'ClienteCampo2': '$Campo2',
                'ClienteCampo3': '$Campo3',
                'ClienteCampo4': '$Campo4',
                'ClienteCaracteristica4': { '$toInt': '$ClienteCaracteristica4' },
                'ClienteCaracteristica21': { '$toInt': '$ClienteCaracteristica21' },
                'ClienteCaracteristica22': { '$toInt': '$ClienteCaracteristica22' },
                'ClienteCaracteristica23': { '$toInt': '$ClienteCaracteristica23' },
                'ClienteCaracteristica24': { '$toInt': '$ClienteCaracteristica24' },
                'ClienteCaracteristica25': { '$toInt': '$ClienteCaracteristica25' },
                'ClienteCaracteristica26': { '$toInt': '$ClienteCaracteristica26' },
                'ClienteCaracteristica27': { '$toInt': '$ClienteCaracteristica27' },
                'ClienteCaracteristica28': { '$toInt': '$ClienteCaracteristica28' },
                'ClienteCaracteristica29': { '$toInt': '$ClienteCaracteristica29' },
                'ClienteCaracteristica30': { '$toInt': '$ClienteCaracteristica30' },
                'ClienteInhabilitadoBonificacion': '$InhabilitadoBonificacion',
                'ClienteInhabilitadoDescuento': '$InhabilitadoDescuento'
            }
        },
        # Ordenar por PKID del cliente
        {
            '$sort': {
                'PKID_Cliente': 1
            }
        }
      
    ]

    # Ejecutar la consulta
    result = list(cliente_collection.aggregate(pipeline))

    # Colección de destino
    conversion_collection = db['conversion_tablaclientes']

    if result:
        # Convertir el resultado a un DataFrame de pandas
        df = pd.DataFrame(result)
        
        # Mostrar la tabla
        #print(df.to_string(index=False))
        
        # Eliminar documentos existentes en la colección de destino
        conversion_collection.delete_many({})  # Elimina todos los documentos de la colección
        
        # Insertar los resultados en la colección de destino
        conversion_collection.insert_many(result)
        print("Datos insertados en 'conversiontablaclientes' exitosamente.")
    else:
        print("No se encontraron resultados con la consulta.")

except ServerSelectionTimeoutError:
    print("Error de conexión a MongoDB. El servidor no está disponible.")
except OperationFailure as e:
    print(f"Error en la operación: {e}")
except Exception as e:
    print(f"Ocurrió un error: {e}")
