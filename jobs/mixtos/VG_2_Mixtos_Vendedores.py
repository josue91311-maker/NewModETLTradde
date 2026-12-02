import logging
from datetime import datetime
import time
from etl_base import ETLBase

class VendedorSyncRadar(ETLBase):
    """
    Sincronizacion Vista General Vendedores (Mixtos).
    Utiliza el pool de conexiones centralizado de ETLHub para SQL Server y MongoDB.
    """
    def __init__(self):
        super().__init__('VG_2_Mixtos_Vendedores')
        self.mongo_db = self.get_mongo_db('mongo_main')
        self.main_collection = self.mongo_db['vista_General_vendedor']

    def _get_sql_conn(self):
        return self.get_sql_connection('sql_vega')

    def obtener_ids_auditoria(self):
        try:
            conn = self._get_sql_conn()
            cursor = conn.cursor()
            query = """
            SELECT IdAuditoria 
            FROM AuditoriaCambiosRadar 
            WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
              AND tABLA IN ('Persona','Vendedor')
              AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE) 
              AND ClavePrimaria IN (
                  SELECT ClavePrimaria 
                  FROM AuditoriaCambiosRadar 
                  WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
                    AND tABLA IN ('Vendedor')
                    AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
              )  
              AND IdAuditoria NOT IN (
                  SELECT IdAuditoria 
                  FROM Auditoria_actualizacionRadar 
                  WHERE procesado = 1 
                    AND VistaAuditada = 'VG_Tiendas_Vendedor'
              )
            """
            cursor.execute(query)
            ids = [row[0] for row in cursor.fetchall()]
            cursor.close()
            conn.close()
            return ids
        except Exception as e:
            self.logger.error(f"Error obteniendo IDs de auditoria: {e}")
            return []

    def obtener_datos_vendedores(self):
        try:
            conn = self._get_sql_conn()
            cursor = conn.cursor()
            query = """
            WITH auditoriaradar AS (
                SELECT DISTINCT ClavePrimaria AS idvendedor 
                FROM AuditoriaCambiosRadar 
                WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
                  AND tABLA IN ('Persona','Vendedor')
                  AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE) 
                  AND ClavePrimaria IN (
                      SELECT ClavePrimaria 
                      FROM AuditoriaCambiosRadar 
                      WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT') 
                        AND tABLA IN ('Vendedor')
                        AND CAST(fecha AS DATE) = CAST(GETDATE() AS DATE)
                  )  
                  AND IdAuditoria NOT IN (
                      SELECT IdAuditoria 
                      FROM Auditoria_actualizacionRadar 
                      WHERE procesado = 1 
                        AND VistaAuditada = 'VG_Tiendas_Vendedor'
                  )
            )
            SELECT p.PKID AS 'ID_Vega',
                   RTRIM(p.Codigo) AS 'VendedorCodigo',
                   RTRIM(p.nombre) AS 'VendedorNombreCompleto',
                   p.Activo AS 'VendedorActivo',
                   RTRIM(p.email) AS 'VendedorEmail',
                   p.FechaCumpleanos AS 'VendedorFechaNacimiento',
                   RTRIM(f.Codigo) AS 'VendedorCodigoFuerzaVentas',
                   RTRIM(g.Nombre) AS 'VendedorNombreEquipoVentas',
                   RTRIM(s.Nombre) AS 'VendedorNombreSucursal',
                   RTRIM(s.Codigo) AS 'VendedorCodigoSucursal',
                   RTRIM(f.Nombre) AS 'VendedorNombreFuerzaVentas',
                   RTRIM(f.Observacion) AS 'VendedorObservacionFuerzaVentas',
                   RTRIM(p.DocIdentidad) AS 'VendedorDocIdentidad'
            FROM vendedor c 
            INNER JOIN Persona p ON c.PKID = p.PKID
            INNER JOIN grupoventas g ON g.pkid = c.idgrupoventas
            INNER JOIN FuerzaVentas f ON f.PKID = g.IDFuerzaVentas
            INNER JOIN sucursal s ON s.PKID = c.IDSucursal
            INNER JOIN auditoriaradar aa ON aa.idvendedor = p.PKID
            """
            cursor.execute(query)
            columns = [col[0] for col in cursor.description]
            results = []
            for row in cursor.fetchall():
                results.append(dict(zip(columns, row)))
            cursor.close()
            conn.close()
            return results
        except Exception as e:
            self.logger.error(f"Error obteniendo datos de vendedores: {e}")
            return []

    def convertir_documento_mongo(self, row):
        doc = {}
        timestamp = datetime.utcnow()
        campos_int = ['ID_Vega']
        campos_bool = ['VendedorExtranjero', 'VendedorDescriptivo', 'VendedorActivo', 'VendedorExceptuadoDePercepcion']
        campos_string = [
            'VendedorCodigo', 'VendedorNombreCompleto', 'VendedorEmail', 
            'VendedorFechaNacimiento', 'VendedorCodigoFuerzaVentas', 'VendedorNombreEquipoVentas', 
            'VendedorNombreSucursal', 'VendedorCodigoSucursal', 'VendedorNombreFuerzaVentas', 
            'VendedorObservacionFuerzaVentas', 'VendedorDocIdentidad'
        ]
        for key, value in row.items():
            if value is None:
                doc[key] = None if key in campos_string else 0 if key in campos_int else False
            elif key in campos_int:
                doc[key] = int(value)
            elif key in campos_bool:
                doc[key] = bool(value)
            elif key in campos_string:
                doc[key] = str(value).strip()
            else:
                doc[key] = value
        doc['migration_timestamp'] = timestamp
        return doc

    def sincronizar_mongo(self, datos):
        insertados = 0
        actualizados = 0
        try:
            for row in datos:
                doc = self.convertir_documento_mongo(row)
                pkid = doc['ID_Vega']
                res = self.main_collection.replace_one({'ID_Vega': pkid}, doc, upsert=True)
                if res.upserted_id is not None:
                    insertados += 1
                else:
                    actualizados += 1
        except Exception as e:
            self.logger.error(f"Error sincronizando con MongoDB: {e}")
        return insertados, actualizados

    def registrar_auditoria(self, ids_auditoria):
        if not ids_auditoria:
            return
        try:
            conn = self._get_sql_conn()
            cursor = conn.cursor()
            query = "INSERT INTO Auditoria_actualizacionRadar (IdAuditoria, VistaAuditada, procesado) VALUES (?, 'VG_Tiendas_Vendedor', 1)"
            params = [(id_audit,) for id_audit in ids_auditoria]
            cursor.executemany(query, params)
            conn.commit()
            cursor.close()
            conn.close()
        except Exception as e:
            self.logger.error(f"Error registrando auditoria: {e}")

    def ejecutar_sincronizacion(self):
        inicio = time.time()
        print(f"[{self.name}] Iniciando sincronizacion...")
        ids_auditoria = self.obtener_ids_auditoria()
        print(f"[{self.name}] IDs de auditoria encontrados: {len(ids_auditoria)}")
        if not ids_auditoria:
            print(f"[{self.name}] No hay cambios pendientes por procesar.")
            return

        datos_vendedores = self.obtener_datos_vendedores()
        print(f"[{self.name}] Registros de vendedores obtenidos: {len(datos_vendedores)}")
        if not datos_vendedores:
            print(f"[{self.name}] No hay datos para sincronizar.")
            return

        insertados, actualizados = self.sincronizar_mongo(datos_vendedores)
        self.registrar_auditoria(ids_auditoria)
        duracion = time.time() - inicio
        print(f"[{self.name}] Sincronizacion completada en {duracion:.2f}s | Insertados: {insertados} | Actualizados: {actualizados}")

if __name__ == "__main__":
    sync = VendedorSyncRadar()
    sync.ejecutar_sincronizacion()
