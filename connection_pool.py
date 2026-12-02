import logging
import threading
from typing import Dict, Any, Optional

import pyodbc
import pymongo
from pymongo.database import Database
from pymongo.mongo_client import MongoClient

try:
    pyodbc.pooling = True
except AttributeError:
    pass

class ConnectionPool:
    """
    Manages SQL Server and MongoDB connections for the ETL Hub.
    Ensures thread-safe access and connection pooling.
    """
    
    def __init__(self, connections_config: Dict[str, Any]):
        self.config = connections_config or {}
        self.mongo_clients: Dict[str, MongoClient] = {}
        self._lock = threading.Lock()
        self.logger = logging.getLogger('ETLHub.ConnectionPool')
        self.logger.info("Initialized ConnectionPool.")

    def update_config(self, new_connections_config: Dict[str, Any]):
        """Updates the configuration in memory and resets active MongoDB clients."""
        with self._lock:
            self.logger.info("Actualizando configuración de conexiones en el pool...")
            for name, client in self.mongo_clients.items():
                try:
                    client.close()
                except Exception:
                    pass
            self.mongo_clients.clear()
            self.config = new_connections_config or {}
            self.logger.info("Pool de conexiones recargado con nueva configuración.")

    def get_sql_connection(self, name: str) -> pyodbc.Connection:
        """Retrieves a pyodbc connection from the ODBC pool."""
        with self._lock:
            if name not in self.config:
                self.logger.error(f"SQL connection '{name}' not found in configuration.")
                raise ValueError(f"SQL connection '{name}' not found in configuration.")
            
            conn_info = self.config[name]
            driver = conn_info.get('driver', 'SQL Server')
            server = conn_info.get('server')
            database = conn_info.get('database')
            uid = conn_info.get('uid')
            pwd = conn_info.get('pwd')
            
            if not all([server, database, uid, pwd]):
                raise ValueError(f"Incomplete SQL configuration for '{name}'.")
            
            conn_str = f"DRIVER={{{driver}}};SERVER={server};DATABASE={database};UID={uid};PWD={pwd}"
            self.logger.info(f"Retrieving SQL connection to {server}\\{database} (Pool: {name})")
            return pyodbc.connect(conn_str)

    def get_mongo_client(self, name: Optional[str] = None) -> MongoClient:
        """Retrieves or creates a cached MongoDB client instance."""
        with self._lock:
            if not name:
                # Find default or first mongo connection
                mongo_keys = [k for k, v in self.config.items() if 'uri' in v]
                name = 'mongo_main' if 'mongo_main' in self.config else (mongo_keys[0] if mongo_keys else 'mongo_tradde')

            if name not in self.config:
                self.logger.error(f"MongoDB connection '{name}' not found in configuration.")
                raise ValueError(f"MongoDB connection '{name}' not found in configuration.")
            
            if name not in self.mongo_clients:
                conn_info = self.config[name]
                uri = conn_info.get('uri')
                if not uri:
                    raise ValueError(f"MongoDB URI not provided for '{name}'.")
                
                max_pool = conn_info.get('max_pool', 20)
                self.logger.info(f"Creando cliente MongoDB para {uri} (Pool: {name}, maxPoolSize: {max_pool})")
                client = pymongo.MongoClient(uri, maxPoolSize=max_pool)
                self.mongo_clients[name] = client
                
            return self.mongo_clients[name]

    def get_mongo_db(self, name: Optional[str] = None) -> Database:
        """Retrieves the configured MongoDB database object."""
        with self._lock:
            if not name:
                mongo_keys = [k for k, v in self.config.items() if 'uri' in v]
                name = 'mongo_main' if 'mongo_main' in self.config else (mongo_keys[0] if mongo_keys else 'mongo_tradde')
            
            if name not in self.config:
                raise ValueError(f"MongoDB connection '{name}' not configured.")
            
            db_name = self.config[name].get('database', 'tradde-mixtos')
        
        client = self.get_mongo_client(name)
        return client[db_name]

    def close_all(self):
        """Closes all cached MongoDB client connections."""
        with self._lock:
            for name, client in self.mongo_clients.items():
                self.logger.info(f"Cerrando cliente MongoDB {name}")
                try:
                    client.close()
                except Exception:
                    pass
            self.mongo_clients.clear()
            self.logger.info("Todas las conexiones MongoDB cerradas.")

    def get_connection_info(self) -> Dict[str, Any]:
        """Retrieves info about connection configurations."""
        info = {}
        with self._lock:
            for name, cfg in self.config.items():
                conn_type = 'sql' if 'driver' in cfg else 'mongo'
                if conn_type == 'mongo':
                    info[name] = {
                        'type': conn_type,
                        'database': cfg.get('database'),
                        'uri': cfg.get('uri'),
                        'active': name in self.mongo_clients
                    }
                else:
                    info[name] = {
                        'type': conn_type,
                        'database': cfg.get('database'),
                        'server': cfg.get('server'),
                        'active': True
                    }
        return info
