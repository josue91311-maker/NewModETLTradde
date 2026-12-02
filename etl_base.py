import logging
from typing import Optional, ClassVar, Generator, Tuple, List, Dict, Any
from datetime import date, timedelta

import pyodbc
from pymongo.database import Database

# Type hint import to avoid circular imports where possible
try:
    from .connection_pool import ConnectionPool
except ImportError:
    pass

class ETLBase:
    """
    Optional base class for ETL processes providing common utilities for 
    logging, date ranges, data extraction, and progress reporting.
    """
    
    # This class variable should be set by the ETL Hub before any ETL instances are created
    _connection_pool: ClassVar[Optional['ConnectionPool']] = None
    
    def __init__(self, name: Optional[str] = None):
        """
        Initialize the ETLBase instance.
        
        Args:
            name (str, optional): The name of the ETL process. Used for logging. 
                                  Defaults to the class name.
        """
        self.name = name or self.__class__.__name__
        self.logger = logging.getLogger(f'ETLHub.ETL.{self.name}')
        
    def get_sql_connection(self, conn_name: str) -> pyodbc.Connection:
        """
        Retrieves a SQL connection from the global connection pool.
        
        Args:
            conn_name (str): The configuration name of the connection (e.g., 'sql_vega').
            
        Returns:
            pyodbc.Connection: An active ODBC connection.
            
        Raises:
            RuntimeError: If the connection pool has not been initialized.
        """
        if self._connection_pool is None:
            self.logger.error("Attempted to get SQL connection before pool initialization.")
            raise RuntimeError("Connection pool has not been initialized.")
            
        return self._connection_pool.get_sql_connection(conn_name)
        
    def get_mongo_db(self, conn_name: str) -> Database:
        """
        Retrieves a MongoDB database from the global connection pool.
        
        Args:
            conn_name (str): The configuration name of the connection (e.g., 'mongo_tradde').
            
        Returns:
            Database: A pymongo Database instance.
            
        Raises:
            RuntimeError: If the connection pool has not been initialized.
        """
        if self._connection_pool is None:
            self.logger.error("Attempted to get MongoDB database before pool initialization.")
            raise RuntimeError("Connection pool has not been initialized.")
            
        return self._connection_pool.get_mongo_db(conn_name)
        
    def get_date_range(self) -> Tuple[str, str]:
        """
        Returns a date range from the first day of the previous month to today.
        
        Returns:
            Tuple[str, str]: (fecha_inicio, fecha_fin) formatted as 'YYYY/MM/DD'.
        """
        today = date.today()
        # Find the first day of this month
        first_day_this_month = today.replace(day=1)
        # Find the last day of previous month
        last_day_prev_month = first_day_this_month - timedelta(days=1)
        # Find the first day of previous month
        first_day_prev_month = last_day_prev_month.replace(day=1)
        
        return (
            first_day_prev_month.strftime('%Y/%m/%d'),
            today.strftime('%Y/%m/%d')
        )
        
    def extract_streaming(self, cursor: pyodbc.Cursor, batch_size: int = 50000) -> Generator[List[Dict[str, Any]], None, None]:
        """
        A generator that yields batches of rows as dictionaries from a pyodbc cursor.
        
        Args:
            cursor (pyodbc.Cursor): An active pyodbc cursor that has executed a query.
            batch_size (int, optional): The number of rows to yield in each batch. Defaults to 50000.
            
        Yields:
            List[Dict[str, Any]]: A batch of rows, where each row is a dictionary mapping 
                                  column names to cell values.
        """
        if not cursor.description:
            return
            
        columns = [column[0] for column in cursor.description]
        
        while True:
            rows = cursor.fetchmany(batch_size)
            if not rows:
                break
                
            batch = [dict(zip(columns, row)) for row in rows]
            yield batch
            
    def log_progress(self, current: int, total: int, label: str = ''):
        """
        Logs the progress percentage of an ongoing operation.
        
        Args:
            current (int): The current progress amount (e.g., rows processed).
            total (int): The total amount (e.g., total rows expected).
            label (str, optional): A label prefixing the progress log. Defaults to ''.
        """
        if total > 0:
            pct = (current / total) * 100
            self.logger.info(f"{label} Progress: {current}/{total} ({pct:.2f}%)".strip())
        else:
            self.logger.info(f"{label} Progress: {current} (Total unknown)".strip())
