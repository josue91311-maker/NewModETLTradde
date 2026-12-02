import sqlite3
import threading
import logging
from datetime import datetime, timezone
from typing import Dict, List, Optional, Any

logger = logging.getLogger(__name__)

class ETLDatabase:
    """SQLite database layer for persisting ETL execution history and state."""
    
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._lock = threading.Lock()
        self.conn = sqlite3.connect(
            self.db_path, 
            check_same_thread=False,
            isolation_level=None
        )
        self.conn.row_factory = sqlite3.Row
        self.init_db()

    def init_db(self):
        """Create tables and apply migrations if they do not exist."""
        with self._lock:
            cursor = self.conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS etl_executions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    etl_name TEXT NOT NULL,
                    group_name TEXT,
                    display_name TEXT,
                    py_file TEXT,
                    started_at TEXT NOT NULL,
                    finished_at TEXT,
                    duration_seconds REAL,
                    status TEXT NOT NULL,
                    error_message TEXT,
                    execution_log TEXT,
                    records_processed INTEGER,
                    triggered_by TEXT
                )
            ''')
            
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS etl_state (
                    etl_name TEXT PRIMARY KEY,
                    enabled INTEGER DEFAULT 0,
                    save_logs INTEGER DEFAULT 1,
                    last_success TEXT,
                    last_error TEXT,
                    last_status TEXT,
                    last_error_message TEXT,
                    total_runs INTEGER DEFAULT 0,
                    total_errors INTEGER DEFAULT 0,
                    avg_duration REAL DEFAULT 0
                )
            ''')
            
            # Migration check for new columns in case table exists
            try:
                cursor.execute("ALTER TABLE etl_executions ADD COLUMN py_file TEXT")
            except sqlite3.OperationalError:
                pass
            try:
                cursor.execute("ALTER TABLE etl_executions ADD COLUMN execution_log TEXT")
            except sqlite3.OperationalError:
                pass
            try:
                cursor.execute("ALTER TABLE etl_state ADD COLUMN save_logs INTEGER DEFAULT 1")
            except sqlite3.OperationalError:
                pass
            try:
                cursor.execute("ALTER TABLE etl_state ADD COLUMN last_status TEXT")
            except sqlite3.OperationalError:
                pass
            try:
                cursor.execute("ALTER TABLE etl_state ADD COLUMN last_error_message TEXT")
            except sqlite3.OperationalError:
                pass
                
            self.conn.commit()

    def log_start(self, etl_name: str, group_name: str, display_name: str, py_file: str = '', triggered_by: str = 'schedule') -> int:
        """Log the start of an ETL execution and return execution_id."""
        started_at = datetime.now().isoformat()
        with self._lock:
            cursor = self.conn.cursor()
            cursor.execute('''
                INSERT INTO etl_executions 
                (etl_name, group_name, display_name, py_file, started_at, status, triggered_by)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            ''', (etl_name, group_name, display_name, py_file, started_at, 'running', triggered_by))
            execution_id = cursor.lastrowid
            
            cursor.execute('''
                INSERT INTO etl_state (etl_name, total_runs, last_status)
                VALUES (?, 1, 'running')
                ON CONFLICT(etl_name) DO UPDATE SET total_runs = total_runs + 1, last_status = 'running'
            ''', (etl_name,))
            self.conn.commit()
            return execution_id

    def log_end(self, execution_id: int, status: str, error_message: Optional[str] = None, execution_log: Optional[str] = None, records_processed: int = 0):
        """Log the end of an ETL execution."""
        finished_at = datetime.now()
        with self._lock:
            cursor = self.conn.cursor()
            
            cursor.execute('SELECT etl_name, started_at FROM etl_executions WHERE id = ?', (execution_id,))
            row = cursor.fetchone()
            if not row:
                return
                
            etl_name = row['etl_name']
            started_at = datetime.fromisoformat(row['started_at'])
            duration_seconds = (finished_at - started_at).total_seconds()
            
            # Check if logs should be saved
            cursor.execute('SELECT save_logs FROM etl_state WHERE etl_name = ?', (etl_name,))
            state_row = cursor.fetchone()
            save_logs = bool(state_row['save_logs']) if state_row and state_row['save_logs'] is not None else True
            
            log_to_save = execution_log if save_logs else None
            
            cursor.execute('''
                UPDATE etl_executions 
                SET finished_at = ?, duration_seconds = ?, status = ?, error_message = ?, execution_log = ?, records_processed = ?
                WHERE id = ?
            ''', (finished_at.isoformat(), duration_seconds, status, error_message, log_to_save, records_processed, execution_id))
            
            if status == 'success':
                cursor.execute('''
                    UPDATE etl_state 
                    SET last_success = ?,
                        last_status = 'success',
                        last_error_message = NULL,
                        avg_duration = (avg_duration * (total_runs - 1) + ?) / total_runs
                    WHERE etl_name = ?
                ''', (finished_at.isoformat(), duration_seconds, etl_name))
            elif status == 'error':
                cursor.execute('''
                    UPDATE etl_state 
                    SET last_error = ?,
                        last_status = 'error',
                        last_error_message = ?,
                        total_errors = total_errors + 1
                    WHERE etl_name = ?
                ''', (finished_at.isoformat(), error_message, etl_name))
                
            self.conn.commit()

    def get_history(self, etl_name: Optional[str] = None, limit: int = 10, offset: int = 0, start_date: Optional[str] = None, end_date: Optional[str] = None) -> Dict[str, Any]:
        """Retrieve execution history with pagination and date range filtering."""
        with self._lock:
            cursor = self.conn.cursor()
            conditions = []
            params = []
            
            if etl_name:
                conditions.append("etl_name = ?")
                params.append(etl_name)
                
            if start_date:
                conditions.append("date(started_at) >= date(?)")
                params.append(start_date)
                
            if end_date:
                conditions.append("date(started_at) <= date(?)")
                params.append(end_date)
                
            where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
            
            # Get total count matching criteria
            count_query = f"SELECT COUNT(*) as total FROM etl_executions {where_clause}"
            cursor.execute(count_query, params)
            total = cursor.fetchone()['total']
            
            # Fetch paginated rows
            data_query = f"SELECT * FROM etl_executions {where_clause} ORDER BY id DESC LIMIT ? OFFSET ?"
            data_params = params + [limit, offset]
            cursor.execute(data_query, data_params)
            rows = [dict(row) for row in cursor.fetchall()]
            
            return {
                "records": rows,
                "total": total,
                "limit": limit,
                "offset": offset
            }

    def get_execution_detail(self, execution_id: int) -> Optional[Dict]:
        """Retrieve full details including logs for a single execution."""
        with self._lock:
            cursor = self.conn.cursor()
            cursor.execute('SELECT * FROM etl_executions WHERE id = ?', (execution_id,))
            row = cursor.fetchone()
            return dict(row) if row else None

    def get_etl_states(self) -> Dict[str, Dict]:
        """Retrieve all ETL states."""
        with self._lock:
            cursor = self.conn.cursor()
            cursor.execute('SELECT * FROM etl_state')
            return {row['etl_name']: dict(row) for row in cursor.fetchall()}

    def get_stats(self) -> Dict:
        """Retrieve global stats: total_runs, total_errors, success_rate."""
        with self._lock:
            cursor = self.conn.cursor()
            cursor.execute('SELECT SUM(total_runs) as runs, SUM(total_errors) as errors FROM etl_state')
            row = cursor.fetchone()
            total_runs = row['runs'] or 0
            total_errors = row['errors'] or 0
            success_rate = ((total_runs - total_errors) / total_runs * 100) if total_runs > 0 else 100.0
            
            return {
                'total_runs': total_runs,
                'total_errors': total_errors,
                'success_rate': success_rate
            }

    def set_enabled(self, etl_name: str, enabled: bool):
        """Enable or disable an ETL."""
        val = 1 if enabled else 0
        with self._lock:
            cursor = self.conn.cursor()
            cursor.execute('''
                INSERT INTO etl_state (etl_name, enabled)
                VALUES (?, ?)
                ON CONFLICT(etl_name) DO UPDATE SET enabled = ?
            ''', (etl_name, val, val))
            self.conn.commit()

    def is_enabled(self, etl_name: str) -> bool:
        """Check if an ETL is enabled."""
        with self._lock:
            cursor = self.conn.cursor()
            cursor.execute('SELECT enabled FROM etl_state WHERE etl_name = ?', (etl_name,))
            row = cursor.fetchone()
            return bool(row['enabled']) if row else False

    def set_save_logs(self, etl_name: str, save_logs: bool):
        """Enable or disable log saving for an ETL."""
        val = 1 if save_logs else 0
        with self._lock:
            cursor = self.conn.cursor()
            cursor.execute('''
                INSERT INTO etl_state (etl_name, save_logs)
                VALUES (?, ?)
                ON CONFLICT(etl_name) DO UPDATE SET save_logs = ?
            ''', (etl_name, val, val))
            self.conn.commit()

    def should_save_logs(self, etl_name: str) -> bool:
        """Check if logs should be saved for an ETL."""
        with self._lock:
            cursor = self.conn.cursor()
            cursor.execute('SELECT save_logs FROM etl_state WHERE etl_name = ?', (etl_name,))
            row = cursor.fetchone()
            return bool(row['save_logs']) if row and row['save_logs'] is not None else True

    def purge_logs(self, days: Optional[int] = None, etl_name: Optional[str] = None) -> int:
        """
        Delete old execution logs and compact database.
        If days is None or 0 and etl_name is None, deletes all logs.
        If etl_name is specified, only deletes logs for that ETL (optionally filtered by days).
        Otherwise deletes logs older than specified days.
        """
        with self._lock:
            cursor = self.conn.cursor()
            conditions = []
            params = []

            if etl_name:
                conditions.append("etl_name = ?")
                params.append(etl_name)

            if days is not None and days > 0:
                conditions.append("datetime(started_at) < datetime('now', ?)")
                params.append(f'-{days} days')

            if conditions:
                where_clause = f"WHERE {' AND '.join(conditions)}"
                cursor.execute(f"DELETE FROM etl_executions {where_clause}", params)
            else:
                cursor.execute("DELETE FROM etl_executions")
                
            deleted = cursor.rowcount
            self.conn.commit()
            
            try:
                cursor.execute("VACUUM")
            except Exception:
                pass
                
            return max(0, deleted)

    def cleanup_old_records(self, days: int = 30):
        """Delete records older than N days."""
        self.purge_logs(days=days)
