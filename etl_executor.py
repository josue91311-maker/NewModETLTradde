import importlib
import logging
import threading
import time
import io
import sys
import traceback
from datetime import datetime
from typing import Dict, List, Optional
from dateutil.relativedelta import relativedelta

from etl_models import ETLDatabase

logger = logging.getLogger(__name__)

class LogCaptureHandler(logging.Handler):
    """Handler to capture logging output during ETL execution."""
    def __init__(self):
        super().__init__()
        self.buffer = io.StringIO()
        self.setFormatter(logging.Formatter('%(asctime)s [%(levelname)s] %(message)s'))

    def emit(self, record):
        try:
            msg = self.format(record)
            self.buffer.write(msg + '\n')
        except Exception:
            pass

    def get_logs(self) -> str:
        return self.buffer.getvalue()

class ETLExecutor:
    """The execution engine that imports and runs ETL modules dynamically."""
    
    def __init__(self, config: Dict, db: ETLDatabase):
        self.config = config
        self.db = db
        self._running_etls = set()
        self._lock = threading.Lock()
        self._module_cache = {}
        
        # Setup semaphores for groups
        self.semaphores = {}
        for group_name, group_cfg in self.config.get('groups', {}).items():
            max_concurrent = group_cfg.get('max_concurrent', 1)
            if group_cfg.get('execution_mode') == 'sequential' or group_cfg.get('mode') == 'sequential':
                max_concurrent = 1
            self.semaphores[group_name] = threading.Semaphore(max_concurrent)

    def execute(self, etl_name: str, triggered_by: str = 'schedule') -> Dict:
        """Execute an ETL process dynamically."""
        with self._lock:
            if etl_name in self._running_etls:
                logger.info(f"ETL '{etl_name}' ya está en ejecución. Saltando.")
                return {'status': 'skipped', 'error': 'Already running', 'duration': 0}
            self._running_etls.add(etl_name)

        etl_config = self.config.get('etls', {}).get(etl_name)
        if not etl_config:
            with self._lock:
                self._running_etls.remove(etl_name)
            return {'status': 'error', 'error': 'Configuración no encontrada', 'duration': 0}

        group_name = etl_config.get('group', 'default')
        display_name = etl_config.get('display_name', etl_name)
        py_file = etl_config.get('py_file') or f"{etl_config.get('module')}.py"

        # Check if enabled in DB (only block scheduled executions, not manual)
        if triggered_by != 'manual' and not self.db.is_enabled(etl_name):
            with self._lock:
                self._running_etls.remove(etl_name)
            logger.info(f"ETL '{etl_name}' está desactivado. Saltando.")
            return {'status': 'skipped', 'error': 'Disabled', 'duration': 0}

        # Active hours check (only for scheduled executions, not manual)
        if triggered_by == 'schedule':
            active_hours = etl_config.get('schedule', {}).get('active_hours')
            if active_hours and not self.is_within_active_hours(active_hours):
                with self._lock:
                    self._running_etls.remove(etl_name)
                logger.info(f"ETL '{etl_name}' fuera del horario activo ({active_hours}). Saltando.")
                return {'status': 'skipped', 'error': 'Outside active hours', 'duration': 0}

        # Acquire semaphore for group if exists
        sem = self.semaphores.get(group_name)
        if sem:
            sem.acquire()

        execution_id = self.db.log_start(etl_name, group_name, display_name, py_file, triggered_by)
        start_time = time.time()
        
        # Setup log capturing
        capture_handler = LogCaptureHandler()
        root_logger = logging.getLogger()
        root_logger.addHandler(capture_handler)
        
        stdout_capture = io.StringIO()
        old_stdout = sys.stdout
        
        try:
            sys.stdout = stdout_capture
            logger.info(f"Iniciando ejecución de ETL [{etl_name}] ({py_file})...")
            self._import_and_run(etl_name, etl_config)
            duration = time.time() - start_time
            
            # Combine captured logs
            captured_text = stdout_capture.getvalue() + "\n" + capture_handler.get_logs()
            self.db.log_end(execution_id, status='success', execution_log=captured_text)
            logger.info(f"ETL [{etl_name}] completado exitosamente en {duration:.2f}s")
            return {'status': 'success', 'duration': duration, 'error': None}
        except Exception as e:
            error_trace = traceback.format_exc()
            logger.error(f"Error ejecutando ETL [{etl_name}]: {e}\n{error_trace}")
            duration = time.time() - start_time
            captured_text = stdout_capture.getvalue() + "\n" + capture_handler.get_logs() + f"\nTraceback:\n{error_trace}"
            self.db.log_end(execution_id, status='error', error_message=str(e), execution_log=captured_text)
            return {'status': 'error', 'duration': duration, 'error': str(e)}
        finally:
            sys.stdout = old_stdout
            root_logger.removeHandler(capture_handler)
            with self._lock:
                self._running_etls.discard(etl_name)
            if sem:
                sem.release()

    def is_running(self, etl_name: str) -> bool:
        """Check if an ETL is currently running."""
        with self._lock:
            return etl_name in self._running_etls

    def get_running_etls(self) -> List[str]:
        """Get a list of currently running ETLs."""
        with self._lock:
            return list(self._running_etls)

    def is_within_active_hours(self, active_hours: List[str]) -> bool:
        """Check if current time is within active hours ['HH:MM', 'HH:MM']."""
        if not active_hours or len(active_hours) != 2:
            return True
            
        now = datetime.now()
        current_time = now.time()
        
        try:
            start_time = datetime.strptime(active_hours[0], '%H:%M').time()
            end_time = datetime.strptime(active_hours[1], '%H:%M').time()
            
            if start_time <= end_time:
                return start_time <= current_time <= end_time
            else:
                return current_time >= start_time or current_time <= end_time
        except ValueError:
            logger.error(f"Formato inválido de active_hours: {active_hours}")
            return True

    def reload_module(self, etl_name: str):
        """Force reimport of an ETL module."""
        with self._lock:
            etl_config = self.config.get('etls', {}).get(etl_name)
            if etl_config:
                module_name = etl_config.get('module')
                if module_name and module_name in self._module_cache:
                    logger.info(f"Recargando módulo '{module_name}'")
                    importlib.reload(self._module_cache[module_name])

    def _import_and_run(self, etl_name: str, etl_config: Dict):
        """Internal method to dynamically import and run an ETL."""
        module_name = etl_config.get('module')
        class_name = etl_config.get('class')
        method_name = etl_config.get('method', 'run')
        params_config = etl_config.get('params', {})
        
        if not module_name:
            raise ValueError(f"No se especificó módulo para el ETL '{etl_name}'")
            
        with self._lock:
            if module_name not in self._module_cache:
                self._module_cache[module_name] = importlib.import_module(module_name)
            else:
                try:
                    self._module_cache[module_name] = importlib.reload(self._module_cache[module_name])
                except Exception as e:
                    logger.warning(f"No se pudo recargar módulo '{module_name}': {e}")
            module = self._module_cache[module_name]
            
        args = self._resolve_params(params_config)
        
        def _invoke(func, *call_args):
            func_name = getattr(func, '__name__', str(func))
            print(f"[ETLHub] Archivo ejecutado: {getattr(module, '__file__', 'desconocido')}")
            print(f"[ETLHub] Función invocada: {func_name}")
            if hasattr(module, 'app') and hasattr(getattr(module, 'app'), 'app_context'):
                with getattr(module, 'app').app_context():
                    return func(*call_args)
            return func(*call_args)
        
        if class_name:
            cls = getattr(module, class_name)
            try:
                instance = cls()
                method = getattr(instance, method_name)
            except TypeError:
                # Classmethod or staticmethod
                method = getattr(cls, method_name)
            return _invoke(method, *args)
        elif hasattr(module, 'ejecutar_tareas'):
            return _invoke(getattr(module, 'ejecutar_tareas'), *args)
        elif hasattr(module, method_name):
            method = getattr(module, method_name)
            return _invoke(method, *args)
        elif hasattr(module, 'ejecutar_ahora'):
            return _invoke(getattr(module, 'ejecutar_ahora'), *args)
        elif hasattr(module, 'ejecutar_sincronizacion'):
            return _invoke(getattr(module, 'ejecutar_sincronizacion'), *args)
        elif hasattr(module, 'ejecutar_etl'):
            return _invoke(getattr(module, 'ejecutar_etl'), *args)
        elif hasattr(module, 'run_etl'):
            return _invoke(getattr(module, 'run_etl'), *args)
        elif hasattr(module, 'refresh_materialized_view'):
            return _invoke(getattr(module, 'refresh_materialized_view'), *args)
        else:
            # Script plano que se ejecuta a nivel de módulo: recargar para ejecutar
            logger.info(f"El módulo '{module_name}' no define función '{method_name}'. Ejecutando mediante recarga...")
            importlib.reload(module)
            return None

    def _resolve_params(self, params: Dict) -> List:
        """Resolve parameters to positional arguments."""
        args = []
        if params.get('date_range') == 'auto':
            today = datetime.now()
            first_day_prev_month = (today.replace(day=1) - relativedelta(months=1))
            args.append(first_day_prev_month.strftime('%Y/%m/%d'))
            args.append(today.strftime('%Y/%m/%d'))
            
        return args
