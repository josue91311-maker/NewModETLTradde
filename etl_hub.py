"""
ETL Hub - Orquestador Central de ETLs
=====================================
Punto de entrada principal. Un solo servicio que gobierna todos los ETLs.

Uso:
    python etl_hub.py
    python etl_hub.py --config etl_config.yaml
    python etl_hub.py --port 8080
"""

import sys
import os
import signal
import logging
import argparse
import threading
from datetime import datetime
from pathlib import Path

import yaml
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.interval import IntervalTrigger
from apscheduler.triggers.cron import CronTrigger
from flask import Flask

# ---------------------------------------------------------------------------
# Setup: ensure ETLHub directory is in sys.path
# ---------------------------------------------------------------------------
SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))

from etl_executor import ETLExecutor
from etl_models import ETLDatabase
from etl_dashboard import create_dashboard
from connection_pool import ConnectionPool

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
def setup_logging(log_file: str | None = None):
    """Configure root logger with file + console handlers."""
    handlers = [logging.StreamHandler()]
    if log_file:
        log_dir = Path(log_file).parent
        log_dir.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(log_file, encoding='utf-8'))
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s [%(levelname)s] %(name)s - %(message)s',
        handlers=handlers,
    )
    logging.getLogger('apscheduler').setLevel(logging.WARNING)

logger = logging.getLogger('etl_hub')


class ETLHub:
    """
    Orquestador central que:
    1. Lee etl_config.yaml
    2. Registra cada ETL en APScheduler
    3. Gestiona la ejecución (paralela o secuencial por grupo)
    4. Sirve un dashboard web en un único puerto
    """

    def __init__(self, config_path: str = 'etl_config.yaml'):
        self.config_path = Path(config_path).resolve()
        self.config: dict = {}
        self.scheduler = BackgroundScheduler(
            job_defaults={
                'coalesce': True,
                'max_instances': 1,
                'misfire_grace_time': 60,
            },
            timezone='America/Lima',
        )
        self.db: ETLDatabase | None = None
        self.pool: ConnectionPool | None = None
        self.executor: ETLExecutor | None = None
        self.app: Flask | None = None
        self.start_time = datetime.now()
        self._lock = threading.Lock()

    # ------------------------------------------------------------------
    # Config loading & saving
    # ------------------------------------------------------------------
    def load_config(self):
        """Lee y parsea el archivo YAML de configuración."""
        logger.info(f"Cargando configuración desde {self.config_path}")
        if not self.config_path.exists():
            raise FileNotFoundError(f"Archivo de configuración no encontrado: {self.config_path}")
        with open(self.config_path, 'r', encoding='utf-8') as f:
            self.config = yaml.safe_load(f) or {}
        logger.info(
            f"Configuración cargada: {len(self.config.get('etls', {}))} ETLs, "
            f"{len(self.config.get('groups', {}))} grupos"
        )

    def save_config(self):
        """Guarda la configuración actual en el archivo YAML."""
        with self._lock:
            try:
                with open(self.config_path, 'w', encoding='utf-8') as f:
                    yaml.dump(self.config, f, default_flow_style=False, allow_unicode=True, sort_keys=False)
                logger.info(f"Configuración guardada en {self.config_path}")
                return True
            except Exception as e:
                logger.error(f"Error guardando configuración YAML: {e}")
                return False

    def _add_etl_paths(self):
        """Agrega los directorios de ETLs a sys.path para poder importarlos."""
        for path_str in self.config.get('etl_paths', []):
            p = Path(path_str)
            if not p.is_absolute():
                path = (SCRIPT_DIR / p).resolve()
            else:
                path = p.resolve()
            path_s = str(path)
            if path.exists() and path_s not in sys.path:
                sys.path.insert(0, path_s)
                logger.info(f"ETL path agregado: {path_s}")
            elif not path.exists():
                logger.warning(f"ETL path no existe: {path_s}")

    # ------------------------------------------------------------------
    # Initialize components
    # ------------------------------------------------------------------
    def _init_database(self):
        """Inicializa la base de datos SQLite y sincroniza estados iniciales."""
        db_path = self.config.get('server', {}).get('db_path', 'data/etl_hub.db')
        if not Path(db_path).is_absolute():
            db_path = str(SCRIPT_DIR / db_path)
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.db = ETLDatabase(db_path)
        self.db.init_db()

        # Sincronizar estados si es la primera vez
        current_states = self.db.get_etl_states()
        for etl_name, etl_cfg in self.config.get('etls', {}).items():
            if etl_name not in current_states:
                is_enabled = bool(etl_cfg.get('enabled', False))
                self.db.set_enabled(etl_name, is_enabled)
                self.db.set_save_logs(etl_name, bool(etl_cfg.get('save_logs', True)))

        logger.info(f"Base de datos inicializada: {db_path}")

    def _init_connection_pool(self):
        """Inicializa el pool de conexiones."""
        connections = self.config.get('connections', {})
        self.pool = ConnectionPool(connections)
        try:
            from etl_base import ETLBase
            ETLBase._connection_pool = self.pool
        except Exception as e:
            logger.warning(f"No se pudo vincular pool a ETLBase: {e}")
        logger.info(f"Pool de conexiones inicializado: {len(connections)} conexiones")

    def _init_executor(self):
        """Inicializa el motor de ejecución de ETLs."""
        self.executor = ETLExecutor(self.config, self.db)
        logger.info("Executor inicializado")

    def _init_flask(self):
        """Inicializa la aplicación Flask con el dashboard."""
        self.app = Flask(__name__)
        self.app.config['JSON_SORT_KEYS'] = False
        blueprint = create_dashboard(self)
        self.app.register_blueprint(blueprint)
        logger.info("Flask dashboard registrado")

    # ------------------------------------------------------------------
    # Scheduler job registration
    # ------------------------------------------------------------------
    def _build_schedule_description(self, schedule_cfg: dict) -> str:
        """Genera una descripción estándar y legible del schedule."""
        stype = schedule_cfg.get('type', 'interval')
        active = schedule_cfg.get('active_hours')
        hours_str = f" ({active[0]} - {active[1]})" if active and len(active) == 2 else ""

        if stype == 'interval':
            mins = schedule_cfg.get('every_minutes', 1)
            return f"Cada {mins} min{hours_str}"
        elif stype == 'cron':
            return f"Cron: {schedule_cfg.get('expression', '?')}{hours_str}"
        elif stype == 'fixed_times':
            times = schedule_cfg.get('times', [])
            if not times:
                return "Horas fijas (no definidas)"
            if len(times) <= 3:
                return f"Fijo: {', '.join(times)}"
            return f"Fijo: {times[0]}, {times[1]}, {times[2]}... (+{len(times)-3})"
        return "Manual"

    def register_etl_jobs(self):
        """Registra todos los ETLs en el scheduler."""
        etls = self.config.get('etls', {})
        registered = 0

        for etl_name, etl_cfg in etls.items():
            schedule_cfg = etl_cfg.get('schedule', {})
            stype = schedule_cfg.get('type', 'interval')
            job_id = f"etl_{etl_name}"

            try:
                if stype == 'interval':
                    minutes = max(1, int(schedule_cfg.get('every_minutes', 1)))
                    self.scheduler.add_job(
                        func=self._scheduled_execute,
                        trigger=IntervalTrigger(minutes=minutes),
                        id=job_id,
                        name=etl_cfg.get('display_name', etl_name),
                        args=[etl_name],
                        replace_existing=True,
                    )

                elif stype == 'cron':
                    expr = schedule_cfg.get('expression', '0 * * * *')
                    parts = expr.split()
                    trigger_kwargs = {}
                    if len(parts) >= 5:
                        trigger_kwargs = {
                            'minute': parts[0],
                            'hour': parts[1],
                            'day': parts[2],
                            'month': parts[3],
                            'day_of_week': parts[4],
                        }
                    self.scheduler.add_job(
                        func=self._scheduled_execute,
                        trigger=CronTrigger(**trigger_kwargs),
                        id=job_id,
                        name=etl_cfg.get('display_name', etl_name),
                        args=[etl_name],
                        replace_existing=True,
                    )

                elif stype == 'fixed_times':
                    times = schedule_cfg.get('times', [])
                    for i, t in enumerate(times):
                        if ':' in t:
                            h, m = t.split(':')
                            self.scheduler.add_job(
                                func=self._scheduled_execute,
                                trigger=CronTrigger(hour=int(h), minute=int(m)),
                                id=f"{job_id}_t{i}",
                                name=f"{etl_cfg.get('display_name', etl_name)} @{t}",
                                args=[etl_name],
                                replace_existing=True,
                            )

                if not self.db.is_enabled(etl_name):
                    try:
                        self.scheduler.pause_job(job_id)
                    except Exception:
                        pass

                registered += 1
            except Exception as e:
                logger.error(f"  [{etl_name}] error al registrar en scheduler: {e}")

        logger.info(f"Total: {registered}/{len(etls)} ETLs registrados en scheduler")

    def _scheduled_execute(self, etl_name: str):
        """Verifica si el ETL está activado antes de ejecutar en su horario."""
        if not self.db.is_enabled(etl_name):
            return

        etl_cfg = self.config.get('etls', {}).get(etl_name)
        if not etl_cfg:
            return

        schedule_cfg = etl_cfg.get('schedule', {})
        active_hours = schedule_cfg.get('active_hours')
        if active_hours and not self.executor.is_within_active_hours(active_hours):
            return

        self.executor.execute(etl_name, triggered_by='schedule')

    # ------------------------------------------------------------------
    # Public methods (used by dashboard)
    # ------------------------------------------------------------------
    def execute_etl_async(self, etl_name: str):
        """Ejecuta un ETL en un hilo separado (manual a demanda)."""
        thread = threading.Thread(
            target=self.executor.execute,
            args=(etl_name, 'manual'),
            name=f"manual_{etl_name}",
            daemon=True,
        )
        thread.start()
        logger.info(f"Ejecución manual iniciada: {etl_name}")

    def update_etl_schedule(self, etl_name: str, new_schedule: dict) -> bool:
        """Actualiza la programación de un ETL y la persiste en YAML."""
        if 'etls' not in self.config or etl_name not in self.config['etls']:
            return False

        self.config['etls'][etl_name]['schedule'] = new_schedule
        saved = self.save_config()
        if saved:
            # Re-registrar job en scheduler
            self.reload_config()
            return True
        return False

    def reload_config(self):
        """Recarga la configuración YAML y re-registra los jobs."""
        with self._lock:
            logger.info("Recargando configuración...")
            try:
                self.load_config()
                self._add_etl_paths()
                self.executor = ETLExecutor(self.config, self.db)
                self.scheduler.remove_all_jobs()
                self.register_etl_jobs()
                logger.info("Configuración recargada exitosamente")
                return True
            except Exception as e:
                logger.error(f"Error recargando configuración: {e}")
                return False

    def get_schedule_description(self, etl_name: str) -> str:
        """Retorna la descripción del schedule de un ETL."""
        etl_cfg = self.config.get('etls', {}).get(etl_name, {})
        schedule_cfg = etl_cfg.get('schedule', {})
        return self._build_schedule_description(schedule_cfg)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    def start(self):
        """Arranca el ETL Hub completo."""
        banner = """
╔══════════════════════════════════════════════╗
║            ETL Hub - Orquestador             ║
║          Servicio Único de ETLs              ║
╚══════════════════════════════════════════════╝"""
        print(banner)

        # 1. Load config
        self.load_config()
        self._add_etl_paths()

        # 2. Init components
        self._init_database()
        self._init_connection_pool()
        self._init_executor()
        self._init_flask()

        # 3. Register ETL jobs
        self.register_etl_jobs()

        # 4. Start scheduler
        self.scheduler.start()
        logger.info("APScheduler iniciado")

        # 5. Daily cleanup
        self.scheduler.add_job(
            func=self.db.cleanup_old_records,
            trigger=CronTrigger(hour=3, minute=0),
            id='_cleanup_old_records',
            name='Limpieza de registros antiguos',
            args=[30],
            replace_existing=True,
        )

        # 6. Start Flask
        host = self.config.get('server', {}).get('host', '0.0.0.0')
        port = self.config.get('server', {}).get('port', 8080)

        logger.info(f"Dashboard disponible en: http://localhost:{port}")
        print(f"\n  Dashboard: http://localhost:{port}")
        print(f"  Config:    {self.config_path}")
        print(f"  ETLs:      {len(self.config.get('etls', {}))} configurados (Todos desactivados por defecto)")
        print(f"  Grupos:    {len(self.config.get('groups', {}))} definidos\n")

        try:
            self.app.run(host=host, port=port, debug=False, use_reloader=False)
        except KeyboardInterrupt:
            self.stop()

    def stop(self):
        """Detiene el hub limpiamente."""
        logger.info("Deteniendo ETL Hub...")
        if self.scheduler.running:
            self.scheduler.shutdown(wait=False)
        if self.pool:
            self.pool.close_all()
        logger.info("ETL Hub detenido")


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description='ETL Hub - Orquestador Central de ETLs')
    parser.add_argument(
        '--config', '-c',
        default='etl_config.yaml',
        help='Ruta al archivo de configuración YAML (default: etl_config.yaml)',
    )
    parser.add_argument(
        '--port', '-p',
        type=int,
        default=None,
        help='Puerto del dashboard (override del YAML)',
    )
    args = parser.parse_args()

    config_path = args.config
    if not Path(config_path).is_absolute():
        config_path = str(SCRIPT_DIR / config_path)

    try:
        with open(config_path, 'r', encoding='utf-8') as f:
            pre_config = yaml.safe_load(f)
        log_file = pre_config.get('server', {}).get('log_file', 'logs/etl_hub.log')
        if not Path(log_file).is_absolute():
            log_file = str(SCRIPT_DIR / log_file)
    except Exception:
        log_file = str(SCRIPT_DIR / 'logs' / 'etl_hub.log')
    setup_logging(log_file)

    hub = ETLHub(config_path)

    if args.port:
        hub.load_config()
        hub.config.setdefault('server', {})['port'] = args.port

    def signal_handler(sig, frame):
        print("\nDeteniendo ETL Hub...")
        hub.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    hub.start()


if __name__ == '__main__':
    main()
