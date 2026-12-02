"""
ETLHub v2 - Isolated Python Worker Shim
========================================
Ejecuta un único proceso ETL en un proceso de sistema operativo completamente aislado.
Ventajas:
- Sin contención del GIL ni bloqueos entre ETLs simultáneos.
- stdout y stderr 100% independientes (sin contaminación cruzada de logs).
- Sin recargas de módulos compartidos en caliente.
- Terminación limpia garantizada (PID dedicado) sin fugas de memoria o sockets.
"""

import argparse
import importlib
import logging
import os
import sys
import traceback
from datetime import datetime
from pathlib import Path

import yaml


def resolve_params(params: dict) -> list:
    args = []
    if (params or {}).get("date_range") == "auto":
        today = datetime.now()
        year = today.year
        month = today.month - 1
        if month == 0:
            month = 12
            year -= 1
        first_day_prev_month = today.replace(year=year, month=month, day=1)
        args.append(first_day_prev_month.strftime("%Y/%m/%d"))
        args.append(today.strftime("%Y/%m/%d"))
    return args


def setup_paths(config: dict, config_path: Path):
    env_paths = os.environ.get("ETLHUB_PATHS", "")
    if env_paths:
        for p in env_paths.split(os.pathsep):
            if p and os.path.isdir(p) and p not in sys.path:
                sys.path.insert(0, p)

    base_dir = config_path.parent
    parent_dir = base_dir.parent
    for p_str in config.get("etl_paths", []):
        p = Path(p_str)
        candidates = [p] if p.is_absolute() else [base_dir / p, parent_dir / p]
        for cand in candidates:
            resolved = str(cand.resolve())
            if os.path.isdir(resolved) and resolved not in sys.path:
                sys.path.insert(0, resolved)
                break

    parent_str = str(parent_dir.resolve())
    if os.path.isdir(parent_str) and parent_str not in sys.path:
        sys.path.insert(0, parent_str)


def init_optional_pool(config: dict):
    """Inicializa ETLBase._connection_pool si el script hereda de ETLBase."""
    try:
        from connection_pool import ConnectionPool
        from etl_base import ETLBase

        connections = config.get("connections", {})
        ETLBase._connection_pool = ConnectionPool(connections)
    except Exception:
        # No todos los scripts usan ETLBase; es totalmente opcional.
        pass


def invoke_etl(etl_name: str, etl_config: dict):
    module_name = etl_config.get("module")
    class_name = etl_config.get("class")
    method_name = etl_config.get("method", "run")
    params_config = etl_config.get("params", {})

    if not module_name:
        raise ValueError(f"No se especificó 'module' para el ETL '{etl_name}'")

    print(f"[ETLHub v2] PID={os.getpid()} | Importando módulo '{module_name}'...", flush=True)
    module = importlib.import_module(module_name)
    module_file = getattr(module, "__file__", "desconocido")
    args = resolve_params(params_config)

    def _invoke(func, *call_args):
        func_name = getattr(func, "__name__", str(func))
        print(f"[ETLHub v2] Archivo ejecutado: {module_file}", flush=True)
        print(f"[ETLHub v2] Función invocada: {func_name}", flush=True)
        if hasattr(module, "app") and hasattr(getattr(module, "app"), "app_context"):
            with getattr(module, "app").app_context():
                return func(*call_args)
        return func(*call_args)

    if class_name:
        cls = getattr(module, class_name)
        try:
            instance = cls()
            method = getattr(instance, method_name)
        except TypeError:
            method = getattr(cls, method_name)
        return _invoke(method, *args)

    fallback_order = [
        "ejecutar_tareas",
        method_name,
        "ejecutar_ahora",
        "ejecutar_sincronizacion",
        "ejecutar_etl",
        "run_etl",
        "refresh_materialized_view",
    ]
    for fn_name in fallback_order:
        if fn_name and hasattr(module, fn_name):
            return _invoke(getattr(module, fn_name), *args)

    # Script plano ejecutado al importar
    print(f"[ETLHub v2] Módulo '{module_name}' ejecutado a nivel de script.", flush=True)
    return None


def main():
    # Forzar salida UTF-8 sin buffering en Windows
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
        sys.stderr.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
    except Exception:
        pass

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
        handlers=[logging.StreamHandler(sys.stdout)],
    )

    parser = argparse.ArgumentParser(description="ETLHub v2 Isolated Worker")
    parser.add_argument("--config", required=True, help="Ruta al archivo etl_config.yaml")
    parser.add_argument("--etl", required=True, help="Clave del ETL a ejecutar")
    args = parser.parse_args()

    config_path = Path(args.config).resolve()
    if not config_path.exists():
        print(f"[ETLHub v2] ERROR: No existe archivo de configuración: {config_path}", file=sys.stderr, flush=True)
        sys.exit(2)

    with open(config_path, "r", encoding="utf-8") as f:
        config = yaml.safe_load(f) or {}

    etl_config = (config.get("etls") or {}).get(args.etl)
    if not etl_config:
        print(f"[ETLHub v2] ERROR: ETL '{args.etl}' no encontrado en configuración", file=sys.stderr, flush=True)
        sys.exit(3)

    setup_paths(config, config_path)
    init_optional_pool(config)

    try:
        invoke_etl(args.etl, etl_config)
        print(f"[ETLHub v2] ETL '{args.etl}' completado exitosamente.", flush=True)
        sys.exit(0)
    except Exception as exc:
        print(f"[ETLHub v2] ERROR ejecutando '{args.etl}': {exc}", file=sys.stderr, flush=True)
        traceback.print_exc(file=sys.stderr)
        sys.stderr.flush()
        sys.exit(1)


if __name__ == "__main__":
    main()
