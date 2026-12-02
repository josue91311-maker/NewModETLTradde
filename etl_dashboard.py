import datetime
import logging
import traceback
from flask import Blueprint, jsonify, request, render_template_string

logger = logging.getLogger(__name__)

DASHBOARD_HTML = """
<!DOCTYPE html>
<html lang="es">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>ETL Hub Dashboard</title>
    <!-- Bootstrap 5 CSS -->
    <link href="https://cdn.jsdelivr.net/npm/bootstrap@5.3.0/dist/css/bootstrap.min.css" rel="stylesheet">
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap-icons@1.11.0/font/bootstrap-icons.css">
    <!-- SweetAlert2 CSS -->
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/sweetalert2@11/dist/sweetalert2.min.css">
    <style>
        body { background-color: #f4f6f9; font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; }
        .header-bg {
            background: linear-gradient(135deg, #1e3c72 0%, #2a5298 100%);
            color: white;
            padding: 1.8rem 0;
            box-shadow: 0 4px 15px rgba(0,0,0,0.15);
            margin-bottom: 2rem;
            position: relative;
        }
        .header-bg h1 { font-weight: 700; letter-spacing: 0.5px; }
        
        #global-loading-bar {
            position: fixed;
            top: 0;
            left: 0;
            width: 100%;
            height: 4px;
            background: #28a745;
            z-index: 9999;
            display: none;
            animation: progress-indeterminate 1.5s infinite linear;
        }
        @keyframes progress-indeterminate {
            0% { transform: translateX(-100%) scaleX(0.2); }
            50% { transform: translateX(0%) scaleX(0.6); }
            100% { transform: translateX(100%) scaleX(0.2); }
        }

        .stat-card {
            border-radius: 12px;
            border: none;
            box-shadow: 0 4px 6px rgba(0,0,0,0.05);
            transition: transform 0.2s ease-in-out;
            background-color: white;
        }
        .stat-card:hover { transform: translateY(-3px); box-shadow: 0 6px 12px rgba(0,0,0,0.1); }
        .stat-value { font-size: 1.9rem; font-weight: 700; color: #1e3c72; }
        .stat-label { font-size: 0.8rem; color: #6c757d; text-transform: uppercase; font-weight: 600; }
        
        .status-dot { width: 14px; height: 14px; border-radius: 50%; display: inline-block; margin-right: 6px; vertical-align: middle; }
        .status-running { background-color: #28a745; box-shadow: 0 0 10px #28a745; animation: pulse 1.5s infinite; }
        .status-idle, .status-success { background-color: #0d6efd; }
        .status-error { background-color: #dc3545; }
        .status-disabled { background-color: #adb5bd; }
        
        @keyframes pulse {
            0% { box-shadow: 0 0 0 0 rgba(40, 167, 69, 0.7); }
            70% { box-shadow: 0 0 0 10px rgba(40, 167, 69, 0); }
            100% { box-shadow: 0 0 0 0 rgba(40, 167, 69, 0); }
        }
        
        .etl-card { border-radius: 14px; border: 1px solid rgba(0,0,0,0.06); box-shadow: 0 4px 16px rgba(0,0,0,0.04); margin-bottom: 2rem; background: white; padding: 1.5rem; transition: all 0.2s ease; }
        .table { margin-bottom: 0; }
        .table thead th { border-bottom: 2px solid #e2e8f0; color: #475569; font-weight: 700; font-size: 0.8rem; text-transform: uppercase; letter-spacing: 0.5px; }
        .table tbody td { vertical-align: middle; color: #1e293b; border-bottom: 1px solid #f1f5f9; font-size: 0.88rem; }
        .table-hover tbody tr:hover { background-color: #f8fafc; }
        
        .btn-action { padding: 0.3rem 0.65rem; font-size: 0.78rem; border-radius: 7px; font-weight: 600; transition: all 0.15s ease; }
        .btn-action:hover { transform: translateY(-1px); box-shadow: 0 2px 5px rgba(0,0,0,0.1); }
        .history-section { max-height: 480px; overflow-y: auto; }
        .group-header { background: linear-gradient(90deg, #eef2ff 0%, #f8fafc 100%); padding: 10px 16px; border-radius: 9px; margin-top: 15px; margin-bottom: 8px; font-weight: 700; color: #1e3a8a; border-left: 4px solid #3b82f6; font-size: 0.92rem; }
        .py-badge { font-family: 'Consolas', 'Courier New', monospace; font-size: 0.75rem; background-color: #f1f5f9; color: #334155; border: 1px solid #cbd5e1; border-radius: 5px; padding: 2px 6px; display: inline-block; }
        .schedule-badge { font-size: 0.78rem; background-color: #eff6ff; color: #1d4ed8; border: 1px solid #bfdbfe; border-radius: 6px; padding: 3px 8px; font-weight: 500; }
        .log-box { background-color: #0f172a; color: #cbd5e1; font-family: 'Consolas', monospace; font-size: 0.85rem; padding: 16px; border-radius: 10px; max-height: 460px; overflow-y: auto; white-space: pre-wrap; line-height: 1.5; }
        
        .running-row { background-color: #f0fdf4 !important; }
        
        /* Interactive clickable job history badge */
        .job-history-btn { text-decoration: none; border-radius: 6px; padding: 3px 8px; font-size: 0.78rem; font-weight: 600; transition: all 0.2s ease; cursor: pointer; border: 1px solid #e2e8f0; background-color: #f8fafc; color: #0284c7; }
        .job-history-btn:hover { background-color: #0284c7; color: white; border-color: #0284c7; box-shadow: 0 2px 6px rgba(2,132,199,0.25); }
        
        /* Monitor en Vivo Styles */
        .live-timer { font-size: 2.5rem; font-weight: 700; font-family: monospace; color: #1e3c72; }
        .pulse-box { border-radius: 12px; padding: 20px; transition: all 0.3s ease; }
        .pulse-box-running { background-color: #e8f5e9; border: 2px solid #4caf50; }
        .pulse-box-success { background-color: #e8f5e9; border: 2px solid #2e7d32; }
        .pulse-box-error { background-color: #ffebee; border: 2px solid #c62828; }
    </style>
</head>
<body>
    <div id="global-loading-bar"></div>

    <div class="header-bg">
        <div class="container">
            <div class="d-flex justify-content-between align-items-center flex-wrap gap-2">
                <div>
                    <h1 class="mb-1">🔄 ETL Hub</h1>
                    <p class="mb-0 opacity-75">Panel de Orquestación & Monitoreo Centralizado</p>
                </div>
                <div class="d-flex align-items-center gap-2 flex-wrap">
                    <button class="btn btn-light btn-sm text-dark fw-bold" onclick="openGlobalConfigModal()">
                        <i class="bi bi-gear-fill text-primary"></i> Conexión & Puerto
                    </button>
                    <button class="btn btn-outline-light btn-sm" onclick="reloadConfig()">
                        <i class="bi bi-arrow-repeat"></i> Recargar Config
                    </button>
                    <span id="last-updated" class="badge bg-light text-dark">Actualizando...</span>
                </div>
            </div>
        </div>
    </div>

    <div class="container mb-5">
        <!-- Banner Conexión Mongo Actual -->
        <div class="alert alert-info py-2 px-3 d-flex justify-content-between align-items-center mb-4 rounded-3 shadow-sm">
            <div class="small">
                <strong><i class="bi bi-database-check"></i> MongoDB Central:</strong>
                <span id="banner-mongo-uri" class="font-monospace text-dark ms-1">Cargando...</span>
                <span class="badge bg-primary ms-2" id="banner-mongo-db">DB: ...</span>
                <span class="badge bg-secondary ms-1" id="banner-server-port">Puerto: ...</span>
            </div>
            <button class="btn btn-outline-primary btn-sm py-0 px-2" onclick="openGlobalConfigModal()">
                <i class="bi bi-pencil-square"></i> Editar Conexión / Puerto
            </button>
        </div>

        <!-- Stats Row -->
        <div class="row g-3 mb-4">
            <div class="col-md-2 col-sm-6">
                <div class="stat-card p-3 text-center">
                    <div class="stat-value" id="stat-total">0</div>
                    <div class="stat-label">ETLs Totales</div>
                </div>
            </div>
            <div class="col-md-2 col-sm-6">
                <div class="stat-card p-3 text-center">
                    <div class="stat-value text-success" id="stat-active">0</div>
                    <div class="stat-label">Activados</div>
                </div>
            </div>
            <div class="col-md-2 col-sm-6">
                <div class="stat-card p-3 text-center">
                    <div class="stat-value text-primary" id="stat-running">0</div>
                    <div class="stat-label">En Ejecución</div>
                </div>
            </div>
            <div class="col-md-2 col-sm-6">
                <div class="stat-card p-3 text-center">
                    <div class="stat-value text-danger" id="stat-errors">0</div>
                    <div class="stat-label">Errores</div>
                </div>
            </div>
            <div class="col-md-2 col-sm-6">
                <div class="stat-card p-3 text-center">
                    <div class="stat-value text-info" id="stat-executions">0</div>
                    <div class="stat-label">Ejec. Totales</div>
                </div>
            </div>
            <div class="col-md-2 col-sm-6">
                <div class="stat-card p-3 text-center">
                    <div class="stat-value" id="stat-uptime" style="font-size: 1.3rem; margin-top: 0.4rem;">0d 0h 0m</div>
                    <div class="stat-label" style="margin-top: 0.3rem;">Uptime</div>
                </div>
            </div>
        </div>

        <!-- Filters -->
        <div class="mb-4 d-flex align-items-center flex-wrap gap-2" id="group-filters">
            <strong class="me-2 text-muted"><i class="bi bi-funnel"></i> Filtrar Grupo:</strong>
            <button class="btn btn-primary btn-sm rounded-pill" onclick="filterGroup('all')">Todos</button>
        </div>

        <!-- Main ETL Table -->
        <div class="etl-card">
            <div class="d-flex justify-content-between align-items-center mb-3">
                <h4 class="mb-0">📋 Procesos ETL</h4>
                <div class="text-muted small">Todos desactivados por defecto. Activa los que necesites con un clic.</div>
            </div>
            <div class="table-responsive">
                <table class="table table-hover" id="etl-table">
                    <thead>
                        <tr>
                            <th style="width: 4%">Estado</th>
                            <th style="width: 24%">Nombre / Documento .PY</th>
                            <th style="width: 20%">Horario Programado</th>
                            <th style="width: 16%">Última Ejecución</th>
                            <th style="width: 8%">Duración</th>
                            <th style="width: 8%">Logs</th>
                            <th style="width: 20%">Acciones</th>
                        </tr>
                    </thead>
                    <tbody id="etl-body">
                        <tr><td colspan="7" class="text-center py-4 text-muted">Cargando procesos...</td></tr>
                    </tbody>
                </table>
            </div>
        </div>

        <!-- History Section -->
        <div class="etl-card">
            <div class="d-flex justify-content-between align-items-center mb-3 flex-wrap gap-2">
                <div>
                    <h4 class="mb-0 text-dark fw-bold"><i class="bi bi-clock-history text-primary me-1"></i> Historial General de Ejecuciones</h4>
                    <small class="text-muted" id="history-total-info">Mostrando registros...</small>
                </div>
                <div class="d-flex gap-2 flex-wrap align-items-center">
                    <button class="btn btn-sm btn-danger fw-semibold shadow-sm" onclick="purgeAllLogsQuick()">
                        <i class="bi bi-trash3-fill me-1"></i> Borrar Todo el Historial
                    </button>
                    <button class="btn btn-sm btn-outline-danger" onclick="openPurgeModal()">
                        <i class="bi bi-funnel me-1"></i> Purgar por Antigüedad
                    </button>
                    <button class="btn btn-sm btn-outline-secondary" onclick="loadHistory(1)">
                        <i class="bi bi-arrow-clockwise me-1"></i> Actualizar
                    </button>
                </div>
            </div>

            <!-- Filtros de Fecha y Búsqueda -->
            <div class="bg-light p-3 rounded-3 mb-3 border shadow-sm">
                <div class="row g-2 align-items-end">
                    <div class="col-md-3 col-sm-6">
                        <label class="form-label small fw-bold mb-1 text-secondary"><i class="bi bi-calendar-event"></i> Fecha Desde:</label>
                        <input type="date" class="form-control form-control-sm" id="history-start-date" onchange="onHistoryFilterChange()">
                    </div>
                    <div class="col-md-3 col-sm-6">
                        <label class="form-label small fw-bold mb-1 text-secondary"><i class="bi bi-calendar-event-fill"></i> Fecha Hasta:</label>
                        <input type="date" class="form-control form-control-sm" id="history-end-date" onchange="onHistoryFilterChange()">
                    </div>
                    <div class="col-md-6 col-sm-12 d-flex gap-2">
                        <button class="btn btn-sm btn-primary fw-semibold" onclick="setHistoryFilterToday()">
                            <i class="bi bi-clock"></i> Hoy
                        </button>
                        <button class="btn btn-sm btn-outline-secondary" onclick="clearHistoryDateFilter()">
                            <i class="bi bi-calendar3"></i> Todas las Fechas
                        </button>
                        <button class="btn btn-sm btn-success ms-auto fw-semibold" onclick="loadHistory(1)">
                            <i class="bi bi-search me-1"></i> Filtrar
                        </button>
                    </div>
                </div>
            </div>

            <div class="table-responsive history-section rounded-2 border">
                <table class="table table-sm table-hover align-middle">
                    <thead class="table-light">
                        <tr>
                            <th>Fecha y Hora</th>
                            <th>Proceso / Archivo .PY</th>
                            <th>Grupo</th>
                            <th>Resultado</th>
                            <th>Duración</th>
                            <th>Disparador</th>
                            <th class="text-center">Detalle / Log</th>
                        </tr>
                    </thead>
                    <tbody id="history-body">
                        <tr><td colspan="7" class="text-center py-4 text-muted">Sin registros recientes</td></tr>
                    </tbody>
                </table>
            </div>

            <!-- Paginación Top 10 -->
            <div class="d-flex justify-content-between align-items-center mt-3 flex-wrap gap-2 pt-2 border-top">
                <div class="small text-muted fw-semibold" id="history-page-info">Página 1 de 1</div>
                <nav aria-label="Historial paginación">
                    <ul class="pagination pagination-sm mb-0" id="history-pagination">
                        <!-- Botones de paginación generados dinámicamente -->
                    </ul>
                </nav>
            </div>
        </div>
    </div>

    <!-- Modal Historial Dedicado por Job / Proceso -->
    <div class="modal fade" id="jobHistoryModal" tabindex="-1" aria-labelledby="jobHistoryModalLabel" aria-hidden="true">
        <div class="modal-dialog modal-xl modal-dialog-scrollable">
            <div class="modal-content shadow-lg border-0">
                <div class="modal-header bg-dark text-white">
                    <div>
                        <h5 class="modal-title mb-0" id="jobHistoryModalLabel">
                            <i class="bi bi-journal-text text-info me-2"></i>Historial de Ejecuciones del Job
                        </h5>
                        <small class="text-info font-monospace" id="job-history-subtitle">Cargando...</small>
                    </div>
                    <button type="button" class="btn-close btn-close-white" data-bs-dismiss="modal" aria-label="Close"></button>
                </div>
                <div class="modal-body p-4 bg-light">
                    <!-- Filtro por fecha dentro del modal del Job -->
                    <div class="card p-3 mb-3 border-0 shadow-sm">
                        <div class="row g-2 align-items-end">
                            <div class="col-md-3 col-sm-6">
                                <label class="form-label small fw-bold mb-1 text-secondary"><i class="bi bi-calendar-event"></i> Fecha Desde:</label>
                                <input type="date" class="form-control form-control-sm" id="job-modal-start-date" onchange="loadJobHistory(1)">
                            </div>
                            <div class="col-md-3 col-sm-6">
                                <label class="form-label small fw-bold mb-1 text-secondary"><i class="bi bi-calendar-event-fill"></i> Fecha Hasta:</label>
                                <input type="date" class="form-control form-control-sm" id="job-modal-end-date" onchange="loadJobHistory(1)">
                            </div>
                            <div class="col-md-6 col-sm-12 d-flex gap-2">
                                <button class="btn btn-sm btn-primary fw-semibold" onclick="setJobModalFilterToday()">
                                    <i class="bi bi-clock"></i> Hoy
                                </button>
                                <button class="btn btn-sm btn-outline-secondary" onclick="clearJobModalDateFilter()">
                                    <i class="bi bi-calendar3"></i> Todas las Fechas
                                </button>
                                <button class="btn btn-sm btn-danger ms-auto fw-semibold" onclick="purgeJobLogsQuick()">
                                    <i class="bi bi-trash3 me-1"></i> Borrar Logs de este Job
                                </button>
                            </div>
                        </div>
                    </div>

                    <!-- Tabla Top 10 Paginada de este Job -->
                    <div class="card border-0 shadow-sm overflow-hidden">
                        <div class="table-responsive">
                            <table class="table table-hover align-middle mb-0">
                                <thead class="table-dark">
                                    <tr>
                                        <th>Fecha y Hora</th>
                                        <th>Resultado</th>
                                        <th>Duración (s)</th>
                                        <th>Origen</th>
                                        <th>Mensaje / Estado</th>
                                        <th class="text-center">Acción</th>
                                    </tr>
                                </thead>
                                <tbody id="job-history-body">
                                    <tr><td colspan="6" class="text-center py-4 text-muted">Cargando historial del proceso...</td></tr>
                                </tbody>
                            </table>
                        </div>
                    </div>

                    <!-- Paginación Top 10 del Job -->
                    <div class="d-flex justify-content-between align-items-center mt-3 flex-wrap gap-2">
                        <div class="small text-muted fw-semibold" id="job-history-page-info">Página 1 de 1</div>
                        <nav aria-label="Historial paginación">
                            <ul class="pagination pagination-sm mb-0" id="job-history-pagination">
                            </ul>
                        </nav>
                    </div>
                </div>
                <div class="modal-footer bg-white border-top">
                    <button type="button" class="btn btn-secondary" data-bs-dismiss="modal">Cerrar</button>
                </div>
            </div>
        </div>
    </div>

    <!-- Modal Purgar Logs -->
    <div class="modal fade" id="purgeModal" tabindex="-1" aria-labelledby="purgeModalLabel" aria-hidden="true">
        <div class="modal-dialog">
            <div class="modal-content">
                <div class="modal-header bg-danger text-white">
                    <h5 class="modal-title" id="purgeModalLabel"><i class="bi bi-trash3"></i> Limpieza y Purga de Historial de Logs</h5>
                    <button type="button" class="btn-close btn-close-white" data-bs-dismiss="modal" aria-label="Close"></button>
                </div>
                <div class="modal-body">
                    <p class="text-muted">Selecciona el rango de antigüedad de los logs que deseas eliminar para liberar espacio en disco:</p>
                    
                    <div class="list-group mb-3">
                        <label class="list-group-item d-flex gap-2 align-items-center cursor-pointer">
                            <input class="form-check-input flex-shrink-0" type="radio" name="purgeOption" value="7" checked>
                            <span>
                                <strong>Logs de más de 7 días</strong>
                                <small class="d-block text-muted">Conserva la última semana de historial</small>
                            </span>
                        </label>
                        <label class="list-group-item d-flex gap-2 align-items-center cursor-pointer">
                            <input class="form-check-input flex-shrink-0" type="radio" name="purgeOption" value="30">
                            <span>
                                <strong>Logs de más de 1 mes (30 días)</strong>
                                <small class="d-block text-muted">Conserva los últimos 30 días de historial</small>
                            </span>
                        </label>
                        <label class="list-group-item d-flex gap-2 align-items-center cursor-pointer">
                            <input class="form-check-input flex-shrink-0" type="radio" name="purgeOption" value="90">
                            <span>
                                <strong>Logs de más de 3 meses (90 días)</strong>
                                <small class="d-block text-muted">Conserva el último trimestre</small>
                            </span>
                        </label>
                        <label class="list-group-item d-flex gap-2 align-items-center cursor-pointer">
                            <input class="form-check-input flex-shrink-0" type="radio" name="purgeOption" value="365">
                            <span>
                                <strong>Logs de más de 1 año (365 días)</strong>
                                <small class="d-block text-muted">Elimina registros de más de 1 año</small>
                            </span>
                        </label>
                        <label class="list-group-item d-flex gap-2 align-items-center cursor-pointer bg-light">
                            <input class="form-check-input flex-shrink-0 text-danger" type="radio" name="purgeOption" value="0">
                            <span>
                                <strong class="text-danger">Borrar TODO el Historial</strong>
                                <small class="d-block text-muted">Limpieza total de la tabla de ejecuciones</small>
                            </span>
                        </label>
                    </div>
                </div>
                <div class="modal-footer">
                    <button type="button" class="btn btn-secondary" data-bs-dismiss="modal">Cancelar</button>
                    <button type="button" class="btn btn-danger" onclick="executePurge()"><i class="bi bi-trash3-fill"></i> Purgar Ahora</button>
                </div>
            </div>
        </div>
    </div>

    <!-- Modal Monitor en Vivo de Ejecución -->
    <div class="modal fade" id="liveMonitorModal" tabindex="-1" data-bs-backdrop="static" data-bs-keyboard="false" aria-labelledby="liveMonitorModalLabel" aria-hidden="true">
        <div class="modal-dialog modal-lg">
            <div class="modal-content">
                <div class="modal-header bg-primary text-white" id="live-modal-header">
                    <h5 class="modal-title" id="liveMonitorModalLabel"><i class="bi bi-activity"></i> Monitor en Vivo de Ejecución</h5>
                    <button type="button" class="btn-close btn-close-white" data-bs-dismiss="modal" aria-label="Close" id="live-close-x"></button>
                </div>
                <div class="modal-body">
                    <div class="pulse-box pulse-box-running text-center mb-3" id="live-status-card">
                        <div class="d-flex justify-content-between align-items-center mb-2">
                            <span class="badge bg-primary" id="live-group-badge">Grupo</span>
                            <span class="py-badge" id="live-py-badge">script.py</span>
                        </div>
                        <h4 id="live-etl-title" class="fw-bold text-dark mb-1">Nombre Proceso ETL</h4>
                        
                        <div class="my-3">
                            <div class="live-timer" id="live-timer-display">00:00</div>
                            <div id="live-subtext" class="text-muted small">
                                <span class="spinner-border spinner-border-sm text-primary me-1" role="status"></span>
                                Ejecutando consultas SQL y cargando datos a MongoDB...
                            </div>
                        </div>
                        
                        <div class="progress" style="height: 6px;" id="live-progress-bar-container">
                            <div class="progress-bar progress-bar-striped progress-bar-animated bg-success" style="width: 100%"></div>
                        </div>
                    </div>

                    <div class="mb-2 d-flex justify-content-between align-items-center">
                        <strong><i class="bi bi-terminal"></i> Salida / Log de Ejecución:</strong>
                        <span class="text-muted small" id="live-log-status">Capturando salida...</span>
                    </div>
                    <div id="live-log-console" class="log-box" style="max-height: 250px;">Iniciando ejecución...</div>
                </div>
                <div class="modal-footer" id="live-modal-footer">
                    <button type="button" class="btn btn-secondary" data-bs-dismiss="modal" id="live-btn-close">Cerrar Monitor</button>
                </div>
            </div>
        </div>
    </div>

    <!-- Modal Configuración Global (Mongo & Puerto) -->
    <div class="modal fade" id="globalConfigModal" tabindex="-1" aria-labelledby="globalConfigModalLabel" aria-hidden="true">
        <div class="modal-dialog modal-md">
            <div class="modal-content">
                <div class="modal-header bg-dark text-white">
                    <h5 class="modal-title" id="globalConfigModalLabel"><i class="bi bi-sliders"></i> Configuración de MongoDB y Puerto</h5>
                    <button type="button" class="btn-close btn-close-white" data-bs-dismiss="modal" aria-label="Close"></button>
                </div>
                <div class="modal-body">
                    <div class="mb-3">
                        <label class="form-label fw-bold"><i class="bi bi-hdd-network"></i> URI de Conexión MongoDB (A la que apuntarán todos):</label>
                        <input type="text" class="form-control font-monospace" id="cfg-mongo-uri" placeholder="mongodb://192.168.2.49:27020/">
                        <small class="text-muted">Ejemplo: mongodb://192.168.2.49:27020 o mongodb://usuario:clave@servidor:27017</small>
                    </div>

                    <div class="mb-3">
                        <label class="form-label fw-bold"><i class="bi bi-database"></i> Base de Datos MongoDB Principal:</label>
                        <input type="text" class="form-control font-monospace" id="cfg-mongo-db" placeholder="tradde-mixtos">
                        <small class="text-muted">Ejemplo: tradde-mixtos, tradde-nestle, etc.</small>
                    </div>

                    <hr>

                    <div class="mb-3">
                        <label class="form-label fw-bold"><i class="bi bi-broadcast-pin"></i> Puerto Web de Publicación:</label>
                        <input type="number" class="form-control" id="cfg-server-port" min="1024" max="65535" placeholder="8080">
                        <small class="text-muted">Puerto en el que se publica este Dashboard (Ej: 8080, 9090, 7090, 5000). Requiere reiniciar si se cambia el puerto.</small>
                    </div>
                </div>
                <div class="modal-footer">
                    <button type="button" class="btn btn-secondary" data-bs-dismiss="modal">Cancelar</button>
                    <button type="button" class="btn btn-success" onclick="saveGlobalConfig()"><i class="bi bi-save"></i> Guardar Configuración</button>
                </div>
            </div>
        </div>
    </div>

    <!-- Modal Editar Horario -->
    <div class="modal fade" id="scheduleModal" tabindex="-1" aria-labelledby="scheduleModalLabel" aria-hidden="true">
        <div class="modal-dialog">
            <div class="modal-content">
                <div class="modal-header bg-primary text-white">
                    <h5 class="modal-title" id="scheduleModalLabel"><i class="bi bi-clock-history"></i> Modificar Horario de Ejecución</h5>
                    <button type="button" class="btn-close btn-close-white" data-bs-dismiss="modal" aria-label="Close"></button>
                </div>
                <div class="modal-body">
                    <input type="hidden" id="edit-etl-name">
                    <div class="mb-3">
                        <label class="form-label font-weight-bold">Proceso ETL:</label>
                        <div id="edit-display-name" class="fw-bold text-primary"></div>
                    </div>
                    
                    <div class="mb-3">
                        <label class="form-label font-weight-bold">Tipo de Programación:</label>
                        <select class="form-select" id="schedule-type" onchange="onScheduleTypeChange()">
                            <option value="interval">Intervalo de Minutos (con Rango Horario)</option>
                            <option value="fixed_times">Horas Fijas en el Día</option>
                            <option value="cron">Expresión Cron (Diario, Semanal, etc.)</option>
                        </select>
                    </div>

                    <!-- Tipo Intervalo -->
                    <div id="section-interval" class="schedule-section">
                        <div class="mb-3">
                            <label class="form-label">Ejecutar cada (minutos):</label>
                            <input type="number" class="form-control" id="sched-minutes" min="1" max="1440" value="5">
                        </div>
                        <div class="row">
                            <div class="col-6">
                                <label class="form-label">Hora Inicio:</label>
                                <input type="time" class="form-control" id="sched-start-time" value="05:00">
                            </div>
                            <div class="col-6">
                                <label class="form-label">Hora Fin:</label>
                                <input type="time" class="form-control" id="sched-end-time" value="21:00">
                            </div>
                        </div>
                    </div>

                    <!-- Tipo Horas Fijas -->
                    <div id="section-fixed" class="schedule-section" style="display:none;">
                        <div class="mb-3">
                            <label class="form-label">Horas fijas (separadas por comas en formato HH:MM):</label>
                            <input type="text" class="form-control" id="sched-fixed-times" placeholder="05:20, 08:20, 12:20, 15:15, 18:15">
                            <small class="text-muted">Ejemplo: 05:20, 08:20, 12:20, 15:15, 18:15</small>
                        </div>
                    </div>

                    <!-- Tipo Cron -->
                    <div id="section-cron" class="schedule-section" style="display:none;">
                        <div class="mb-3">
                            <label class="form-label">Expresión Cron (Minuto Hora Día Mes DíaSemana):</label>
                            <input type="text" class="form-control" id="sched-cron-expr" placeholder="30 4 * * *">
                            <small class="text-muted">Ejemplo: '30 4 * * *' = 4:30 AM todos los días</small>
                        </div>
                    </div>
                </div>
                <div class="modal-footer">
                    <button type="button" class="btn btn-secondary" data-bs-dismiss="modal">Cancelar</button>
                    <button type="button" class="btn btn-primary" onclick="saveSchedule()"><i class="bi bi-check-circle"></i> Guardar Cambios</button>
                </div>
            </div>
        </div>
    </div>

    <!-- Modal Ver Logs / Detalles -->
    <div class="modal fade" id="logModal" tabindex="-1" aria-labelledby="logModalLabel" aria-hidden="true">
        <div class="modal-dialog modal-lg">
            <div class="modal-content">
                <div class="modal-header bg-dark text-white">
                    <h5 class="modal-title" id="logModalLabel"><i class="bi bi-terminal"></i> Registro de Ejecución / Logs</h5>
                    <button type="button" class="btn-close btn-close-white" data-bs-dismiss="modal" aria-label="Close"></button>
                </div>
                <div class="modal-body">
                    <div class="mb-2 d-flex justify-content-between">
                        <strong id="log-etl-title"></strong>
                        <span id="log-execution-time" class="text-muted"></span>
                    </div>
                    <div id="log-content-box" class="log-box">Sin información de logs disponible.</div>
                </div>
                <div class="modal-footer">
                    <button type="button" class="btn btn-secondary" data-bs-dismiss="modal">Cerrar</button>
                </div>
            </div>
        </div>
    </div>

    <!-- Bootstrap JS -->
    <script src="https://cdn.jsdelivr.net/npm/bootstrap@5.3.0/dist/js/bootstrap.bundle.min.js"></script>
    <!-- SweetAlert2 JS -->
    <script src="https://cdn.jsdelivr.net/npm/sweetalert2@11"></script>
    
    <!-- Application Logic -->
    <script>
        let currentFilter = 'all';
        let knownGroups = new Set();
        let globalEtlsData = {};
        let globalGroupsData = {};
        let scheduleModalObj = null;
        let logModalObj = null;
        let globalConfigModalObj = null;
        let liveMonitorModalObj = null;
        let purgeModalObj = null;
        let jobHistoryModalObj = null;
        
        // State variables for Job History Modal
        let jobHistoryCurrentEtl = null;
        let jobHistoryCurrentPage = 1;
        const jobHistoryPageSize = 10;
        let jobHistoryTotalRecords = 0;
        
        let liveMonitorTimer = null;
        let liveStartTime = null;
        let monitoredEtlName = null;
        let liveMonitorCompleted = false;  // flag to prevent double-completion
        let liveCompletionPoller = null;   // fast poller for history-based completion detection
        let baselineHistoryId = null;      // history ID captured before execution starts
        
        const Toast = Swal.mixin({
            toast: true,
            position: 'top-end',
            showConfirmButton: false,
            timer: 4500,
            timerProgressBar: true
        });
        
        document.addEventListener('DOMContentLoaded', () => {
            scheduleModalObj = new bootstrap.Modal(document.getElementById('scheduleModal'));
            logModalObj = new bootstrap.Modal(document.getElementById('logModal'));
            globalConfigModalObj = new bootstrap.Modal(document.getElementById('globalConfigModal'));
            liveMonitorModalObj = new bootstrap.Modal(document.getElementById('liveMonitorModal'));
            purgeModalObj = new bootstrap.Modal(document.getElementById('purgeModal'));
            jobHistoryModalObj = new bootstrap.Modal(document.getElementById('jobHistoryModal'));
            
            // Cleanup monitor state when modal is closed
            document.getElementById('liveMonitorModal').addEventListener('hidden.bs.modal', () => {
                stopLiveMonitorPolling();
                monitoredEtlName = null;
            });
        });
        
        function stopLiveMonitorPolling() {
            if (liveMonitorTimer) { clearInterval(liveMonitorTimer); liveMonitorTimer = null; }
            if (liveCompletionPoller) { clearInterval(liveCompletionPoller); liveCompletionPoller = null; }
        }
        
        function formatDatetime(dtString) {
            if (!dtString) return '-';
            try {
                const dt = new Date(dtString);
                if (isNaN(dt.getTime())) return dtString;
                const d = String(dt.getDate()).padStart(2, '0');
                const m = String(dt.getMonth() + 1).padStart(2, '0');
                const y = dt.getFullYear();
                const hh = String(dt.getHours()).padStart(2, '0');
                const mm = String(dt.getMinutes()).padStart(2, '0');
                const ss = String(dt.getSeconds()).padStart(2, '0');
                return `${d}/${m}/${y} ${hh}:${mm}:${ss}`;
            } catch (e) {
                return dtString;
            }
        }
        
        function getStatusClass(etl) {
            if (etl.is_running) return 'status-running';
            if (!etl.enabled) return 'status-disabled';
            if (etl.last_status === 'error' || etl.last_status === 'failed') return 'status-error';
            if (etl.last_status === 'success') return 'status-success';
            return 'status-idle';
        }
        
        function getResultBadge(etl) {
            if (etl.is_running) {
                return '<span class="badge bg-warning text-dark"><span class="spinner-border spinner-border-sm me-1" role="status"></span>Ejecutando</span>';
            }
            if (etl.last_status === 'error') {
                return `<button class="btn btn-outline-danger btn-sm py-0 px-1" onclick="showErrorModal('${etl.name}')" title="Ver error"><i class="bi bi-x-circle-fill"></i> Error</button>`;
            }
            if (etl.last_status === 'success') return '<span class="badge bg-success"><i class="bi bi-check-circle"></i> Éxito</span>';
            return '<span class="badge bg-secondary">Sin ejecutar</span>';
        }

        async function fetchStatus() {
            try {
                const response = await fetch('/api/status');
                const data = await response.json();
                
                globalEtlsData = data.etls || {};
                globalGroupsData = data.groups || {};
                
                document.getElementById('stat-total').textContent = data.stats.total_etls;
                document.getElementById('stat-active').textContent = data.stats.enabled_etls;
                document.getElementById('stat-running').textContent = data.stats.running_now;
                document.getElementById('stat-errors').textContent = data.stats.errors_today;
                document.getElementById('stat-executions').textContent = data.stats.total_executions;
                document.getElementById('stat-uptime').textContent = data.stats.uptime;
                
                document.getElementById('global-loading-bar').style.display = (data.stats.running_now > 0) ? 'block' : 'none';
                
                if (data.system) {
                    document.getElementById('banner-mongo-uri').textContent = data.system.mongo_uri || 'mongodb://192.168.2.49:27020';
                    document.getElementById('banner-mongo-db').textContent = 'DB: ' + (data.system.mongo_database || 'tradde-mixtos');
                    document.getElementById('banner-server-port').textContent = 'Puerto: ' + (data.system.server_port || '8080');
                }
                
                document.getElementById('last-updated').textContent = 'Actualizado: ' + new Date().toLocaleTimeString('es-PE');
                
                const groupsContainer = document.getElementById('group-filters');
                Object.keys(globalGroupsData).forEach(g => {
                    if (!knownGroups.has(g)) {
                        knownGroups.add(g);
                        const btn = document.createElement('button');
                        btn.className = 'btn btn-outline-primary btn-sm rounded-pill';
                        btn.textContent = globalGroupsData[g].display_name || g;
                        btn.onclick = () => filterGroup(g);
                        groupsContainer.appendChild(btn);
                    }
                });
                
                renderETLs();
            } catch (error) {
                console.error("Error fetching status:", error);
            }
        }
        
        function renderETLs() {
            const tbody = document.getElementById('etl-body');
            tbody.innerHTML = '';
            
            const grouped = {};
            Object.entries(globalEtlsData).forEach(([name, info]) => {
                const g = info.group || 'default';
                if (!grouped[g]) grouped[g] = [];
                grouped[g].push({name, ...info});
            });
            
            let hasVisible = false;
            Object.keys(grouped).sort().forEach(groupName => {
                if (currentFilter !== 'all' && currentFilter !== groupName) return;
                hasVisible = true;
                
                const groupDisplay = globalGroupsData[groupName]?.display_name || groupName;
                
                const trHeader = document.createElement('tr');
                trHeader.innerHTML = `
                    <td colspan="7" class="p-0">
                        <div class="group-header">📁 Grupo: ${groupDisplay}</div>
                    </td>
                `;
                tbody.appendChild(trHeader);
                
                grouped[groupName].forEach(etl => {
                    const tr = document.createElement('tr');
                    if (etl.is_running) {
                        tr.classList.add('running-row');
                    } else if (!etl.enabled) {
                        tr.classList.add('opacity-75');
                    }
                    
                    const statusClass = getStatusClass(etl);
                    const runBtnText = etl.is_running ? '<span class="spinner-border spinner-border-sm me-1"></span>Ver Monitor' : '▶ Ejecutar';
                    const runBtnClass = etl.is_running ? 'btn-primary' : 'btn-success';
                    const toggleBtnText = etl.enabled ? '<i class="bi bi-pause-fill"></i> Desactivar' : '<i class="bi bi-play-fill"></i> Activar';
                    const toggleBtnClass = etl.enabled ? 'btn-outline-warning' : 'btn-outline-success';
                    const resultBadge = getResultBadge(etl);
                    const pyFileName = etl.py_file || `${etl.name}.py`;
                    const logChecked = etl.save_logs !== false ? 'checked' : '';
                    
                    tr.innerHTML = `
                        <td class="text-center">
                            <span class="status-dot ${statusClass}" title="${etl.is_running ? 'En ejecución' : (etl.enabled ? 'Activo' : 'Desactivado')}"></span>
                        </td>
                        <td>
                            <strong>${etl.display_name || etl.name}</strong><br>
                            <span class="py-badge"><i class="bi bi-filetype-py"></i> ${pyFileName}</span>
                        </td>
                        <td>
                            <span class="schedule-badge">${etl.schedule_desc || 'Manual'}</span>
                            <button class="btn btn-link btn-sm p-0 ms-1 text-primary" onclick="openScheduleModal('${etl.name}')" title="Modificar Horario">
                                <i class="bi bi-pencil-square"></i>
                            </button>
                        </td>
                        <td>
                            <div class="fw-semibold">${formatDatetime(etl.last_run)}</div>
                            <div class="d-flex align-items-center gap-1 mt-1 flex-wrap">
                                ${resultBadge}
                                <button class="job-history-btn" onclick="openJobHistoryModal('${etl.name}')" title="Ver historial detallado de este proceso">
                                    <i class="bi bi-clock-history"></i> Historial (${etl.total_runs || 0})
                                </button>
                            </div>
                        </td>
                        <td>${etl.last_duration ? etl.last_duration.toFixed(1) + 's' : '-'}</td>
                        <td class="text-center">
                            <div class="form-check form-switch d-inline-block">
                                <input class="form-check-input" type="checkbox" role="switch" id="log-switch-${etl.name}" ${logChecked} onchange="toggleSaveLogs('${etl.name}', this.checked)" title="Guardar Logs">
                            </div>
                        </td>
                        <td>
                            <button class="btn ${runBtnClass} btn-action me-1" onclick="handleRunClick('${etl.name}')">
                                ${runBtnText}
                            </button>
                            <button class="btn ${toggleBtnClass} btn-action me-1" onclick="toggleETL('${etl.name}')">
                                ${toggleBtnText}
                            </button>
                            <button class="btn btn-outline-dark btn-action" onclick="openScheduleModal('${etl.name}')" title="Editar Horario">
                                <i class="bi bi-clock"></i> Horario
                            </button>
                        </td>
                    `;
                    tbody.appendChild(tr);
                });
            });
            
            if (!hasVisible) {
                tbody.innerHTML = '<tr><td colspan="7" class="text-center py-4 text-muted">No se encontraron ETLs para el filtro seleccionado</td></tr>';
            }
        }
        
        let historyCurrentPage = 1;
        const historyPageSize = 10;
        let historyTotalRecords = 0;

        function getTodayDateString() {
            const now = new Date();
            const year = now.getFullYear();
            const month = String(now.getMonth() + 1).padStart(2, '0');
            const day = String(now.getDate()).padStart(2, '0');
            return `${year}-${month}-${day}`;
        }

        function setHistoryFilterToday() {
            const todayStr = getTodayDateString();
            document.getElementById('history-start-date').value = todayStr;
            document.getElementById('history-end-date').value = todayStr;
            loadHistory(1);
        }

        function clearHistoryDateFilter() {
            document.getElementById('history-start-date').value = '';
            document.getElementById('history-end-date').value = '';
            loadHistory(1);
        }

        function onHistoryFilterChange() {
            loadHistory(1);
        }

        async function loadHistory(page = 1) {
            historyCurrentPage = page;
            const startDate = document.getElementById('history-start-date')?.value || '';
            const endDate = document.getElementById('history-end-date')?.value || '';
            
            let url = `/api/history?limit=${historyPageSize}&page=${historyCurrentPage}`;
            if (startDate) url += `&start_date=${encodeURIComponent(startDate)}`;
            if (endDate) url += `&end_date=${encodeURIComponent(endDate)}`;

            try {
                const response = await fetch(url);
                const data = await response.json();
                
                const records = Array.isArray(data) ? data : (data.records || []);
                historyTotalRecords = (data && typeof data.total === 'number') ? data.total : records.length;
                
                const tbody = document.getElementById('history-body');
                tbody.innerHTML = '';
                
                const totalInfo = document.getElementById('history-total-info');
                if (totalInfo) {
                    const filterNote = (startDate || endDate) ? ` (Filtro: ${startDate || '...'} a ${endDate || '...'})` : '';
                    totalInfo.textContent = `Total ejecuciones: ${historyTotalRecords}${filterNote}`;
                }
                
                if (records.length === 0) {
                    tbody.innerHTML = '<tr><td colspan="7" class="text-center py-4 text-muted">No se encontraron ejecuciones para el filtro seleccionado</td></tr>';
                    renderHistoryPagination(0);
                    return;
                }
                
                records.forEach(row => {
                    const tr = document.createElement('tr');
                    const isSuccess = row.status === 'success';
                    const isRunning = row.status === 'running';
                    const badgeClass = isSuccess ? 'bg-success' : (isRunning ? 'bg-warning text-dark' : 'bg-danger');
                    const statusText = isSuccess ? '<i class="bi bi-check-circle me-1"></i>Éxito' : (isRunning ? '<span class="spinner-border spinner-border-sm me-1"></span>Ejecutando' : '<i class="bi bi-x-circle me-1"></i>Error');
                    const pyDoc = row.py_file ? `<span class="py-badge">${row.py_file}</span>` : '';
                    
                    tr.innerHTML = `
                        <td><small class="fw-bold">${formatDatetime(row.started_at)}</small></td>
                        <td>
                            <strong>${row.display_name || row.etl_name}</strong><br>
                            ${pyDoc}
                        </td>
                        <td><small class="text-muted">${row.group_name || '-'}</small></td>
                        <td><span class="badge ${badgeClass}">${statusText}</span></td>
                        <td><small>${row.duration_seconds ? row.duration_seconds.toFixed(2) : '-'}</small></td>
                        <td><small class="badge bg-secondary">${row.triggered_by || 'schedule'}</small></td>
                        <td>
                            <button class="btn btn-outline-secondary btn-sm py-0 px-2" onclick="showHistoryDetail(${row.id})">
                                <i class="bi bi-card-text"></i> Ver Log
                            </button>
                        </td>
                    `;
                    tbody.appendChild(tr);
                });

                renderHistoryPagination(historyTotalRecords);
            } catch (error) {
                console.error("Error fetching history:", error);
            }
        }

        function renderHistoryPagination(totalRecords) {
            const totalPages = Math.max(1, Math.ceil(totalRecords / historyPageSize));
            const pageInfo = document.getElementById('history-page-info');
            if (pageInfo) {
                const startItem = totalRecords === 0 ? 0 : (historyCurrentPage - 1) * historyPageSize + 1;
                const endItem = Math.min(totalRecords, historyCurrentPage * historyPageSize);
                pageInfo.textContent = `Mostrando ${startItem}-${endItem} de ${totalRecords} | Página ${historyCurrentPage} de ${totalPages}`;
            }

            const paginationUl = document.getElementById('history-pagination');
            if (!paginationUl) return;
            paginationUl.innerHTML = '';

            if (totalPages <= 1) return;

            // Botón Anterior
            const prevLi = document.createElement('li');
            prevLi.className = `page-item ${historyCurrentPage === 1 ? 'disabled' : ''}`;
            prevLi.innerHTML = `<button class="page-link" onclick="loadHistory(${historyCurrentPage - 1})">« Ant</button>`;
            paginationUl.appendChild(prevLi);

            // Rango de páginas a mostrar (máximo 5 botones)
            let startPage = Math.max(1, historyCurrentPage - 2);
            let endPage = Math.min(totalPages, startPage + 4);
            if (endPage - startPage < 4) {
                startPage = Math.max(1, endPage - 4);
            }

            for (let i = startPage; i <= endPage; i++) {
                const li = document.createElement('li');
                li.className = `page-item ${i === historyCurrentPage ? 'active' : ''}`;
                li.innerHTML = `<button class="page-link" onclick="loadHistory(${i})">${i}</button>`;
                paginationUl.appendChild(li);
            }

            // Botón Siguiente
            const nextLi = document.createElement('li');
            nextLi.className = `page-item ${historyCurrentPage === totalPages ? 'disabled' : ''}`;
            nextLi.innerHTML = `<button class="page-link" onclick="loadHistory(${historyCurrentPage + 1})">Sig »</button>`;
            paginationUl.appendChild(nextLi);
        }
        
        function filterGroup(group) {
            currentFilter = group;
            const buttons = document.getElementById('group-filters').querySelectorAll('button');
            buttons.forEach(b => {
                if (b.textContent === 'Todos' && group === 'all' || 
                    (globalGroupsData[group] && b.textContent === (globalGroupsData[group].display_name || group)) ||
                    b.textContent === group) {
                    b.classList.remove('btn-outline-primary');
                    b.classList.add('btn-primary');
                } else {
                    b.classList.remove('btn-primary');
                    b.classList.add('btn-outline-primary');
                }
            });
            renderETLs();
        }
        
        function handleRunClick(name) {
            const etl = globalEtlsData[name] || {};
            if (etl.is_running) {
                openLiveMonitorModal(name, false);
            } else {
                executeETLWithMonitor(name);
            }
        }
        
        async function executeETLWithMonitor(name) {
            const etl = globalEtlsData[name] || {};
            const displayName = etl.display_name || name;
            
            const result = await Swal.fire({
                title: '¿Ejecutar proceso?',
                html: `Se abrirá la pantalla en vivo para monitorear la ejecución de:<br><strong>${displayName}</strong> (${etl.py_file || name})`,
                icon: 'question',
                showCancelButton: true,
                confirmButtonColor: '#28a745',
                cancelButtonColor: '#6c757d',
                confirmButtonText: '<i class="bi bi-play-fill"></i> Iniciar Ahora',
                cancelButtonText: 'Cancelar'
            });
            
            if (!result.isConfirmed) return;
            
            // 1) Capture baseline: get the latest history entry ID BEFORE execution
            try {
                const baseRes = await fetch(`/api/history?etl_name=${name}&limit=1`);
                const baseData = await baseRes.json();
                const records = Array.isArray(baseData) ? baseData : (baseData.records || []);
                baselineHistoryId = (records && records.length > 0) ? records[0].id : 0;
            } catch(e) {
                baselineHistoryId = 0;
            }
            
            // 2) Open the monitor modal
            openLiveMonitorModal(name, true);
            
            // 3) Trigger the ETL execution
            try {
                await fetch(`/api/execute/${name}`, { method: 'POST' });
            } catch(e) { 
                console.error(e);
            }
            
            // 4) Start fast completion poller (every 500ms) — checks history for new entries
            startCompletionPoller(name);
        }
        
        function startCompletionPoller(etlName) {
            if (liveCompletionPoller) clearInterval(liveCompletionPoller);
            
            liveCompletionPoller = setInterval(async () => {
                if (liveMonitorCompleted) {
                    clearInterval(liveCompletionPoller);
                    liveCompletionPoller = null;
                    return;
                }
                try {
                    const res = await fetch(`/api/history?etl_name=${etlName}&limit=1`);
                    const data = await res.json();
                    const records = Array.isArray(data) ? data : (data.records || []);
                    if (records && records.length > 0) {
                        const latest = records[0];
                        // Check if this is a NEW entry (created after we triggered execution)
                        // and it's not still running
                        if (latest.id > baselineHistoryId && latest.status !== 'running') {
                            // ETL completed! Finalize the monitor.
                            finalizeLiveMonitor(latest);
                        }
                    }
                } catch(e) {
                    console.error('Completion poller error:', e);
                }
            }, 500);
        }
        
        function finalizeLiveMonitor(historyEntry) {
            if (liveMonitorCompleted) return;  // prevent double
            liveMonitorCompleted = true;
            
            // Stop all polling
            stopLiveMonitorPolling();
            
            // Calculate actual elapsed time
            const elapsed = liveStartTime ? Math.floor((new Date() - liveStartTime) / 1000) : 0;
            const mm = String(Math.floor(elapsed / 60)).padStart(2, '0');
            const ss = String(elapsed % 60).padStart(2, '0');
            document.getElementById('live-timer-display').textContent = `${mm}:${ss}`;
            
            const card = document.getElementById('live-status-card');
            const header = document.getElementById('live-modal-header');
            document.getElementById('live-progress-bar-container').style.display = 'none';
            
            const durationText = historyEntry.duration_seconds ? historyEntry.duration_seconds.toFixed(2) + 's' : (elapsed + 's');
            
            if (historyEntry.status === 'success') {
                card.className = 'pulse-box pulse-box-success text-center mb-3';
                header.className = 'modal-header bg-success text-white';
                document.getElementById('live-subtext').innerHTML = `<h5 class="text-success fw-bold mb-1"><i class="bi bi-check-circle-fill"></i> ¡PROCESO COMPLETADO EXITOSAMENTE!</h5><span class="text-muted">Duración: ${durationText}</span>`;
                document.getElementById('live-log-status').textContent = 'Completado con éxito';
            } else {
                card.className = 'pulse-box pulse-box-error text-center mb-3';
                header.className = 'modal-header bg-danger text-white';
                const errMsg = historyEntry.error_message || 'Fallo desconocido';
                document.getElementById('live-subtext').innerHTML = `<h5 class="text-danger fw-bold mb-1"><i class="bi bi-x-circle-fill"></i> ERROR EN LA EJECUCIÓN</h5><div class="text-danger small">${errMsg}</div><span class="text-muted">Duración: ${durationText}</span>`;
                document.getElementById('live-log-status').textContent = 'Error detectado';
            }
            
            // Show log from the history entry itself
            let logText = historyEntry.execution_log || '';
            if (historyEntry.error_message) {
                logText += '\\n--- ERROR REGISTRADO ---\\n' + historyEntry.error_message;
            }
            if (!logText.trim()) {
                // Try fetching the full detail
                loadLatestLogForEtl(monitoredEtlName);
            } else {
                document.getElementById('live-log-console').textContent = logText;
            }
            
            // Refresh main dashboard data
            fetchStatus();
            loadHistory(historyCurrentPage);
        }
        
        function openLiveMonitorModal(etlName, isNew) {
            const etl = globalEtlsData[etlName] || {};
            monitoredEtlName = etlName;
            liveMonitorCompleted = false;
            
            document.getElementById('live-etl-title').textContent = etl.display_name || etlName;
            document.getElementById('live-py-badge').textContent = etl.py_file || `${etlName}.py`;
            document.getElementById('live-group-badge').textContent = etl.group || 'default';
            
            // Reset modal card to running state
            const card = document.getElementById('live-status-card');
            card.className = 'pulse-box pulse-box-running text-center mb-3';
            document.getElementById('live-modal-header').className = 'modal-header bg-primary text-white';
            document.getElementById('live-subtext').innerHTML = '<span class="spinner-border spinner-border-sm text-primary me-1" role="status"></span>Ejecutando consultas SQL y cargando datos a MongoDB...';
            document.getElementById('live-progress-bar-container').style.display = 'block';
            document.getElementById('live-log-status').textContent = 'Ejecución en curso...';
            document.getElementById('live-log-console').textContent = 'Iniciando conexión y procesamiento...\\nEsperando finalización de carga...';
            
            if (isNew || !liveStartTime) {
                liveStartTime = new Date();
            }
            
            // Timer display (ticks every second)
            if (liveMonitorTimer) clearInterval(liveMonitorTimer);
            liveMonitorTimer = setInterval(() => {
                if (liveStartTime && !liveMonitorCompleted) {
                    const elapsed = Math.floor((new Date() - liveStartTime) / 1000);
                    const mm = String(Math.floor(elapsed / 60)).padStart(2, '0');
                    const ss = String(elapsed % 60).padStart(2, '0');
                    document.getElementById('live-timer-display').textContent = `${mm}:${ss}`;
                }
            }, 1000);
            
            liveMonitorModalObj.show();
        }
        
        async function loadLatestLogForEtl(etlName) {
            try {
                const res = await fetch(`/api/history?etl_name=${etlName}&limit=1`);
                const data = await res.json();
                const records = Array.isArray(data) ? data : (data.records || []);
                if (records && records.length > 0) {
                    const latest = records[0];
                    // Try fetching full detail with execution_log
                    try {
                        const detailRes = await fetch(`/api/history_detail/${latest.id}`);
                        const detail = await detailRes.json();
                        let logText = detail.execution_log || '';
                        if (detail.error_message) {
                            logText += '\\n--- ERROR REGISTRADO ---\\n' + detail.error_message;
                        }
                        if (!logText.trim()) {
                            logText = 'No hay salida de log capturada (la opción de guardar logs estaba desactivada o no generó texto).';
                        }
                        document.getElementById('live-log-console').textContent = logText;
                    } catch(e2) {
                        document.getElementById('live-log-console').textContent = 'No se pudo obtener el log detallado.';
                    }
                }
            } catch(e) { console.error(e); }
        }

        function openPurgeModal() {
            purgeModalObj.show();
        }
        
        async function executePurge() {
            const selected = document.querySelector('input[name="purgeOption"]:checked');
            if (!selected) return;
            const days = parseInt(selected.value, 10);
            
            const promptText = days === 0 
                ? '¿Estás seguro de eliminar TODO el historial de logs?' 
                : `¿Estás seguro de eliminar los logs de más de ${days} días?`;
                
            const result = await Swal.fire({
                title: 'Confirmar Purga de Logs',
                text: promptText,
                icon: 'warning',
                showCancelButton: true,
                confirmButtonColor: '#d33',
                cancelButtonColor: '#6c757d',
                confirmButtonText: 'Sí, eliminar',
                cancelButtonText: 'Cancelar'
            });
            
            if (!result.isConfirmed) return;
            
            try {
                const res = await fetch('/api/purge_logs', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ days: days })
                });
                const data = await res.json();
                if (res.ok) {
                    purgeModalObj.hide();
                    Swal.fire({
                        icon: 'success',
                        title: 'Purga Completada',
                        text: `Se eliminaron ${data.deleted_records} registros de ejecuciones y se compactó la base de datos.`
                    });
                    loadHistory();
                    fetchStatus();
                } else {
                    Swal.fire({ icon: 'error', title: 'Error', text: data.error || 'No se pudo purgar los logs' });
                }
            } catch(e) {
                console.error(e);
                Swal.fire({ icon: 'error', title: 'Error de conexión' });
            }
        }
        
        async function toggleETL(name) {
            try {
                const res = await fetch(`/api/toggle/${name}`, { method: 'POST' });
                if (res.ok) {
                    const data = await res.json();
                    const stateText = data.enabled ? 'Activado' : 'Desactivado';
                    Toast.fire({
                        icon: data.enabled ? 'success' : 'warning',
                        title: `${name} ${stateText}`
                    });
                    fetchStatus();
                }
            } catch(e) { console.error(e); }
        }

        async function toggleSaveLogs(name, enabled) {
            try {
                await fetch(`/api/toggle_logs/${name}`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ save_logs: enabled })
                });
                Toast.fire({
                    icon: 'info',
                    title: `Logs ${enabled ? 'Habilitados' : 'Deshabilitados'} para ${name}`
                });
            } catch(e) { console.error(e); }
        }
        
        function openScheduleModal(etlName) {
            const etl = globalEtlsData[etlName];
            if (!etl) return;
            
            document.getElementById('edit-etl-name').value = etlName;
            document.getElementById('edit-display-name').textContent = `${etl.display_name} (${etl.py_file || etlName})`;
            
            const schedule = etl.schedule_config || {};
            const stype = schedule.type || 'interval';
            document.getElementById('schedule-type').value = stype;
            
            if (stype === 'interval') {
                document.getElementById('sched-minutes').value = schedule.every_minutes || 5;
                if (schedule.active_hours && schedule.active_hours.length === 2) {
                    document.getElementById('sched-start-time').value = schedule.active_hours[0];
                    document.getElementById('sched-end-time').value = schedule.active_hours[1];
                }
            } else if (stype === 'fixed_times') {
                document.getElementById('sched-fixed-times').value = (schedule.times || []).join(', ');
            } else if (stype === 'cron') {
                document.getElementById('sched-cron-expr').value = schedule.expression || '0 * * * *';
            }
            
            onScheduleTypeChange();
            scheduleModalObj.show();
        }
        
        function onScheduleTypeChange() {
            const stype = document.getElementById('schedule-type').value;
            document.getElementById('section-interval').style.display = stype === 'interval' ? 'block' : 'none';
            document.getElementById('section-fixed').style.display = stype === 'fixed_times' ? 'block' : 'none';
            document.getElementById('section-cron').style.display = stype === 'cron' ? 'block' : 'none';
        }
        
        async function saveSchedule() {
            const etlName = document.getElementById('edit-etl-name').value;
            const stype = document.getElementById('schedule-type').value;
            
            let payload = { type: stype };
            if (stype === 'interval') {
                payload.every_minutes = parseInt(document.getElementById('sched-minutes').value, 10) || 5;
                payload.active_hours = [
                    document.getElementById('sched-start-time').value || '05:00',
                    document.getElementById('sched-end-time').value || '21:00'
                ];
            } else if (stype === 'fixed_times') {
                const timesStr = document.getElementById('sched-fixed-times').value;
                payload.times = timesStr.split(',').map(t => t.trim()).filter(t => t.length > 0);
            } else if (stype === 'cron') {
                payload.expression = document.getElementById('sched-cron-expr').value.trim() || '0 * * * *';
            }
            
            try {
                const res = await fetch(`/api/update_schedule/${etlName}`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(payload)
                });
                
                if (res.ok) {
                    scheduleModalObj.hide();
                    Toast.fire({
                        icon: 'success',
                        title: 'Horario actualizado correctamente'
                    });
                    fetchStatus();
                } else {
                    Swal.fire({
                        icon: 'error',
                        title: 'Error',
                        text: 'No se pudo actualizar el horario.'
                    });
                }
            } catch(e) {
                console.error(e);
                Swal.fire({ icon: 'error', title: 'Error de conexión' });
            }
        }
        
        async function openGlobalConfigModal() {
            try {
                const res = await fetch('/api/get_global_config');
                const data = await res.json();
                document.getElementById('cfg-mongo-uri').value = data.mongo_uri || 'mongodb://192.168.2.49:27020';
                document.getElementById('cfg-mongo-db').value = data.mongo_database || 'tradde-mixtos';
                document.getElementById('cfg-server-port').value = data.server_port || 8080;
                globalConfigModalObj.show();
            } catch(e) {
                console.error(e);
                Swal.fire({ icon: 'error', title: 'Error al cargar configuración' });
            }
        }

        async function saveGlobalConfig() {
            const mongo_uri = document.getElementById('cfg-mongo-uri').value.trim();
            const mongo_database = document.getElementById('cfg-mongo-db').value.trim();
            const server_port = parseInt(document.getElementById('cfg-server-port').value, 10) || 8080;
            
            if (!mongo_uri || !mongo_database) {
                Swal.fire({ icon: 'warning', title: 'Campos requeridos', text: 'Por favor completa la URI y la Base de Datos de MongoDB' });
                return;
            }
            
            try {
                const res = await fetch('/api/update_global_config', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ mongo_uri, mongo_database, server_port })
                });
                
                const data = await res.json();
                if (res.ok) {
                    globalConfigModalObj.hide();
                    let msg = 'Configuración de MongoDB actualizada y reconectada exitosamente.';
                    if (data.port_changed) {
                        msg += `<br><br><strong>⚠️ El puerto cambió a ${server_port}.</strong> Reinicia el servicio para acceder en el nuevo puerto.`;
                    }
                    Swal.fire({
                        icon: 'success',
                        title: 'Guardado',
                        html: msg
                    });
                    fetchStatus();
                } else {
                    Swal.fire({ icon: 'error', title: 'Error', text: data.error || 'No se pudo guardar' });
                }
            } catch(e) {
                console.error(e);
                Swal.fire({ icon: 'error', title: 'Error de conexión' });
            }
        }

        async function showHistoryDetail(execId) {
            try {
                const res = await fetch(`/api/history_detail/${execId}`);
                const data = await res.json();
                
                document.getElementById('log-etl-title').textContent = `${data.display_name || data.etl_name} (${data.py_file || ''})`;
                document.getElementById('log-execution-time').textContent = `Iniciado: ${formatDatetime(data.started_at)}`;
                
                let content = data.execution_log || '';
                if (data.error_message) {
                    content += `\\n--- ERROR DETECTADO ---\\n${data.error_message}`;
                }
                if (!content.trim()) {
                    content = 'No se capturó registro de texto para esta ejecución o la opción de guardar logs estaba desactivada.';
                }
                document.getElementById('log-content-box').textContent = content;
                logModalObj.show();
            } catch(e) { console.error(e); }
        }
        
        function showErrorModal(etlName) {
            const etl = globalEtlsData[etlName];
            if (!etl) return;
            document.getElementById('log-etl-title').textContent = `Error en ${etl.display_name} (${etl.py_file || etlName})`;
            document.getElementById('log-execution-time').textContent = `Última ejecución: ${formatDatetime(etl.last_run)}`;
            document.getElementById('log-content-box').textContent = etl.last_error_message || 'Error desconocido';
            logModalObj.show();
        }
        
        // ================= JOB HISTORY MODAL FUNCTIONS =================
        function openJobHistoryModal(etlName) {
            jobHistoryCurrentEtl = etlName;
            const etl = globalEtlsData[etlName] || {};
            const displayName = etl.display_name || etlName;
            const pyFile = etl.py_file || `${etlName}.py`;
            
            const subtitleEl = document.getElementById('job-history-subtitle');
            if (subtitleEl) {
                subtitleEl.textContent = `${displayName} (${pyFile}) - Grupo: ${etl.group || 'default'}`;
            }
            
            // Default date filter: Hoy
            const todayStr = getTodayDateString();
            const startInput = document.getElementById('job-modal-start-date');
            const endInput = document.getElementById('job-modal-end-date');
            if (startInput) startInput.value = todayStr;
            if (endInput) endInput.value = todayStr;
            
            jobHistoryModalObj.show();
            loadJobHistory(1);
        }

        function setJobModalFilterToday() {
            const todayStr = getTodayDateString();
            const startInput = document.getElementById('job-modal-start-date');
            const endInput = document.getElementById('job-modal-end-date');
            if (startInput) startInput.value = todayStr;
            if (endInput) endInput.value = todayStr;
            loadJobHistory(1);
        }

        function clearJobModalDateFilter() {
            const startInput = document.getElementById('job-modal-start-date');
            const endInput = document.getElementById('job-modal-end-date');
            if (startInput) startInput.value = '';
            if (endInput) endInput.value = '';
            loadJobHistory(1);
        }

        async function loadJobHistory(page = 1) {
            if (!jobHistoryCurrentEtl) return;
            jobHistoryCurrentPage = page;
            
            const startDate = document.getElementById('job-modal-start-date')?.value || '';
            const endDate = document.getElementById('job-modal-end-date')?.value || '';
            
            let url = `/api/history?etl_name=${encodeURIComponent(jobHistoryCurrentEtl)}&limit=${jobHistoryPageSize}&page=${jobHistoryCurrentPage}`;
            if (startDate) url += `&start_date=${encodeURIComponent(startDate)}`;
            if (endDate) url += `&end_date=${encodeURIComponent(endDate)}`;
            
            const tbody = document.getElementById('job-history-body');
            tbody.innerHTML = '<tr><td colspan="6" class="text-center py-4 text-muted"><span class="spinner-border spinner-border-sm me-2"></span>Cargando historial...</td></tr>';
            
            try {
                const response = await fetch(url);
                const data = await response.json();
                
                const records = Array.isArray(data) ? data : (data.records || []);
                jobHistoryTotalRecords = (data && typeof data.total === 'number') ? data.total : records.length;
                
                tbody.innerHTML = '';
                
                if (records.length === 0) {
                    tbody.innerHTML = '<tr><td colspan="6" class="text-center py-4 text-muted">No se encontraron ejecuciones para este proceso en las fechas seleccionadas</td></tr>';
                    renderJobHistoryPagination(0);
                    return;
                }
                
                records.forEach(row => {
                    const tr = document.createElement('tr');
                    const isSuccess = row.status === 'success';
                    const isRunning = row.status === 'running';
                    const badgeClass = isSuccess ? 'bg-success' : (isRunning ? 'bg-warning text-dark' : 'bg-danger');
                    const statusText = isSuccess ? '<i class="bi bi-check-circle me-1"></i>Éxito' : (isRunning ? '<span class="spinner-border spinner-border-sm me-1"></span>Ejecutando' : '<i class="bi bi-x-circle me-1"></i>Error');
                    const messagePreview = row.error_message ? `<span class="text-danger small font-monospace">${row.error_message.substring(0, 70)}...</span>` : '<span class="text-muted small">OK</span>';
                    
                    tr.innerHTML = `
                        <td><small class="fw-bold">${formatDatetime(row.started_at)}</small></td>
                        <td><span class="badge ${badgeClass}">${statusText}</span></td>
                        <td><small class="fw-semibold">${row.duration_seconds ? row.duration_seconds.toFixed(2) + 's' : '-'}</small></td>
                        <td><small class="badge bg-secondary">${row.triggered_by || 'schedule'}</small></td>
                        <td>${messagePreview}</td>
                        <td class="text-center">
                            <button class="btn btn-outline-primary btn-sm py-0 px-2 fw-semibold" onclick="showHistoryDetail(${row.id})">
                                <i class="bi bi-card-text me-1"></i> Ver Log
                            </button>
                        </td>
                    `;
                    tbody.appendChild(tr);
                });
                
                renderJobHistoryPagination(jobHistoryTotalRecords);
            } catch(error) {
                console.error("Error loading job history:", error);
                tbody.innerHTML = '<tr><td colspan="6" class="text-center py-4 text-danger">Error al cargar historial del proceso</td></tr>';
            }
        }

        function renderJobHistoryPagination(totalRecords) {
            const totalPages = Math.max(1, Math.ceil(totalRecords / jobHistoryPageSize));
            const pageInfo = document.getElementById('job-history-page-info');
            if (pageInfo) {
                const startItem = totalRecords === 0 ? 0 : (jobHistoryCurrentPage - 1) * jobHistoryPageSize + 1;
                const endItem = Math.min(totalRecords, jobHistoryCurrentPage * jobHistoryPageSize);
                pageInfo.textContent = `Mostrando ${startItem}-${endItem} de ${totalRecords} | Página ${jobHistoryCurrentPage} de ${totalPages}`;
            }

            const paginationUl = document.getElementById('job-history-pagination');
            if (!paginationUl) return;
            paginationUl.innerHTML = '';

            if (totalPages <= 1) return;

            // Botón Anterior
            const prevLi = document.createElement('li');
            prevLi.className = `page-item ${jobHistoryCurrentPage === 1 ? 'disabled' : ''}`;
            prevLi.innerHTML = `<button class="page-link" onclick="loadJobHistory(${jobHistoryCurrentPage - 1})">« Ant</button>`;
            paginationUl.appendChild(prevLi);

            // Páginas
            let startPage = Math.max(1, jobHistoryCurrentPage - 2);
            let endPage = Math.min(totalPages, startPage + 4);
            if (endPage - startPage < 4) {
                startPage = Math.max(1, endPage - 4);
            }

            for (let i = startPage; i <= endPage; i++) {
                const li = document.createElement('li');
                li.className = `page-item ${i === jobHistoryCurrentPage ? 'active' : ''}`;
                li.innerHTML = `<button class="page-link" onclick="loadJobHistory(${i})">${i}</button>`;
                paginationUl.appendChild(li);
            }

            // Botón Siguiente
            const nextLi = document.createElement('li');
            nextLi.className = `page-item ${jobHistoryCurrentPage === totalPages ? 'disabled' : ''}`;
            nextLi.innerHTML = `<button class="page-link" onclick="loadJobHistory(${jobHistoryCurrentPage + 1})">Sig »</button>`;
            paginationUl.appendChild(nextLi);
        }

        async function purgeJobLogsQuick() {
            if (!jobHistoryCurrentEtl) return;
            const etl = globalEtlsData[jobHistoryCurrentEtl] || {};
            const displayName = etl.display_name || jobHistoryCurrentEtl;

            const result = await Swal.fire({
                title: '¿Borrar logs de este Job?',
                html: `Se eliminarán permanentemente todas las ejecuciones y registros de:<br><strong>${displayName}</strong>`,
                icon: 'warning',
                showCancelButton: true,
                confirmButtonColor: '#d33',
                cancelButtonColor: '#6c757d',
                confirmButtonText: '<i class="bi bi-trash3-fill"></i> Sí, borrar logs',
                cancelButtonText: 'Cancelar'
            });

            if (!result.isConfirmed) return;

            try {
                const res = await fetch('/api/purge_logs', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ days: 0, etl_name: jobHistoryCurrentEtl })
                });
                const data = await res.json();
                if (res.ok) {
                    Toast.fire({
                        icon: 'success',
                        title: `Se borraron ${data.deleted_records} ejecuciones de ${displayName}`
                    });
                    loadJobHistory(1);
                    fetchStatus();
                    loadHistory(historyCurrentPage);
                } else {
                    Swal.fire({ icon: 'error', title: 'Error', text: data.error || 'No se pudo borrar los logs' });
                }
            } catch(e) {
                console.error(e);
                Swal.fire({ icon: 'error', title: 'Error de conexión' });
            }
        }

        async function purgeAllLogsQuick() {
            const result = await Swal.fire({
                title: '¿Borrar TODO el Historial?',
                html: 'Esta acción eliminará <strong>todas las ejecuciones y registros de logs de todos los procesos</strong>.<br><br>¿Deseas continuar?',
                icon: 'warning',
                showCancelButton: true,
                confirmButtonColor: '#d33',
                cancelButtonColor: '#6c757d',
                confirmButtonText: '<i class="bi bi-trash3-fill"></i> Sí, vaciar historial completo',
                cancelButtonText: 'Cancelar'
            });

            if (!result.isConfirmed) return;

            try {
                const res = await fetch('/api/purge_logs', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ days: 0 })
                });
                const data = await res.json();
                if (res.ok) {
                    Swal.fire({
                        icon: 'success',
                        title: 'Historial Vaciado',
                        text: `Se eliminaron ${data.deleted_records} registros de ejecuciones.`
                    });
                    loadHistory(1);
                    fetchStatus();
                } else {
                    Swal.fire({ icon: 'error', title: 'Error', text: data.error || 'No se pudo purgar los logs' });
                }
            } catch(e) {
                console.error(e);
                Swal.fire({ icon: 'error', title: 'Error de conexión' });
            }
        }

        async function reloadConfig() {
            try {
                const res = await fetch(`/api/reload`, { method: 'POST' });
                if (res.ok) {
                    Toast.fire({
                        icon: 'success',
                        title: 'Configuración YAML recargada'
                    });
                    fetchStatus();
                    loadHistory();
                } else {
                    Swal.fire({ icon: 'error', title: 'Error al recargar configuración' });
                }
            } catch(e) { console.error(e); }
        }

        // Initial Load con filtro 'Hoy' por defecto
        document.getElementById('history-start-date').value = getTodayDateString();
        document.getElementById('history-end-date').value = getTodayDateString();
        fetchStatus();
        loadHistory(1);
        
        // Auto refresh
        setInterval(fetchStatus, 3000);
        setInterval(() => loadHistory(historyCurrentPage), 15000);
    </script>
</body>
</html>
"""

def create_dashboard(hub_ref) -> Blueprint:
    """
    Creates and configures the Flask Blueprint for the ETL Hub dashboard.
    """
    bp = Blueprint('dashboard', __name__)

    def format_timedelta(td: datetime.timedelta) -> str:
        days = td.days
        hours, rem = divmod(td.seconds, 3600)
        minutes, _ = divmod(rem, 60)
        return f"{days}d {hours}h {minutes}m"

    @bp.route('/')
    def index():
        return render_template_string(DASHBOARD_HTML)

    @bp.route('/api/status')
    def api_status():
        try:
            etls_data = {}
            running_count = 0
            enabled_count = 0
            
            config = getattr(hub_ref, 'config', {})
            etls_config = config.get('etls', {})
            groups_config = config.get('groups', {})
            
            executor = getattr(hub_ref, 'executor', None)
            running_etls = set(executor.get_running_etls()) if executor else set()
            
            db = getattr(hub_ref, 'db', None)
            etl_states = db.get_etl_states() if db else {}
            
            for etl_name, e_conf in etls_config.items():
                is_running = etl_name in running_etls
                enabled = e_conf.get('enabled', False)
                save_logs = bool(e_conf.get('save_logs', True))
                
                if db and etl_name in etl_states:
                    enabled = bool(etl_states[etl_name].get('enabled', 0))
                    if etl_states[etl_name].get('save_logs') is not None:
                        save_logs = bool(etl_states[etl_name].get('save_logs'))
                
                if enabled:
                    enabled_count += 1
                if is_running:
                    running_count += 1
                
                state = etl_states.get(etl_name, {})
                last_run = state.get('last_success') or state.get('last_error')
                last_duration = state.get('avg_duration')
                last_status = state.get('last_status') or ('success' if state.get('last_success') else 'idle')
                last_error_message = state.get('last_error_message')
                if is_running:
                    last_status = 'running'
                
                schedule_desc = hub_ref.get_schedule_description(etl_name) if hasattr(hub_ref, 'get_schedule_description') else 'Configurado'
                py_file = e_conf.get('py_file') or f"{e_conf.get('module')}.py"

                etls_data[etl_name] = {
                    "display_name": e_conf.get('display_name', etl_name),
                    "py_file": py_file,
                    "group": e_conf.get('group', 'default'),
                    "enabled": enabled,
                    "save_logs": save_logs,
                    "is_running": is_running,
                    "schedule_desc": schedule_desc,
                    "schedule_config": e_conf.get('schedule', {}),
                    "last_run": last_run,
                    "last_duration": last_duration,
                    "last_status": last_status,
                    "last_error_message": last_error_message,
                    "total_runs": state.get('total_runs', 0),
                    "total_errors": state.get('total_errors', 0)
                }
            
            uptime_str = "0d 0h 0m"
            if hasattr(hub_ref, 'start_time') and hub_ref.start_time:
                uptime_str = format_timedelta(datetime.datetime.now() - hub_ref.start_time)
            
            global_stats = db.get_stats() if db else {}
            total_executions = global_stats.get('total_runs', sum(e['total_runs'] for e in etls_data.values()))
            total_errors = global_stats.get('total_errors', sum(e['total_errors'] for e in etls_data.values()))
            
            connections = config.get('connections', {})
            mongo_main = connections.get('mongo_main') or connections.get('mongo_tradde') or {}
            
            stats = {
                "total_etls": len(etls_config),
                "enabled_etls": enabled_count,
                "running_now": running_count,
                "errors_today": total_errors,
                "total_executions": total_executions,
                "uptime": uptime_str
            }
            
            return jsonify({
                "etls": etls_data,
                "stats": stats,
                "groups": groups_config,
                "system": {
                    "current_time": datetime.datetime.now().isoformat(),
                    "config_file": str(getattr(hub_ref, 'config_path', 'etl_config.yaml')),
                    "mongo_uri": mongo_main.get('uri', 'mongodb://192.168.2.49:27020'),
                    "mongo_database": mongo_main.get('database', 'tradde-mixtos'),
                    "server_port": config.get('server', {}).get('port', 6789)
                }
            })
        except Exception as e:
            logger.error(f"Error in /api/status: {traceback.format_exc()}")
            return jsonify({"error": str(e)}), 500

    @bp.route('/api/get_global_config')
    def get_global_config():
        try:
            config = getattr(hub_ref, 'config', {})
            connections = config.get('connections', {})
            mongo_main = connections.get('mongo_main') or connections.get('mongo_tradde') or {}
            
            return jsonify({
                "mongo_uri": mongo_main.get('uri', 'mongodb://192.168.2.49:27020'),
                "mongo_database": mongo_main.get('database', 'tradde-mixtos'),
                "server_port": config.get('server', {}).get('port', 6789)
            })
        except Exception as e:
            return jsonify({"error": str(e)}), 500

    @bp.route('/api/update_global_config', methods=['POST'])
    def update_global_config():
        try:
            data = request.get_json() or {}
            mongo_uri = data.get('mongo_uri')
            mongo_database = data.get('mongo_database')
            new_port = data.get('server_port')
            
            config = getattr(hub_ref, 'config', {})
            old_port = config.get('server', {}).get('port', 8080)
            
            if 'connections' not in config:
                config['connections'] = {}
                
            config['connections']['mongo_main'] = {
                'uri': mongo_uri,
                'database': mongo_database,
                'max_pool': 25
            }
            if 'mongo_tradde' in config['connections']:
                config['connections']['mongo_tradde']['uri'] = mongo_uri
                config['connections']['mongo_tradde']['database'] = mongo_database
            if 'mongo_nestle' in config['connections']:
                config['connections']['mongo_nestle']['uri'] = mongo_uri
                
            if 'server' not in config:
                config['server'] = {}
            if new_port:
                config['server']['port'] = int(new_port)
                
            if hasattr(hub_ref, 'save_config'):
                hub_ref.save_config()
                
            if hasattr(hub_ref, 'pool') and hub_ref.pool:
                hub_ref.pool.update_config(config['connections'])
                
            port_changed = (int(new_port) != int(old_port)) if new_port else False
            return jsonify({"status": "success", "port_changed": port_changed})
        except Exception as e:
            logger.error(f"Error updating global config: {e}")
            return jsonify({"error": str(e)}), 500

    @bp.route('/api/execute/<etl_name>', methods=['POST'])
    def execute_etl(etl_name):
        try:
            if hasattr(hub_ref, 'execute_etl_async'):
                hub_ref.execute_etl_async(etl_name)
                return jsonify({"status": "success", "message": f"ETL {etl_name} execution triggered"})
            else:
                return jsonify({"error": "execute_etl_async not implemented on hub_ref"}), 501
        except Exception as e:
            logger.error(f"Error executing {etl_name}: {e}")
            return jsonify({"error": str(e)}), 500

    @bp.route('/api/toggle/<etl_name>', methods=['POST'])
    def toggle_etl(etl_name):
        try:
            db = getattr(hub_ref, 'db', None)
            config = getattr(hub_ref, 'config', {})
            current_state = False
            if db:
                current_state = db.is_enabled(etl_name)
                new_state = not current_state
                db.set_enabled(etl_name, new_state)
            else:
                if 'etls' in config and etl_name in config['etls']:
                    current_state = config['etls'][etl_name].get('enabled', False)
                    new_state = not current_state
                    config['etls'][etl_name]['enabled'] = new_state
                else:
                    return jsonify({"error": "ETL not found"}), 404
            
            if 'etls' in config and etl_name in config['etls']:
                config['etls'][etl_name]['enabled'] = new_state
                if hasattr(hub_ref, 'save_config'):
                    hub_ref.save_config()

            # Pause or resume in scheduler so disabled jobs don't trigger
            scheduler = getattr(hub_ref, 'scheduler', None)
            if scheduler:
                job_id = f"etl_{etl_name}"
                try:
                    if new_state:
                        scheduler.resume_job(job_id)
                    else:
                        scheduler.pause_job(job_id)
                except Exception:
                    pass

            return jsonify({"status": "success", "enabled": new_state})
        except Exception as e:
            logger.error(f"Error toggling {etl_name}: {e}")
            return jsonify({"error": str(e)}), 500

    @bp.route('/api/toggle_logs/<etl_name>', methods=['POST'])
    def toggle_logs(etl_name):
        try:
            data = request.get_json() or {}
            save_logs = bool(data.get('save_logs', True))
            
            db = getattr(hub_ref, 'db', None)
            if db:
                db.set_save_logs(etl_name, save_logs)
            
            config = getattr(hub_ref, 'config', {})
            if 'etls' in config and etl_name in config['etls']:
                config['etls'][etl_name]['save_logs'] = save_logs
                if hasattr(hub_ref, 'save_config'):
                    hub_ref.save_config()
                    
            return jsonify({"status": "success", "save_logs": save_logs})
        except Exception as e:
            logger.error(f"Error toggling logs for {etl_name}: {e}")
            return jsonify({"error": str(e)}), 500

    @bp.route('/api/update_schedule/<etl_name>', methods=['POST'])
    def update_schedule(etl_name):
        try:
            new_schedule = request.get_json()
            if not new_schedule or 'type' not in new_schedule:
                return jsonify({"error": "Invalid schedule payload"}), 400
                
            if hasattr(hub_ref, 'update_etl_schedule'):
                success = hub_ref.update_etl_schedule(etl_name, new_schedule)
                if success:
                    return jsonify({"status": "success", "message": f"Schedule updated for {etl_name}"})
                else:
                    return jsonify({"error": "Failed to update schedule in config"}), 500
            return jsonify({"error": "update_etl_schedule not implemented"}), 501
        except Exception as e:
            logger.error(f"Error updating schedule for {etl_name}: {e}")
            return jsonify({"error": str(e)}), 500

    @bp.route('/api/purge_logs', methods=['POST'])
    def purge_logs():
        try:
            data = request.get_json() or {}
            days = data.get('days')
            etl_name = data.get('etl_name')
            days_int = int(days) if days is not None else None
            
            db = getattr(hub_ref, 'db', None)
            if db:
                deleted_count = db.purge_logs(days=days_int, etl_name=etl_name)
                return jsonify({"status": "success", "deleted_records": deleted_count})
            else:
                return jsonify({"error": "Database not initialized"}), 500
        except Exception as e:
            logger.error(f"Error purging logs: {e}")
            return jsonify({"error": str(e)}), 500

    @bp.route('/api/history')
    def get_history():
        limit = request.args.get('limit', default=10, type=int)
        page = request.args.get('page', default=1, type=int)
        offset = request.args.get('offset', type=int)
        if offset is None:
            offset = max(0, (page - 1) * limit)
        etl_name = request.args.get('etl_name')
        start_date = request.args.get('start_date')
        end_date = request.args.get('end_date')
        raw_list = request.args.get('raw_list', default='false').lower() == 'true'
        
        db = getattr(hub_ref, 'db', None)
        if db:
            try:
                res = db.get_history(
                    etl_name=etl_name,
                    limit=limit,
                    offset=offset,
                    start_date=start_date,
                    end_date=end_date
                )
                if raw_list:
                    return jsonify(res.get('records', []))
                return jsonify(res)
            except Exception as e:
                logger.error(f"Error fetching history: {e}")
                return jsonify({"records": [], "total": 0, "limit": limit, "offset": offset}), 500
        else:
            return jsonify({"records": [], "total": 0, "limit": limit, "offset": offset})

    @bp.route('/api/history_detail/<int:exec_id>')
    def get_history_detail(exec_id):
        try:
            db = getattr(hub_ref, 'db', None)
            if db:
                detail = db.get_execution_detail(exec_id)
                if detail:
                    return jsonify(detail)
            return jsonify({"error": "Record not found"}), 404
        except Exception as e:
            logger.error(f"Error fetching history detail: {e}")
            return jsonify({"error": str(e)}), 500

    @bp.route('/api/reload', methods=['POST'])
    def reload_config():
        try:
            if hasattr(hub_ref, 'reload_config'):
                success = hub_ref.reload_config()
                if success:
                    return jsonify({"status": "success", "message": "Config reloaded"})
                else:
                    return jsonify({"error": "Failed to reload config"}), 500
            return jsonify({"error": "reload_config not implemented"}), 501
        except Exception as e:
            logger.error(f"Error reloading config: {e}")
            return jsonify({"error": str(e)}), 500

    return bp
