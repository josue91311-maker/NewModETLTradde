import schedule
import time
import threading
from datetime import datetime, time as dt_time
from flask import Flask, jsonify, render_template, send_from_directory
import logging
from pathlib import Path
import sys
from dataclasses import dataclass
from typing import Dict, List, Optional, Callable
from queue import Queue
import queue
import os

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(r'C:\EtlTradde\Proyecto_davinci_back\Carga_Mixtos\log\multi_syncMestrosMixtos.log'),
        logging.StreamHandler()
    ]
)

@dataclass
class SyncProcess:
    """Clase para manejar información de cada proceso de sincronización"""
    name: str
    display_name: str
    module_name: str
    class_name: str
    method_name: str
    is_running: bool = False
    is_queued: bool = False
    last_execution: Optional[datetime] = None
    execution_count: int = 0
    last_status: str = "No ejecutado"
    last_duration: float = 0.0
    sync_instance: Optional[object] = None
    queue_position: int = 0
    # Nuevos campos para procesos diarios
    execution_type: str = "frequent"  # "frequent" o "daily"
    daily_time: Optional[str] = None  # Hora de ejecución para procesos diarios (HH:MM)
    last_execution_date: Optional[str] = None  # Fecha de última ejecución para procesos diarios

class MultiSyncScheduler:
    def __init__(self):
        self.processes: Dict[str, SyncProcess] = {}
        self.app = Flask(__name__, template_folder='templates')
        self.setup_sync_processes()
        self.setup_routes()
        self.global_stats = {
            'total_executions': 0,
            'total_errors': 0,
            'start_time': datetime.now()
        }
        
        # Cola de ejecución
        self.execution_queue = Queue()
        self.queue_worker_running = False
        self.current_executing = None
        self.queue_lock = threading.Lock()
        
        # Iniciar el worker de la cola
        self.start_queue_worker()
        
        # Configurar horarios para procesos diarios
        self.setup_daily_schedules()
    
    def setup_sync_processes(self):
        """Configura los procesos de sincronización"""
        sync_configs = [
            # Procesos frecuentes (cada minuto)
            # {
            #     'name': 'Conversion_Distritos',
            #     'display_name': 'Sincronización de Distritos',
            #     'module_name': 'Mixtos_Cliente_part1',
            #     'class_name': 'DistritoSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_Provincia',
            #     'display_name': 'Sincronización de Provincia',
            #     'module_name': 'Mixtos_Cliente_part1',
            #     'class_name': 'ProvinciaSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_Departamentos',
            #     'display_name': 'Sincronización de Departamentos',
            #     'module_name': 'Mixtos_Cliente_part1',
            #     'class_name': 'DepartamentoSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_TipoTercero',
            #     'display_name': 'Sincronización de TipoTercero',
            #     'module_name': 'Mixtos_Cliente_part1',
            #     'class_name': 'TipoTerceroSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_TipoDocIdentidad',
            #     'display_name': 'Sincronización de TipoDocIdentidad',
            #     'module_name': 'Mixtos_Cliente_part1',
            #     'class_name': 'TipoDocIdentidadSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_Zona',
            #     'display_name': 'Sincronización de Zona',
            #     'module_name': 'Mixtos_Cliente_part1',
            #     'class_name': 'ZonaSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_DireccionCliente',
            #     'display_name': 'Sincronización de DireccionCliente',
            #     'module_name': 'Mixtos_Cliente_part1',
            #     'class_name': 'DireccionClienteSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_MasterPersona',
            #     'display_name': 'Sincronización de MasterPersona',
            #     'module_name': 'Mixtos_Cliente_part1',
            #     'class_name': 'MasterPersonaSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_CategoriaCliente',
            #     'display_name': 'Sincronización de CategoriaCliente',
            #     'module_name': 'Mixtos_Cliente_part1',
            #     'class_name': 'CategoriaClienteSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_TipoCliente',
            #     'display_name': 'Sincronización de TipoCliente',
            #     'module_name': 'Mixtos_Cliente_part1',
            #     'class_name': 'TipoClienteSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_Clientes',
            #     'display_name': 'Sincronización de Clientes',
            #     'module_name': 'Mixtos_Cliente_part1',
            #     'class_name': 'ClienteSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_Direccion',
            #     'display_name': 'Sincronización de Direccion',
            #     'module_name': 'Mixtos_Cliente_part1',
            #     'class_name': 'DireccionSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_Caracteristica',
            #     'display_name': 'Sincronización de Caracteristica',
            #     'module_name': 'Mixtos_Cliente_part1',
            #     'class_name': 'CaracteristicaSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # ###PRODUCTOS MERCADERIAS
            # {
            #     'name': 'Conversion_TipoMercaderia',
            #     'display_name': 'Sincronización de TipoMercaderia',
            #     'module_name': 'Mixtos_Mercaderia_part1',
            #     'class_name': 'TipoMercaderiaSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_Marca',
            #     'display_name': 'Sincronización de Marca',
            #     'module_name': 'Mixtos_Mercaderia_part1',
            #     'class_name': 'MarcaSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_Linea',
            #     'display_name': 'Sincronización de Linea',
            #     'module_name': 'Mixtos_Mercaderia_part1',
            #     'class_name': 'LineaSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_SubProveedor',
            #     'display_name': 'Sincronización de SubProveedor',
            #     'module_name': 'Mixtos_Mercaderia_part1',
            #     'class_name': 'SubProveedorSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_master_personaproveedor',
            #     'display_name': 'Sincronización de master_personaproveedor',
            #     'module_name': 'Mixtos_Mercaderia_part1',
            #     'class_name': 'master_personaproveedorSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_Proveedor',
            #     'display_name': 'Sincronización de Proveedor',
            #     'module_name': 'Mixtos_Mercaderia_part1',
            #     'class_name': 'ProveedorSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_UnidadFactor',
            #     'display_name': 'Sincronización de UnidadFactor',
            #     'module_name': 'Mixtos_Mercaderia_part1',
            #     'class_name': 'UnidadFactorSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_Mercaderia_A',
            #     'display_name': 'Sincronización de Mercaderia_A',
            #     'module_name': 'Mixtos_Mercaderia_part1',
            #     'class_name': 'Mercaderia_ASyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            #             ###PRODUCTOS VENDEDOR
            # {
            #     'name': 'Conversion_Sucursal',
            #     'display_name': 'Sincronización de Sucursal',
            #     'module_name': 'Mixtos_Vendedor_part1',
            #     'class_name': 'SucursalSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_FuerzaVentas',
            #     'display_name': 'Sincronización de FuerzaVentas',
            #     'module_name': 'Mixtos_Vendedor_part1',
            #     'class_name': 'FuerzaVentasSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_Equipoventas',
            #     'display_name': 'Sincronización de Equipoventas',
            #     'module_name': 'Mixtos_Vendedor_part1',
            #     'class_name': 'EquipoventasSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_master_persona',
            #     'display_name': 'Sincronización de master_persona',
            #     'module_name': 'Mixtos_Vendedor_part1',
            #     'class_name': 'master_persona_VendedorSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'Conversion_master_Vendedor',
            #     'display_name': 'Sincronización de Vendedor',
            #     'module_name': 'Mixtos_Vendedor_part1',
            #     'class_name': 'VendedorSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            # {
            #     'name': 'VistaGeneral_Stock',
            #     'display_name': 'Vista General - Stock',
            #     'module_name': 'Mixtos_CargaStock',
            #     'class_name': 'StockRadarSync',
            #     'method_name': 'ejecutar_sincronizacion',
            #     'execution_type': 'frequent'
            # },
            # {
            #     'name': 'Conversion_clientessucursal_zonaseliminadas',
            #     'display_name': 'Sincronización de clientes sucursal zonas eliminadas',
            #     'module_name': 'Mixtos_Carga_zonaseliminadasdireccion',
            #     'class_name': 'ClientesSucursalZonaVentaSyncRadar',
            #     'method_name': 'ejecutar_sincronizacion'
            # },
            {
                'name': 'Conversion_listaprecios_unidadmedidas',
                'display_name': 'Sincronización de lista de precios por unidad de medidas',
                'module_name': 'Mixtos_comparacionlistaprecios',
                'class_name': 'ListaPreciosUnidadMedidasSyncRadar',
                'method_name': 'ejecutar_sincronizacion'
            },
            {
                'name': 'Conversion_zonasrutavendedor',
                'display_name': 'Sincronización de zonas ruta vendedor',
                'module_name': 'Mixtos_Carga_zonasrutavendedor',
                'class_name': 'ZonaRutaVendedorSyncRadar',
                'method_name': 'ejecutar_sincronizacion'
            },
            # {
            #     'name': 'StockRadar',
            #     'display_name': 'Stock Radar',
            #     'module_name': 'Tiendas_CargaStock',  # sin el .py
            #     'class_name': 'StockRadarSync',
            #     'method_name': 'ejecutar_sincronizacion',
            #     'execution_type': 'frequent',
             
            # }
        ]
        
        for config in sync_configs:
            try:
                # Importar dinámicamente el módulo
                module = __import__(config['module_name'])
                class_obj = getattr(module, config['class_name'])
                instance = class_obj()
                
                process = SyncProcess(
                    name=config['name'],
                    display_name=config['display_name'],
                    module_name=config['module_name'],
                    class_name=config['class_name'],
                    method_name=config['method_name'],
                    sync_instance=instance,
                    execution_type=config.get('execution_type', 'frequent'),
                    daily_time=config.get('daily_time')
                )
                
                self.processes[config['name']] = process
                #logging.info(f"Proceso configurado exitosamente: {config['display_name']} ({process.execution_type})")
                
            except ImportError as e:
                logging.error(f"No se pudo importar {config['module_name']}: {e}")
                # Crear proceso mock para demostración
                process = SyncProcess(
                    name=config['name'],
                    display_name=config['display_name'],
                    module_name=config['module_name'],
                    class_name=config['class_name'],
                    method_name=config['method_name'],
                    sync_instance=None,
                    execution_type=config.get('execution_type', 'frequent'),
                    daily_time=config.get('daily_time')
                )
                self.processes[config['name']] = process
                logging.warning(f"Proceso mock creado: {config['display_name']}")
            except AttributeError as e:
                logging.error(f"No se encontró la clase {config['class_name']}: {e}")
            except Exception as e:
                logging.error(f"Error configurando {config['display_name']}: {e}")
    
    def setup_daily_schedules(self):
        """Configura los horarios para procesos diarios"""
        for process_name, process in self.processes.items():
            if process.execution_type == 'daily' and process.daily_time:
                schedule.every().day.at(process.daily_time).do(self.add_to_queue, process_name)
                #logging.info(f"Proceso diario programado: {process.display_name} a las {process.daily_time}")
    
    def is_within_schedule(self):
        """Verifica si estamos dentro del horario de ejecución (5 AM a 8 PM)"""
        now = datetime.now().time()
        start_time = dt_time(5, 0)  # 5:00 AM
        end_time = dt_time(20, 0)   # 8:00 PM
        return start_time <= now <= end_time
    
    def was_executed_today(self, process: SyncProcess) -> bool:
        """Verifica si un proceso diario ya fue ejecutado hoy"""
        if process.execution_type != 'daily' or not process.last_execution:
            return False
        
        today = datetime.now().date()
        last_exec_date = process.last_execution.date()
        return last_exec_date == today
    
    def start_queue_worker(self):
        """Inicia el worker que procesa la cola de ejecución"""
        def queue_worker():
            self.queue_worker_running = True
            while self.queue_worker_running:
                try:
                    # Obtener el siguiente proceso de la cola (bloquea hasta que haya uno)
                    process_name = self.execution_queue.get(timeout=1)
                    
                    with self.queue_lock:
                        self.current_executing = process_name
                        if process_name in self.processes:
                            self.processes[process_name].is_queued = False
                    
                    # Ejecutar el proceso
                    self.execute_sync_internal(process_name)
                    
                    with self.queue_lock:
                        self.current_executing = None
                    
                    # Marcar como completado en la cola
                    self.execution_queue.task_done()
                    
                except queue.Empty:
                    continue
                except Exception as e:
                    logging.error(f"Error en queue worker: {e}")
                    with self.queue_lock:
                        self.current_executing = None
        
        worker_thread = threading.Thread(target=queue_worker)
        worker_thread.daemon = True
        worker_thread.start()
        #logging.info("Queue worker iniciado")
    
    def update_queue_positions(self):
        """Actualiza las posiciones en cola de los procesos"""
        with self.queue_lock:
            queue_list = list(self.execution_queue.queue)
            for process_name, process in self.processes.items():
                if process.is_queued:
                    try:
                        position = queue_list.index(process_name) + 1
                        process.queue_position = position
                    except ValueError:
                        process.queue_position = 0
                        process.is_queued = False
                else:
                    process.queue_position = 0
    
    def add_to_queue(self, process_name: str):
        """Añade un proceso a la cola de ejecución"""
        if process_name not in self.processes:
            #logging.error(f"Proceso no encontrado: {process_name}")
            return
        
        process = self.processes[process_name]
        
        # Para procesos frecuentes, verificar horario
        if process.execution_type == 'frequent' and not self.is_within_schedule():
            #logging.info(f"[{process_name}] Fuera del horario de ejecución (5 AM - 8 PM)")
            return
        
        # Para procesos diarios, verificar si ya se ejecutó hoy
        if process.execution_type == 'daily' and self.was_executed_today(process):
            #logging.info(f"[{process_name}] Ya se ejecutó hoy, saltando...")
            return
        
        # Verificar si ya está en cola o ejecutándose
        with self.queue_lock:
            if process.is_running or process.is_queued:
                #logging.info(f"[{process_name}] Ya está ejecutándose o en cola, saltando...")
                return
            
            # Añadir a la cola
            self.execution_queue.put(process_name)
            process.is_queued = True
            
        self.update_queue_positions()
        #logging.info(f"[{process_name}] Añadido a la cola de ejecución")
    
    def execute_sync_internal(self, process_name: str):
        """Ejecuta la sincronización de un proceso específico (método interno)"""
        if process_name not in self.processes:
            logging.error(f"Proceso no encontrado: {process_name}")
            return
        
        process = self.processes[process_name]
        
        if process.sync_instance is None:
            # Mock execution para procesos de demostración
            logging.warning(f"[{process_name}] Ejecutando proceso mock (módulo no disponible)")
            process.is_running = True
            process.last_execution = datetime.now()
            start_time = time.time()
            
            # Simular trabajo
            time.sleep(2)
            
            end_time = time.time()
            process.last_duration = end_time - start_time
            process.execution_count += 1
            process.last_status = "Completado exitosamente (mock)"
            if process.execution_type == 'daily':
                process.last_execution_date = datetime.now().strftime('%Y-%m-%d')
            self.global_stats['total_executions'] += 1
            process.is_running = False
            self.update_queue_positions()
            return
        
        try:
            process.is_running = True
            process.last_execution = datetime.now()
            start_time = time.time()
            
            #logging.info(f"[{process_name}] Iniciando sincronización #{process.execution_count + 1}")
            
            # Ejecutar la sincronización
            method = getattr(process.sync_instance, process.method_name)
            method()
            
            end_time = time.time()
            process.last_duration = end_time - start_time
            process.execution_count += 1
            process.last_status = "Completado exitosamente"
            if process.execution_type == 'daily':
                process.last_execution_date = datetime.now().strftime('%Y-%m-%d')
            self.global_stats['total_executions'] += 1
            
            #logging.info(f"[{process_name}] Sincronización #{process.execution_count} completada en {process.last_duration:.2f}s")
            
        except Exception as e:
            process.last_status = f"Error: {str(e)}"
            self.global_stats['total_errors'] += 1
            logging.error(f"[{process_name}] Error en la sincronización: {e}")
        finally:
            process.is_running = False
            self.update_queue_positions()
    
    def setup_routes(self):
        """Configura las rutas del servidor web"""
        
        @self.app.route('/')
        def dashboard():
            """Dashboard principal con estado de todos los schedulers"""
            # Crear directorio templates si no existe
            templates_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'templates')
            os.makedirs(templates_dir, exist_ok=True)
            
            now = datetime.now()
            uptime = now - self.global_stats['start_time']
            uptime_str = f"{uptime.days}d {uptime.seconds//3600}h {(uptime.seconds//60)%60}m"
            
            # Separar procesos por tipo
            frequent_processes = {}
            daily_processes = {}
            running_count = 0
            queued_count = 0
            
            self.update_queue_positions()
            
            for name, process in self.processes.items():
                if process.is_running:
                    status_class = 'status-running'
                    running_count += 1
                elif process.is_queued:
                    status_class = 'status-queued'
                    queued_count += 1
                elif process.execution_type == 'daily':
                    status_class = 'status-daily'
                elif 'exitosamente' in process.last_status:
                    status_class = 'status-idle'
                elif 'Error' in process.last_status:
                    status_class = 'status-error'
                else:
                    status_class = 'status-none'
                
                process_data = {
                    'display_name': process.display_name,
                    'is_running': process.is_running,
                    'is_queued': process.is_queued,
                    'queue_position': process.queue_position,
                    'execution_count': process.execution_count,
                    'last_execution_str': process.last_execution.strftime('%H:%M:%S') if process.last_execution else None,
                    'last_execution_date': process.last_execution_date,
                    'last_status': process.last_status,
                    'last_duration': process.last_duration,
                    'status_class': status_class,
                    'daily_time': process.daily_time,
                    'executed_today': self.was_executed_today(process) if process.execution_type == 'daily' else False
                }
                
                if process.execution_type == 'frequent':
                    frequent_processes[name] = process_data
                else:
                    daily_processes[name] = process_data
            
            next_exec = 'En curso' if (running_count > 0 or queued_count > 0) else ('Próximo minuto' if self.is_within_schedule() else 'Mañana a las 5:00 AM')
            
            # Verificar si existe el archivo template
            template_path = os.path.join(templates_dir, 'dashboard.html')
            if not os.path.exists(template_path):
                # Crear archivo template básico si no existe
                with open(template_path, 'w', encoding='utf-8') as f:
                    f.write('''<!DOCTYPE html>
<html>
<head>
    <title>Multi-Sync Dashboard</title>
    <meta charset="utf-8">
</head>
<body>
    <h1>Dashboard de Sincronización</h1>
    <p>Para usar el dashboard completo, copia el contenido del archivo HTML generado a templates/dashboard.html</p>
    <div>
        <h2>Estadísticas</h2>
        <p>Total de procesos: {{ total_processes }}</p>
        <p>Ejecutándose: {{ running_processes }}</p>
        <p>En cola: {{ queued_processes }}</p>
        <p>Frecuentes: {{ frequent_processes }}</p>
        <p>Diarios: {{ daily_processes }}</p>
    </div>
    <div>
        <h2>Procesos</h2>
        {% for name, process in frequent_process_items %}
        <div>{{ process.display_name }} - {{ process.last_status }}</div>
        {% endfor %}
        {% for name, process in daily_process_items %}
        <div>{{ process.display_name }} - {{ process.last_status }}</div>
        {% endfor %}
    </div>
</body>
</html>''')
                #logging.info(f"Archivo template básico creado en: {template_path}")
            
            return render_template('dashboard_maestro_cliente.html',
                frequent_process_items=frequent_processes.items(),
                daily_process_items=daily_processes.items(),
                total_processes=len(self.processes),
                running_processes=running_count,
                queued_processes=queued_count,
                frequent_processes=len(frequent_processes),
                daily_processes=len(daily_processes),
                total_executions=self.global_stats['total_executions'],
                total_errors=self.global_stats['total_errors'],
                uptime=uptime_str,
                in_schedule=self.is_within_schedule(),
                current_time=now.strftime('%Y-%m-%d %H:%M:%S'),
                current_executing=self.current_executing,
                next_execution=next_exec
            )
        
        @self.app.route('/status')
        def status():
            """API endpoint con estado completo en JSON"""
            self.update_queue_positions()
            processes_status = {}
            for name, process in self.processes.items():
                processes_status[name] = {
                    'display_name': process.display_name,
                    'is_running': process.is_running,
                    'is_queued': process.is_queued,
                    'queue_position': process.queue_position,
                    'execution_count': process.execution_count,
                    'last_execution': process.last_execution.isoformat() if process.last_execution else None,
                    'last_status': process.last_status,
                    'last_duration': process.last_duration,
                    'module_name': process.module_name,
                    'class_name': process.class_name,
                    'execution_type': process.execution_type,
                    'daily_time': process.daily_time,
                    'last_execution_date': process.last_execution_date,
                    'executed_today': self.was_executed_today(process) if process.execution_type == 'daily' else False
                }
            
            return jsonify({
                'processes': processes_status,
                'global_stats': {
                    'total_processes': len(self.processes),
                    'running_processes': sum(1 for p in self.processes.values() if p.is_running),
                    'queued_processes': sum(1 for p in self.processes.values() if p.is_queued),
                    'frequent_processes': sum(1 for p in self.processes.values() if p.execution_type == 'frequent'),
                    'daily_processes': sum(1 for p in self.processes.values() if p.execution_type == 'daily'),
                    'total_executions': self.global_stats['total_executions'],
                    'total_errors': self.global_stats['total_errors'],
                    'start_time': self.global_stats['start_time'].isoformat()
                },
                'system': {
                    'current_time': datetime.now().isoformat(),
                    'in_schedule': self.is_within_schedule(),
                    'schedule_hours': '05:00 - 20:00',
                    'current_executing': self.current_executing,
                    'queue_size': self.execution_queue.qsize()
                }
            })
        
        @self.app.route('/execute/<process_name>')
        def manual_execute(process_name):
            """Añade una sincronización específica a la cola manualmente"""
            if process_name not in self.processes:
                return jsonify({'error': f'Proceso no encontrado: {process_name}'}), 404
            
            process = self.processes[process_name]
            if process.is_running or process.is_queued:
                status = 'ejecutándose' if process.is_running else 'en cola'
                return jsonify({'error': f'El proceso {process.display_name} ya está {status}'}), 400
            
            # Añadir a la cola (sin restricciones de horario para ejecución manual)
            with self.queue_lock:
                self.execution_queue.put(process_name)
                process.is_queued = True
            
            self.update_queue_positions()
            #logging.info(f"[{process_name}] Añadido manualmente a la cola de ejecución")
            
            return jsonify({'message': f'Sincronización de {process.display_name} añadida a la cola'})
        
        @self.app.route('/execute_all')
        def execute_all():
            """Añade todos los procesos a la cola"""
            added_count = 0
            for process_name, process in self.processes.items():
                if not process.is_running and not process.is_queued:
                    with self.queue_lock:
                        self.execution_queue.put(process_name)
                        process.is_queued = True
                    added_count += 1
            
            self.update_queue_positions()
            
            if added_count > 0:
                return jsonify({'message': f'{added_count} procesos añadidos a la cola'})
            else:
                return jsonify({'message': 'No hay procesos disponibles para añadir a la cola'})
        
        @self.app.route('/execute_frequent')
        def execute_frequent():
            """Añade solo los procesos frecuentes a la cola"""
            added_count = 0
            for process_name, process in self.processes.items():
                if process.execution_type == 'frequent' and not process.is_running and not process.is_queued:
                    with self.queue_lock:
                        self.execution_queue.put(process_name)
                        process.is_queued = True
                    added_count += 1
            
            self.update_queue_positions()
            
            if added_count > 0:
                return jsonify({'message': f'{added_count} procesos frecuentes añadidos a la cola'})
            else:
                return jsonify({'message': 'No hay procesos frecuentes disponibles para añadir a la cola'})
        
        @self.app.route('/execute_daily')
        def execute_daily():
            """Añade solo los procesos diarios a la cola"""
            added_count = 0
            for process_name, process in self.processes.items():
                if process.execution_type == 'daily' and not process.is_running and not process.is_queued:
                    with self.queue_lock:
                        self.execution_queue.put(process_name)
                        process.is_queued = True
                    added_count += 1
            
            self.update_queue_positions()
            
            if added_count > 0:
                return jsonify({'message': f'{added_count} procesos diarios añadidos a la cola'})
            else:
                return jsonify({'message': 'No hay procesos diarios disponibles para añadir a la cola'})
    
    def schedule_frequent_processes(self):
        """Añade todos los procesos frecuentes disponibles a la cola"""
        if not self.is_within_schedule():
            return
        
        # Solo añadir procesos frecuentes si no hay procesos ejecutándose o en cola
        has_active_processes = any(p.is_running or p.is_queued for p in self.processes.values())
        
        if not has_active_processes:
            for process_name, process in self.processes.items():
                if process.execution_type == 'frequent':
                    self.add_to_queue(process_name)
            #logging.info("Todos los procesos frecuentes añadidos a la cola para ejecución secuencial")
    
    def start_scheduler(self):
        """Inicia el scheduler que añade procesos a la cola cada minuto"""
        # Programar procesos frecuentes cada minuto
        schedule.every(50).minutes.do(self.schedule_frequent_processes)
        
        # Los procesos diarios ya están programados en setup_daily_schedules()
        
        frequent_count = sum(1 for p in self.processes.values() if p.execution_type == 'frequent')
        daily_count = sum(1 for p in self.processes.values() if p.execution_type == 'daily')
        
        #logging.info(f"Scheduler iniciado:")
        #logging.info(f"- {frequent_count} procesos frecuentes: cada 1 minuto (5 AM - 8 PM)")
        #logging.info(f"- {daily_count} procesos diarios: en horarios específicos")
        
        while True:
            schedule.run_pending()
            time.sleep(1)
    
    def start_web_server(self):
        """Inicia el servidor web"""
        #logging.info("Iniciando servidor web en puerto 7090")
        self.app.run(host='0.0.0.0', port=7092, debug=False, use_reloader=False)
    
    def run(self):
        """Ejecuta tanto el scheduler como el servidor web"""
        if not self.processes:
            logging.error("No hay procesos configurados. Verificar importaciones.")
            return
        
        # Iniciar el scheduler en un hilo separado
        scheduler_thread = threading.Thread(target=self.start_scheduler)
        scheduler_thread.daemon = True
        scheduler_thread.start()
        
        # Iniciar el servidor web en el hilo principal
        self.start_web_server()
    
    def __del__(self):
        """Limpieza al destruir el objeto"""
        self.queue_worker_running = False

if __name__ == "__main__":
    print("=== Multi-Sync Mixtos con Cola y Procesos Diarios maestro cliente parte1 ===")
    print("Horario procesos frecuentes: 5:00 AM - 8:00 PM")
    print("Procesos diarios: en horarios específicos")
    print("Modo: Ejecución secuencial en cola")
    print("Frecuencia frecuentes: Cada 1 minuto (después de completar cola)")
    print("Puerto web: 7092")
    print("Dashboard: http://localhost:7092")
    print("=========================================================")
    
    try:
        scheduler = MultiSyncScheduler()
        scheduler.run()
    except KeyboardInterrupt:
        print("\nScheduler detenido por el usuario")
    except Exception as e:
        print(f"Error crítico: {e}")
        logging.error(f"Error crítico en el scheduler: {e}")