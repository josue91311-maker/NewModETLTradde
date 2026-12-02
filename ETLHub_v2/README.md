# 🚀 ETL Hub v2 — Orquestador Multi-Proceso de Alta Concurrencia

**ETL Hub v2** reemplaza el núcleo monolítico con hilos de Python/Flask por un **motor asíncrono en Node.js (v22+)** que ejecuta cada ETL en un **proceso aislado del sistema operativo (PID dedicado)**, con base de datos **SQLite en modo WAL** y monitoreo en **tiempo real vía Server-Sent Events (SSE)**.

---

## 🔧 ¿Por qué se trababa la versión anterior y cómo lo soluciona v2?

| Problema en v1 (Python + Flask + Threads) | Solución en v2 (Node.js + Procesos OS Aislados) |
|---|---|
| Todos los ETLs corrían en **hilos dentro del mismo proceso** (contención del GIL). | Cada ETL corre en su **propio proceso aislado del SO (PID independiente)**. |
| `sys.stdout` global se sobrescribía entre hilos concurrentes, mezclando logs y bloqueando hilos. | Cada proceso tiene sus propios streams `stdout`/`stderr` capturados en tiempo real sin interferencias. |
| `importlib.reload()` con lock global bloqueaba la ejecución simultánea. | Cada proceso importa limpiamente su módulo al iniciar y libera toda la memoria/sockets al terminar. |
| Un ETL colgado en SQL Server o MongoDB no se podía matar (hilos bloqueados para siempre). | Botón **⏹ Detener Proceso** en vivo (`taskkill /T /F`) + **Timeout automático configurable**. |
| Flask dev server + SQLite lock congelaban la interfaz web cuando corrían varios ETLs. | Node.js no bloqueante + **SQLite WAL** (`busy_timeout=5000`) = Dashboard instantáneo siempre. |
| Había que esperar a que terminara el ETL para ver los logs. | **Consola en tiempo real (SSE)** línea por línea mientras el proceso corre. |

---

## 📁 Estructura del Proyecto

```text
ETLHub_v2/
├── package.json            # Dependencias ligeras (express, js-yaml)
├── etl_config.yaml         # Misma configuración YAML (15 ETLs, conexiones, grupos)
├── start.bat               # Inicio rápido con 1 clic
├── install_service.bat     # Instalador como Servicio de Windows (NSSM)
├── runner/
│   └── etl_runner.py       # Worker Python aislado (ejecuta 1 ETL por proceso)
├── src/
│   ├── server.js           # Servidor HTTP, API REST y SSE
│   ├── executor.js         # Gestor de procesos OS, colas por grupo, timeouts y cancelación
│   ├── scheduler.js        # Planificador (interval + active_hours, cron, fixed_times) en America/Lima
│   ├── db.js               # SQLite WAL (node:sqlite nativo, sin compilación C++)
│   ├── config.js           # Lectura/escritura YAML y resolución automática de rutas ../jobs
│   └── events.js           # Bus de eventos SSE en tiempo real
└── public/
    ├── index.html          # Centro de Control moderno (100% offline, sin CDNs externos)
    ├── styles.css          # Tema Oscuro / Claro responsive
    └── app.js              # Lógica reactiva en tiempo real
```

---

## ⚡ Cómo Ejecutar

### 1. Modo Consola (Directo)
Haz doble clic en `start.bat` o ejecuta desde terminal:
```bash
cd ETLHub_v2
npm start
```
O con un puerto diferente:
```bash
node --no-warnings src/server.js --port 7000
```
Abre en tu navegador: **`http://localhost:6789`**

### 2. Como Servicio de Windows
Haz clic derecho en **`install_service.bat`** ➔ **Ejecutar como Administrador** (requiere `nssm` en el PATH).

---

## ✨ Funcionalidades Incluidas (100% paridad + mejoras)

- **100% compatible con todos tus scripts en `../jobs/`** (Tiendas, Mixtos, Maestros, Cargas Extra, Promociones, Cargas Independientes).
- **Monitoreo en Tiempo Real (SSE):** Indicador de procesos activos con PID, cronómetro en vivo y consola streaming línea por línea.
- **Control de Concurrencia por Grupo en Caliente:** Cambia entre modo `Paralelo (máx N)` y `Secuencial (1)` desde el dashboard; los procesos excedentes entran ordenadamente en cola visible.
- **Cancelación Inmediata:** Detén cualquier proceso colgado o quítalo de la cola con un clic.
- **Acciones por Grupo:** Ejecutar todos los activos de un grupo, activar todos o pausar todos.
- **Búsqueda y Filtros Avanzados:** Filtra procesos por texto, grupo o estado; filtra historial por fechas, ETL específico o estado.
- **Gestión Completa:** Editar horarios (`interval`, `fixed_times`, `cron`), ver próxima ejecución con cuenta regresiva, editar MongoDB/puerto/timeout, recargar YAML en caliente, purgar historial por antigüedad o por job, tema Oscuro/Claro.
