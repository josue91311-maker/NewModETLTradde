# 🚀 ETL Hub - Orquestador Centralizado de ETLs

ETL Hub unifica todos los procesos ETL de sincronización (SQL Server ➔ MongoDB) en un **único servicio Windows** con panel de control web, scheduling avanzado con APScheduler, persistencia en SQLite y pool de conexiones optimizado.

---

## 📁 Estructura del Proyecto

```text
ETLHub/
├── etl_hub.py             # Punto de entrada principal (Inicia Scheduler + Flask Dashboard)
├── etl_config.yaml        # Configuración central (Conexiones, grupos, horarios, ETLs)
├── etl_executor.py        # Motor de ejecución dinámica (Importa y ejecuta ETLs)
├── etl_models.py          # Base de datos SQLite para historial y estados
├── etl_dashboard.py       # Interfaz Web interactiva (Bootstrap 5) y API REST
├── connection_pool.py     # Pool de conexiones compartido (ODBC + PyMongo)
├── etl_base.py            # Clase base / plantilla opcional para nuevos ETLs
├── install_service.bat    # Script para instalar como Servicio de Windows (NSSM)
└── requirements.txt       # Dependencias necesarias
```

---

## ⚡ 1. Instalación y Puesta en Marcha

### Requisitos:
- Python 3.10 o superior instalado en el servidor.
- Driver ODBC de SQL Server instalado (`ODBC Driver 17 for SQL Server` o `SQL Server`).

### Paso 1: Instalar dependencias
Abre una terminal (PowerShell o CMD) en la carpeta `ETLHub` y ejecuta:
```bash
pip install -r requirements.txt
```

### Paso 2: Ejecución Directa (Modo Consola / Pruebas)
Para probar el orquestador:
```bash
python etl_hub.py
```
O especificando un puerto diferente si lo deseas:
```bash
python etl_hub.py --port 8080
```

Accede al dashboard en tu navegador:
👉 **`http://localhost:8080`**

---

## 🪟 2. Instalación como Servicio de Windows

Para que el orquestador se ejecute automáticamente al encender el servidor y funcione en segundo plano sin ventanas abiertas:

1. Descarga **[NSSM (Non-Sucking Service Manager)](https://nssm.cc/download)** y coloca `nssm.exe` en tu `PATH` o en `C:\Windows\System32`.
2. Edita `install_service.bat` si la ruta a tu `python.exe` es distinta a `C:\Python311\python.exe`.
3. Haz clic derecho sobre **`install_service.bat`** y selecciona **"Ejecutar como Administrador"**.

Comandos útiles de Windows Service:
- **Iniciar:** `net start ETLHub`
- **Detener:** `net stop ETLHub`
- **Ver estado:** `sc query ETLHub`
- **Logs:** Los logs se guardan automáticamente en la carpeta `logs/`.

---

## ⚙️ 3. ¿Cómo configurar o modificar horarios?

Todo se controla desde **`etl_config.yaml`**. No necesitas modificar código Python.

### Tipos de Programación disponibles:

#### A. Por Intervalo con rango de horario:
```yaml
  tiendas_clientes:
    display_name: "Tiendas - Clientes"
    group: tiendas
    module: C_1_Tiendas_Clientes
    class: ClienteSyncRadar
    method: ejecutar_sincronizacion
    enabled: true
    schedule:
      type: interval
      every_minutes: 2
      active_hours: ["05:00", "21:00"]   # Solo corre entre 5:00 AM y 9:00 PM
```

#### B. Horas fijas específicas en el día:
```yaml
  precios_mixtos:
    display_name: "Precios Mixtos"
    group: carga_extra
    module: carga_precios_mixtos_reemplazar
    class: null
    method: etl_process_lista_precios_complete_refresh
    enabled: true
    schedule:
      type: fixed_times
      times: ["05:20", "08:20", "12:20", "15:15", "18:15"]
```

#### C. Expresión Cron (Diario, Semanal, etc.):
```yaml
  stock:
    display_name: "Stock Nestlé/Radar"
    group: carga_extra
    module: cargar_data_stock
    class: null
    method: etl_process_stock
    enabled: true
    schedule:
      type: cron
      expression: "30 4 * * *"          # A las 4:30 AM todos los días
```

> 💡 **Aplicar cambios:** Tras modificar el archivo `etl_config.yaml`, simplemente haz clic en el botón **"🔄 Recargar Config"** en el dashboard web y los nuevos horarios se aplicarán de inmediato sin reiniciar el servicio.

---

## 🆕 4. ¿Cómo agregar un ETL nuevo? (Solo 3 pasos)

### Paso 1: Crea tu archivo ETL (ejemplo: `mi_nuevo_etl.py`)
```python
def mi_funcion_etl():
    # Tu lógica de extracción y carga
    print("Sincronización ejecutada")
```
*(Opcionalmente puedes heredar de `etl_base.ETLBase` si deseas usar el pool de conexiones automático).*

### Paso 2: Agrégalo en `etl_config.yaml`
```yaml
etls:
  mi_proceso_nuevo:
    display_name: "Mi Nuevo Proceso ETL"
    group: carga_extra
    module: mi_nuevo_etl
    class: null                       # O el nombre de la clase si tiene una
    method: mi_funcion_etl
    enabled: true
    schedule:
      type: interval
      every_minutes: 15
      active_hours: ["06:00", "20:00"]
```

### Paso 3: Recarga
Haz clic en **"🔄 Recargar Config"** en el Dashboard Web. ¡Ya estará programado y visible!

---

## 🎯 5. Funciones del Dashboard Web

- **Estado en tiempo real:** Indicadores visuales (Verde = Ejecutando, Azul = Listo, Rojo = Error, Gris = Desactivado).
- **Ejecución manual a demanda:** Botón `▶ Ejecutar` para forzar la ejecución de cualquier ETL en cualquier momento.
- **Activar / Desactivar en caliente:** Botón `⏸ Desactivar / ▶ Activar` para pausar un ETL temporalmente sin borrar su configuración.
- **Filtros por Grupo:** Visualiza y gestiona procesos por categorías (`tiendas`, `vistas_generales`, `carga_extra`, `mixtos`, `maestros`, `promociones`).
- **Historial de Ejecuciones:** Registra hora de inicio, duración en segundos, estado y si fue disparado por cron o manual.
