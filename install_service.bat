@echo off
echo ============================================
echo   ETL Hub - Instalador de Servicio Windows
echo ============================================
echo.

REM Verificar que NSSM existe
where nssm >nul 2>&1
if %ERRORLEVEL% NEQ 0 (
    echo [ERROR] NSSM no encontrado. Descargalo de https://nssm.cc/download
    echo Coloca nssm.exe en una carpeta que este en el PATH del sistema.
    pause
    exit /b 1
)

REM Configuracion - EDITAR ESTAS RUTAS
set SERVICE_NAME=ETLHub
set PYTHON_PATH=C:\Python311\python.exe
set SCRIPT_PATH=%~dp0etl_hub.py
set WORK_DIR=%~dp0
set LOG_DIR=%~dp0logs

REM Crear carpeta de logs si no existe
if not exist "%LOG_DIR%" mkdir "%LOG_DIR%"

REM Verificar si el servicio ya existe
sc query %SERVICE_NAME% >nul 2>&1
if %ERRORLEVEL% EQU 0 (
    echo [INFO] El servicio %SERVICE_NAME% ya existe. Deteniendo...
    nssm stop %SERVICE_NAME%
    nssm remove %SERVICE_NAME% confirm
    echo [INFO] Servicio anterior eliminado.
)

REM Instalar el servicio
echo [INFO] Instalando servicio %SERVICE_NAME%...
nssm install %SERVICE_NAME% "%PYTHON_PATH%" "%SCRIPT_PATH%"
nssm set %SERVICE_NAME% AppDirectory "%WORK_DIR%"
nssm set %SERVICE_NAME% Start SERVICE_AUTO_START
nssm set %SERVICE_NAME% AppStdout "%LOG_DIR%\etl_hub_stdout.log"
nssm set %SERVICE_NAME% AppStderr "%LOG_DIR%\etl_hub_stderr.log"
nssm set %SERVICE_NAME% AppRotateFiles 1
nssm set %SERVICE_NAME% AppRotateBytes 10485760
nssm set %SERVICE_NAME% Description "ETL Hub - Orquestador centralizado de ETLs"

REM Iniciar el servicio
echo [INFO] Iniciando servicio %SERVICE_NAME%...
nssm start %SERVICE_NAME%

echo.
echo ============================================
echo   Servicio %SERVICE_NAME% instalado e iniciado
echo   Dashboard: http://localhost:8080
echo   Logs: %LOG_DIR%
echo ============================================
pause
