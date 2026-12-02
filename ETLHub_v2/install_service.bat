@echo off
echo ============================================
echo   ETL Hub v2 - Instalador de Servicio Windows
echo ============================================
echo.

where nssm >nul 2>&1
if %ERRORLEVEL% NEQ 0 (
    echo [ERROR] NSSM no encontrado. Descargalo de https://nssm.cc/download
    echo Coloca nssm.exe en una carpeta que este en el PATH del sistema.
    pause
    exit /b 1
)

for /f "delims=" %%i in ('where node') do set NODE_PATH=%%i
if "%NODE_PATH%"=="" (
    echo [ERROR] Node.js no encontrado en el PATH.
    pause
    exit /b 1
)

set SERVICE_NAME=ETLHubV2
set SCRIPT_PATH=%~dp0src\server.js
set WORK_DIR=%~dp0
set LOG_DIR=%~dp0logs

if not exist "%LOG_DIR%" mkdir "%LOG_DIR%"

sc query %SERVICE_NAME% >nul 2>&1
if %ERRORLEVEL% EQU 0 (
    echo [INFO] El servicio %SERVICE_NAME% ya existe. Deteniendo...
    nssm stop %SERVICE_NAME%
    nssm remove %SERVICE_NAME% confirm
)

echo [INFO] Instalando servicio %SERVICE_NAME% con %NODE_PATH%...
nssm install %SERVICE_NAME% "%NODE_PATH%" "--no-warnings \"%SCRIPT_PATH%\""
nssm set %SERVICE_NAME% AppDirectory "%WORK_DIR%"
nssm set %SERVICE_NAME% Start SERVICE_AUTO_START
nssm set %SERVICE_NAME% AppStdout "%LOG_DIR%\etl_hub_v2_stdout.log"
nssm set %SERVICE_NAME% AppStderr "%LOG_DIR%\etl_hub_v2_stderr.log"
nssm set %SERVICE_NAME% AppRotateFiles 1
nssm set %SERVICE_NAME% AppRotateBytes 10485760
nssm set %SERVICE_NAME% Description "ETL Hub v2 - Orquestador Multi-Proceso de ETLs (Node.js)"

echo [INFO] Iniciando servicio %SERVICE_NAME%...
nssm start %SERVICE_NAME%

echo.
echo ============================================
echo   Servicio %SERVICE_NAME% instalado e iniciado
echo   Dashboard: http://localhost:6789
echo   Logs: %LOG_DIR%
echo ============================================
pause
