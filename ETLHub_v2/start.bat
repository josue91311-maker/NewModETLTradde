@echo off
cd /d "%~dp0"
echo Iniciando ETL Hub v2 (Node.js - Procesos Aislados)...
node --no-warnings src/server.js %*
pause
