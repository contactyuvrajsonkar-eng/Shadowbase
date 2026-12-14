@echo off
rem Starts the ShadowBase backend and the dashboard in two windows (backend first).
rem Docker Desktop must already be running. Edit FRONTEND_DIR once.
set "FRONTEND_DIR=C:\path\to\shadowbase-dashboard"

pushd "%~dp0..\.."
set "ROOT_DIR=%CD%"
popd

start "ShadowBase backend" /d "%ROOT_DIR%" cmd /k mvnw.cmd -pl backend -am spring-boot:run

echo Waiting for the backend on http://localhost:8080/api/v1/health (Ctrl+C to give up) ...
:wait
powershell -NoProfile -Command "try { $r = Invoke-RestMethod -Uri 'http://localhost:8080/api/v1/health' -TimeoutSec 2; if ($r.status -eq 'UP') { exit 0 } else { exit 1 } } catch { exit 1 }"
if errorlevel 1 (
  timeout /t 3 /nobreak >nul
  goto wait
)

echo Backend is up. Starting the dashboard ...
start "ShadowBase dashboard" /d "%FRONTEND_DIR%" cmd /k npm run dev
