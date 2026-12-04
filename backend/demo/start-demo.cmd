@echo off
rem Starts the ShadowBase backend and the dashboard in two windows (backend first).
rem Docker Desktop must already be running. Edit FRONTEND_DIR once.
set "FRONTEND_DIR=C:\path\to\shadowbase-dashboard"

pushd "%~dp0.."
set "BACKEND_DIR=%CD%"
popd

start "ShadowBase backend" /d "%BACKEND_DIR%" cmd /k mvnw.cmd spring-boot:run

echo Waiting for the backend on port 8080 (Ctrl+C to give up) ...
:wait
powershell -NoProfile -Command "try { $c = New-Object Net.Sockets.TcpClient('localhost',8080); $c.Close(); exit 0 } catch { exit 1 }"
if errorlevel 1 (
  timeout /t 3 /nobreak >nul
  goto wait
)

echo Backend is up. Starting the dashboard ...
start "ShadowBase dashboard" /d "%FRONTEND_DIR%" cmd /k npm run dev
