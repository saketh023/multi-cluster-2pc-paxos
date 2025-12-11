@echo off
REM stop_servers.bat - Stop all Paxos server processes

echo Stopping all Paxos Banking servers...
echo ======================================

REM Kill all server processes
taskkill /FI "WINDOWTITLE eq Node 1*" /F 2>nul
taskkill /FI "WINDOWTITLE eq Node 2*" /F 2>nul
taskkill /FI "WINDOWTITLE eq Node 3*" /F 2>nul
taskkill /FI "WINDOWTITLE eq Node 4*" /F 2>nul
taskkill /FI "WINDOWTITLE eq Node 5*" /F 2>nul
taskkill /FI "WINDOWTITLE eq Node 6*" /F 2>nul
taskkill /FI "WINDOWTITLE eq Node 7*" /F 2>nul
taskkill /FI "WINDOWTITLE eq Node 8*" /F 2>nul
taskkill /FI "WINDOWTITLE eq Node 9*" /F 2>nul

REM Alternative: Kill all server.exe processes (more aggressive)
taskkill /IM server.exe /F 2>nul

echo All server processes terminated.
echo --------------------------------------
