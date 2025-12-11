@echo off
REM start_servers.bat - Start all 9 Paxos servers in separate windows

echo Starting Server Nodes...
echo ================================

REM Cluster 1 (Nodes 1-3)
echo Starting Cluster 1...
start "Node 1 C1" cmd /k "bin\server.exe 1"
timeout /t 2 /nobreak >nul
start "Node 2 C1" cmd /k "bin\server.exe 2"
timeout /t 1 /nobreak >nul
start "Node 3 C1" cmd /k "bin\server.exe 3"
timeout /t 1 /nobreak >nul

REM Cluster 2 (Nodes 4-6)
echo Starting Cluster 2...
start "Node 4 C2" cmd /k "bin\server.exe 4"
timeout /t 1 /nobreak >nul
start "Node 5 C2" cmd /k "bin\server.exe 5"
timeout /t 1 /nobreak >nul
start "Node 6 C2" cmd /k "bin\server.exe 6"
timeout /t 1 /nobreak >nul

REM Cluster 3 (Nodes 7-9)
echo Starting Cluster 3...
start "Node 7 C3" cmd /k "bin\server.exe 7"
timeout /t 1 /nobreak >nul
start "Node 8 C3" cmd /k "bin\server.exe 8"
timeout /t 1 /nobreak >nul
start "Node 9 C3" cmd /k "bin\server.exe 9"
echo.
echo ---------------------------------
echo All 9 servers started!
echo.
echo Cluster 1: Nodes 1-3 (ports 9001-9003)
echo Cluster 2: Nodes 4-6 (ports 9004-9006)
echo Cluster 3: Nodes 7-9 (ports 9007-9009)
echo ---------------------------------
