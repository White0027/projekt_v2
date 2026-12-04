@echo off
chcp 65001 >nul
cd /d "%~dp0"

if not exist ".venv\Scripts\python.exe" (
    echo Vytvarim virtualni prostredi .venv...
    python -m venv .venv
    if errorlevel 1 (
        echo CHYBA: Python nebyl nalezen v PATH. Nainstaluj Python 3.12+.
        pause
        exit /b 1
    )
    echo Instaluji knihovny z requirements.txt...
    ".venv\Scripts\python.exe" -m pip install --upgrade pip
    ".venv\Scripts\python.exe" -m pip install -r requirements.txt
    if errorlevel 1 (
        echo CHYBA: Instalace knihoven selhala.
        pause
        exit /b 1
    )
)

start "" /b powershell -NoProfile -WindowStyle Hidden -Command "for($i=0;$i -lt 100;$i++){try{$r=Invoke-WebRequest -UseBasicParsing -Uri 'http://127.0.0.1:8000/' -TimeoutSec 1;if($r.StatusCode -eq 200){Start-Process 'http://127.0.0.1:8000';break}}catch{};Start-Sleep -Milliseconds 300}"
".venv\Scripts\python.exe" -m uvicorn main:app --host 127.0.0.1 --port 8000
