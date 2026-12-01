@echo off
cd /d "C:\Users\nithi\Desktop\All Files\Coding\AeroWave"
start /B "" "venv\Scripts\python.exe" -m uvicorn main:app --host 127.0.0.1 --port 8000
timeout /t 2 /nobreak >nul
echo Starting public link for AeroWave... Copy the https://....trycloudflare.com link below!
if exist "cloudflared.exe" (
    "cloudflared.exe" tunnel --url http://127.0.0.1:8000
) else (
    cloudflared tunnel --url http://127.0.0.1:8000
)
