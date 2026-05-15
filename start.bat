@echo off
REM ================================================================
REM  DistribDB — Start All Nodes (Windows)
REM  Run this from the project root: New folder (2)\
REM ================================================================

REM ── Defaults — change these to match your MySQL setup ──────────
set "META_DB_USER=root"
set "META_DB_PASS=YourMySQLPassword"
set "META_DB_HOST=127.0.0.1"
set "META_DB_PORT=3306"
set "META_DB_NAME=distributed_meta"

set "MASTER_API_TOKEN=master-secret-token"
set "CLIENT_API_KEY=client-api-key"

set "SLAVE_NODES=slave1=https://127.0.0.1:8001,slave2=https://127.0.0.1:8002,slave3=https://127.0.0.1:8003"

REM ── Slave shared config ────────────────────────────────────────
set "SLAVE_DB_USER=root"
set "SLAVE_DB_PASS=YourMySQLPassword"
set "SLAVE_DB_HOST=127.0.0.1"
set "SLAVE_DB_PORT=3306"

REM ── FIX #8 & #9: Generate self-signed TLS certificate if missing
REM    Requires OpenSSL installed (comes with Git for Windows)
REM ─────────────────────────────────────────────────────────────
if not exist "cert.pem" (
    echo [DistribDB] Generating self-signed TLS certificate...
    openssl req -x509 -newkey rsa:2048 -keyout key.pem -out cert.pem -days 365 -nodes -subj "/CN=localhost" 2>nul
    if errorlevel 1 (
        echo [DistribDB] WARNING: OpenSSL not found — running WITHOUT TLS.
        echo             Install Git for Windows to get OpenSSL, then re-run.
        set "TLS_CERT_FILE="
        set "TLS_KEY_FILE="
    ) else (
        echo [DistribDB] TLS certificate generated: cert.pem / key.pem
        set "TLS_CERT_FILE=cert.pem"
        set "TLS_KEY_FILE=key.pem"
    )
) else (
    echo [DistribDB] Found existing TLS certificate.
    set "TLS_CERT_FILE=cert.pem"
    set "TLS_KEY_FILE=key.pem"
)

echo [DistribDB] Building binaries...
go build -o master.exe ./cmd/master
go build -o slave.exe  ./cmd/slave
go build -o gateway.exe ./cmd/gateway
echo [DistribDB] Build complete.

REM ── Launch Slave 1 ─────────────────────────────────────────────
start "Slave-1" cmd /k "set NODE_ID=slave1&set SLAVE_ADDR=:8001&set SLAVE_DB_NAME=slave1_db&set TLS_CERT_FILE=%TLS_CERT_FILE%&set TLS_KEY_FILE=%TLS_KEY_FILE%&slave.exe"

REM ── Launch Slave 2 ─────────────────────────────────────────────
start "Slave-2" cmd /k "set NODE_ID=slave2&set SLAVE_ADDR=:8002&set SLAVE_DB_NAME=slave2_db&set TLS_CERT_FILE=%TLS_CERT_FILE%&set TLS_KEY_FILE=%TLS_KEY_FILE%&slave.exe"

REM ── Launch Slave 3 ─────────────────────────────────────────────
start "Slave-3" cmd /k "set NODE_ID=slave3&set SLAVE_ADDR=:8003&set SLAVE_DB_NAME=slave3_db&set TLS_CERT_FILE=%TLS_CERT_FILE%&set TLS_KEY_FILE=%TLS_KEY_FILE%&slave.exe"

timeout /t 2 /nobreak >nul

REM ── Launch Master ──────────────────────────────────────────────
start "Master" cmd /k "set MASTER_ADDR=:8000&set TLS_CERT_FILE=%TLS_CERT_FILE%&set TLS_KEY_FILE=%TLS_KEY_FILE%&master.exe"

timeout /t 2 /nobreak >nul

REM ── Launch Gateway (HTTPS on 9000, HTTP redirect on 80) ────────
start "Gateway" cmd /k "set GATEWAY_ADDR=:9000&set MASTER_URL=https://127.0.0.1:8000&set TLS_CERT_FILE=%TLS_CERT_FILE%&set TLS_KEY_FILE=%TLS_KEY_FILE%&gateway.exe"

echo.
echo [DistribDB] All nodes started!
if defined TLS_CERT_FILE (
    echo   Gateway  HTTPS  : https://127.0.0.1:9000
    echo   Gateway  HTTP   : http://127.0.0.1  ^(redirects to HTTPS^)
    echo   Master         : https://127.0.0.1:8000
    echo   Slave 1        : https://127.0.0.1:8001
    echo   Slave 2        : https://127.0.0.1:8002
    echo   Slave 3        : https://127.0.0.1:8003
    echo.
    echo NOTE: Browser will warn about self-signed cert — click "Advanced" then "Proceed".
) else (
    echo   Gateway  HTTP   : http://127.0.0.1:9000  ^(no TLS^)
    echo   Master         : http://127.0.0.1:8000
    echo   Slave 1        : http://127.0.0.1:8001
    echo   Slave 2        : http://127.0.0.1:8002
    echo   Slave 3        : http://127.0.0.1:8003
)
echo.
pause
