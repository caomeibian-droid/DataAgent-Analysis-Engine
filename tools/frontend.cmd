@echo off
cd /d "%~dp0..\data-agent-frontend-nuxt"
call pnpm dev --host 127.0.0.1 > ..\docs\audit-logs\local-frontend.log 2>&1
