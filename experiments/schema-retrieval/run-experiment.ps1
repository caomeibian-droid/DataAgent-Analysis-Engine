param([switch]$StopAfterDatabaseCheck)
$ErrorActionPreference = 'Stop'
$experimentRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
python (Join-Path $experimentRoot 'verify_dataset.py')
if ($LASTEXITCODE -ne 0) { throw 'Golden dataset validation failed' }
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw 'Docker CLI is unavailable. No database or model benchmark was executed.'
}
docker compose -f (Join-Path $experimentRoot 'docker-compose.yml') up -d --wait
if ($LASTEXITCODE -ne 0) { throw 'Isolated PostgreSQL container failed to start' }
docker compose -f (Join-Path $experimentRoot 'docker-compose.yml') exec -T postgres psql -U commerce_lab -d commerce_lab -v ON_ERROR_STOP=1 -c 'SELECT COUNT(*) AS table_count FROM information_schema.tables WHERE table_schema=''public'' AND table_type=''BASE TABLE'';'
if ($LASTEXITCODE -ne 0) { throw 'Schema verification failed' }
if ($StopAfterDatabaseCheck) { return }
Write-Host 'Database ready. Reuse the existing DashScope embedding configuration after isolated schema initialization and a cost estimate.'
