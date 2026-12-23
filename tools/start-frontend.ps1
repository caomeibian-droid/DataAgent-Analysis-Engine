$ErrorActionPreference='Stop'
$repo=Split-Path -Parent $PSScriptRoot
Set-Location (Join-Path $repo 'data-agent-frontend-nuxt')
pnpm dev --host 127.0.0.1
