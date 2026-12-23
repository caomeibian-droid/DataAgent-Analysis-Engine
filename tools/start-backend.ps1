$ErrorActionPreference='Stop'
$repo=Split-Path -Parent $PSScriptRoot
Set-Location $repo
if (-not (Test-Path '.local-runtime/dataagent.mv.db')) {throw 'Persistent database missing; refusing fresh initialization.'}
$config=(Join-Path $repo '.local-runtime/application-persistent.yml').Replace('\','/')
$runArgs="-Dspring-boot.run.arguments=--server.address=127.0.0.1 --spring.config.additional-location=file:$config"
mvn '-Dspotless.skip=true' '-Dmaven.repo.local=.audit-m2' -pl data-agent-management spring-boot:run '-Dspring-boot.run.profiles=h2' $runArgs
