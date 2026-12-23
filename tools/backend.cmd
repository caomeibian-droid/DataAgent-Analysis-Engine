@echo off
cd /d "%~dp0.."
call mvn -Dspotless.skip=true -Dmaven.repo.local=.audit-m2 -pl data-agent-management spring-boot:run -Dspring-boot.run.profiles=h2 "-Dspring-boot.run.arguments=--server.address=127.0.0.1 --spring.config.additional-location=file:../.local-runtime/application-persistent.yml" > docs\audit-logs\local-backend.log 2>&1
