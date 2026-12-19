@echo off
setlocal
dotnet run --project "%~dp0src\PulseMq.Server\PulseMq.Server.csproj" -c Release
endlocal
