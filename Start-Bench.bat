@echo off
setlocal
dotnet run --project "%~dp0src\PulseMq.Bench\PulseMq.Bench.csproj" -c Release -- 127.0.0.1 9100 2000 256
pause
endlocal
