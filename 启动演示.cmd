@echo off
setlocal
pushd "%~dp0" || goto failed
wsl.exe --distribution Ubuntu --exec bash tools/start_demo.sh
set "result=%ERRORLEVEL%"
popd
if "%result%"=="0" exit /b 0
echo.
echo Demo startup failed or exited with an error. See the output above.
pause
exit /b %result%

:failed
echo Could not open the project directory.
pause
exit /b 1
