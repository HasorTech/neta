@echo off
setlocal EnableDelayedExpansion
set /p "message=" || exit /b 1
echo echo:!message!
>&2 echo done
exit /b 0
