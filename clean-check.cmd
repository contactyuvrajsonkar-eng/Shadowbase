@echo off
rem Clean-checkout build and test of Harsh_Deo. Docker Desktop must be running.
rem Writes clean-build-results.txt in the folder where you run it. Takes several minutes.
setlocal
set "REPO=https://github.com/contactyuvrajsonkar-eng/Shadowbase.git"
set "BRANCH=Harsh_Deo"
set "WORK=%TEMP%\shadowbase-clean-check"
set "OUT=%CD%\clean-build-results.txt"

if exist "%WORK%" rmdir /s /q "%WORK%"
git clone --branch %BRANCH% %REPO% "%WORK%"
if errorlevel 1 goto fail
pushd "%WORK%"

echo Clean checkout of %BRANCH% > "%OUT%"
git log -1 --oneline >> "%OUT%"
echo. >> "%OUT%"

echo === Root build: replay-mapper, cdc-consumer and backend (needs Docker), empty local Maven repository === >> "%OUT%"
call mvnw.cmd -B -Dmaven.repo.local="%WORK%\.m2-clean" test > "%WORK%\root.log" 2>&1
echo exit code: %errorlevel% >> "%OUT%"
findstr /C:"Tests run:" /C:"Reactor Summary" /C:"SUCCESS" /C:"FAILURE" /C:"BUILD" /C:"ERROR" "%WORK%\root.log" >> "%OUT%"

echo.
echo Done. Results are in %OUT%
echo The full logs are in %WORK%
goto end

:fail
echo The clone failed. Is Harsh_Deo pushed, and are you logged in to GitHub?

:end
endlocal
