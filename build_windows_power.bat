@echo off
setlocal

set "ROOT_DIR=%~dp0"
set "VENV_DIR=%ROOT_DIR%.venv-windows"
if defined S3ORG_VENV_DIR set "VENV_DIR=%S3ORG_VENV_DIR%"
set "PYINSTALLER=%VENV_DIR%\Scripts\pyinstaller.exe"
set "PYTHON_EXE=%VENV_DIR%\Scripts\python.exe"

set "ICON_PATH=%ROOT_DIR%s3organizer.ico"

if not exist "%PYINSTALLER%" (
  if not exist "%PYTHON_EXE%" (
    echo Creating Windows venv at %VENV_DIR%
    py -3.12 -m venv "%VENV_DIR%" || exit /b 1
  )
  echo Installing Windows build dependencies...
  "%PYTHON_EXE%" -m pip install --upgrade pip || exit /b 1
  "%PYTHON_EXE%" -m pip install -r "%ROOT_DIR%s3_copy_desktop_app\requirements.txt" pyinstaller pillow || exit /b 1
)

cd /d "%ROOT_DIR%"

if not exist "%ICON_PATH%" (
  echo Generating Windows icon...
  "%PYTHON_EXE%" "%ROOT_DIR%generate_windows_icon.py" || exit /b 1
)

set "ICON_ARGS="
if exist "%ICON_PATH%" set "ICON_ARGS=--icon %ICON_PATH%"
"%PYTHON_EXE%" packaging\release_metadata.py PowerS3Browser windows build-metadata\PowerS3Browser-version.txt || exit /b 1

"%PYINSTALLER%" ^
  --noconfirm ^
  --windowed ^
  --name "PowerS3Browser" ^
  --version-file build-metadata\PowerS3Browser-version.txt ^
  --collect-submodules keyring.backends ^
  --collect-data keyring ^
  --collect-data certifi ^
  --collect-all openpyxl ^
  --hidden-import tkinter ^
  --hidden-import certifi ^
  --hidden-import openpyxl ^
  %ICON_ARGS% ^
  power_s3_browser_launcher.py || exit /b 1

"%PYTHON_EXE%" packaging\release_metadata.py PowerS3Browser portable dist\PowerS3Browser || exit /b 1
set "S3_APP_VERIFY_IMPORTS=1"
start /wait "" dist\PowerS3Browser\PowerS3Browser.exe || exit /b 1
set "S3_APP_VERIFY_IMPORTS="
set "S3_APP_VERIFY_TK_STARTUP=1"
start /wait "" dist\PowerS3Browser\PowerS3Browser.exe || exit /b 1
set "S3_APP_VERIFY_TK_STARTUP="

if exist "%ROOT_DIR%dist\PowerS3Browser" (
  powershell -NoProfile -Command "Compress-Archive -Path '%ROOT_DIR%dist\PowerS3Browser\*' -DestinationPath '%ROOT_DIR%dist\PowerS3Browser-windows.zip' -Force" || exit /b 1
)

"%PYTHON_EXE%" packaging\verify_release.py verify PowerS3Browser windows x64 dist\PowerS3Browser-windows.zip || exit /b 1

echo Build complete: %ROOT_DIR%dist\PowerS3Browser\PowerS3Browser.exe
if exist "%ROOT_DIR%dist\PowerS3Browser-windows.zip" echo Packaged zip: %ROOT_DIR%dist\PowerS3Browser-windows.zip
