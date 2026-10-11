@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo 휴대폰 접속 모드(같은 와이파이)로 실행합니다.
python server.py --lan --open
pause
