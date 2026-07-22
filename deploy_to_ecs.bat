@echo off
chcp 65001 > nul
REM -*- coding: utf-8 -*-
REM===========================================
REM 一键部署脚本 - 将本地项目上传到阿里云ECS (Windows版)
REM 使用方法：
REM   deploy_to_ecs.bat <ECS公网IP> [目标路径]
REM
REM 示例：
REM   deploy_to_ecs.bat 47.100.xxx.xxx
REM   deploy_to_ecs.bat 47.100.xxx.xxx C:\opt\my-project
REM===========================================

echo.
echo ===========================================
echo    智慧农业大数据系统 - ECS一键部署
echo ===========================================
echo.

REM 检查参数
if "%1"=="" (
    echo [错误] 请提供ECS公网IP地址
    echo 使用方法: deploy_to_ecs.bat ^<ECS公网IP^> [目标路径]
    echo 示例: deploy_to_ecs.bat 47.100.xxx.xxx
    exit /b 1
)

set ECS_IP=%1
set TARGET_PATH=%2
if "%TARGET_PATH%"=="" set TARGET_PATH=C:\opt\smart-agriculture

REM 获取当前脚本所在目录
set SCRIPT_DIR=%~dp0
set PROJECT_DIR=%SCRIPT_DIR%

echo [信息] ECS IP地址: %ECS_IP%
echo [信息] 目标路径: %TARGET_PATH%
echo [信息] 项目目录: %PROJECT_DIR%
echo.

REM 确认部署
set /p confirm="即将开始部署，是否继续？(y/n): "
if /i not "%confirm%"=="y" (
    echo 部署已取消
    exit /b 0
)

echo.
echo [1/4] 创建远程目录...
plink -batch root@%ECS_IP% "mkdir -p %TARGET_PATH%"

echo.
echo [2/4] 上传项目文件...
echo 正在上传项目到 %ECS_IP%:%TARGET_PATH% ...

REM 使用pscp上传（需要安装PuTTY）
if exist "C:\Program Files\PuTTY\pscp.exe" (
    "C:\Program Files\PuTTY\pscp.exe" -r -p -batch "%PROJECT_DIR%*" root@%ECS_IP%:"%TARGET_PATH%\"
) else if exist "C:\Program Files (x86)\PuTTY\pscp.exe" (
    "C:\Program Files (x86)\PuTTY\pscp.exe" -r -p -batch "%PROJECT_DIR%*" root@%ECS_IP%:"%TARGET_PATH%\"
) else (
    echo [警告] 未找到pscp.exe，请手动上传项目到 %ECS_IP%:%TARGET_PATH%
)

echo.
echo [3/4] 配置服务权限...
plink -batch root@%ECS_IP% "chmod +x %TARGET_PATH%/*.sh 2>nul || true"

echo.
echo [4/4] 安装Python依赖...
plink -batch root@%ECS_IP% "cd %TARGET_PATH% && pip install -q -r requirements.txt 2>nul || pip3 install -q -r requirements.txt 2>nul || echo [警告] 依赖安装可能失败"

echo.
echo ===========================================
echo    部署完成！
echo ===========================================
echo.
echo 下一步操作：
echo.
echo 1. 登录ECS服务器：
echo    ssh root@%ECS_IP%
echo.
echo 2. 进入项目目录：
echo    cd %TARGET_PATH%
echo.
echo 3. 修改配置文件（可选）：
echo    vi config.py
echo.
echo 4. 启动所有服务：
echo    ./manage-services.sh start
echo.
echo 5. 初始化数据库表：
echo    ./manage-services.sh init-all
echo.
echo 6. 启动数据处理：
echo    ./start-processing.sh start
echo.
echo 7. 访问Web界面：
echo    Lambda架构: http://%ECS_IP%:5000
echo    Flink架构:  http://%ECS_IP%:5001
echo.
echo ===========================================

pause
