#!/bin/bash
# -*- coding: utf-8 -*-
#===========================================
# 一键部署脚本 - 将本地项目上传到阿里云ECS
# 使用方法：
#   bash deploy_to_ecs.sh <ECS公网IP> [目标路径]
#
# 示例：
#   bash deploy_to_ecs.sh 47.100.xxx.xxx
#   bash deploy_to_ecs.sh 47.100.xxx.xxx /opt/my-project
#===========================================

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# 检查参数
if [ -z "$1" ]; then
    echo -e "${RED}错误: 请提供ECS公网IP地址${NC}"
    echo "使用方法: bash deploy_to_ecs.sh <ECS公网IP> [目标路径]"
    echo "示例: bash deploy_to_ecs.sh 47.100.xxx.xxx /opt/my-project"
    exit 1
fi

# 参数赋值
ECS_IP=$1
TARGET_PATH=${2:-/opt/smart-agriculture}
PROJECT_NAME="DSJ_QM"

# 获取当前脚本所在目录
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$SCRIPT_DIR"

echo -e "${GREEN}===========================================${NC}"
echo -e "${GREEN}   智慧农业大数据系统 - ECS一键部署${NC}"
echo -e "${GREEN}===========================================${NC}"
echo ""
echo -e "${YELLOW}ECS IP地址: ${NC}$ECS_IP"
echo -e "${YELLOW}目标路径:   ${NC}$TARGET_PATH"
echo -e "${YELLOW}项目目录:   ${NC}$PROJECT_DIR"
echo ""

# 检查项目目录是否存在
if [ ! -d "$PROJECT_DIR" ]; then
    echo -e "${RED}错误: 项目目录不存在: $PROJECT_DIR${NC}"
    exit 1
fi

# 确认部署
echo -e "${YELLOW}即将开始部署，是否继续？(y/n)${NC}"
read -r confirm
if [ "$confirm" != "y" ] && [ "$confirm" != "Y" ]; then
    echo "部署已取消"
    exit 0
fi

echo ""
echo -e "${GREEN}[1/4] 创建远程目录...${NC}"
ssh root@$ECS_IP "mkdir -p $TARGET_PATH"

echo ""
echo -e "${GREEN}[2/4] 上传项目文件...${NC}"
echo "正在上传项目到 $ECS_IP:$TARGET_PATH ..."

# 使用rsync进行增量同步（如果可用），否则使用scp
if command -v rsync &> /dev/null; then
    rsync -avz --progress \
        --exclude='__pycache__' \
        --exclude='*.pyc' \
        --exclude='.git' \
        --exclude='node_modules' \
        --exclude='logs' \
        --exclude='*.log' \
        "$PROJECT_DIR/" root@$ECS_IP:"$TARGET_PATH/"
else
    scp -r -p --progress \
        --exclude='__pycache__' \
        --exclude='*.pyc' \
        --exclude='.git' \
        --exclude='node_modules' \
        --exclude='logs' \
        "$PROJECT_DIR/" root@$ECS_IP:"$TARGET_PATH/"
fi

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ 项目文件上传成功${NC}"
else
    echo -e "${RED}✗ 项目文件上传失败${NC}"
    exit 1
fi

echo ""
echo -e "${GREEN}[3/4] 配置服务权限...${NC}"
ssh root@$ECS_IP "chmod +x $TARGET_PATH/*.sh $TARGET_PATH/**/*.sh 2>/dev/null || true"
echo -e "${GREEN}✓ 权限配置完成${NC}"

echo ""
echo -e "${GREEN}[4/4] 安装Python依赖...${NC}"
ssh root@$ECS_IP "cd $TARGET_PATH && pip install -q -r requirements.txt 2>/dev/null || pip3 install -q -r requirements.txt 2>/dev/null || true"
echo -e "${GREEN}✓ 依赖安装完成${NC}"

echo ""
echo -e "${GREEN}===========================================${NC}"
echo -e "${GREEN}   部署完成！${NC}"
echo -e "${GREEN}===========================================${NC}"
echo ""
echo -e "${YELLOW}下一步操作：${NC}"
echo ""
echo "1. 登录ECS服务器："
echo "   ssh root@$ECS_IP"
echo ""
echo "2. 进入项目目录："
echo "   cd $TARGET_PATH"
echo ""
echo "3. 修改配置文件（可选）："
echo "   vi config.py"
echo ""
echo "4. 启动所有服务："
echo "   ./manage-services.sh start"
echo ""
echo "5. 初始化数据库表："
echo "   ./manage-services.sh init-all"
echo ""
echo "6. 启动数据处理："
echo "   ./start-processing.sh start"
echo ""
echo "7. 访问Web界面："
echo "   Lambda架构: http://$ECS_IP:5000"
echo "   Flink架构:  http://$ECS_IP:5001"
echo ""
echo -e "${GREEN}===========================================${NC}"
