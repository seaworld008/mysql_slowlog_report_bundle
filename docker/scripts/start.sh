#!/bin/bash

# MySQL慢日志分析工具 - 快速启动脚本

set -e

echo "========================================="
echo "MySQL慢日志分析工具 - Docker部署"
echo "========================================="

# 切换到项目根目录
cd "$(dirname "$0")/../.."

# 创建必要的目录
echo "创建目录结构..."
mkdir -p slowlogs output logs

# 检查慢日志文件
if [ ! "$(ls -A slowlogs 2>/dev/null)" ]; then
    echo "⚠️  警告: slowlogs目录为空"
    echo "   请将MySQL慢日志文件放入 ./slowlogs/ 目录"
    echo "   例如: cp /var/log/mysql/slow.log ./slowlogs/"
fi

# 检查配置文件
if [ ! -f "config/config.env" ]; then
    echo "❌ 错误: 请先配置config/config.env文件"
    echo "   请创建config/config.env并配置慢日志路径、TOP数量和可选ES参数"
    exit 1
fi

# 检查Docker
if ! command -v docker &> /dev/null; then
    echo "❌ 错误: 请先安装Docker"
    exit 1
fi

if docker compose version >/dev/null 2>&1; then
    COMPOSE="docker compose"
elif command -v docker-compose >/dev/null 2>&1; then
    COMPOSE="docker-compose"
else
    echo "❌ 错误: 请先安装Docker Compose"
    exit 1
fi

# 显示配置信息
echo ""
echo "目录结构："
echo "├── slowlogs/        # 慢日志文件目录"
echo "├── output/          # 分析结果输出目录"
echo "├── logs/            # 运行日志目录"
echo "├── config/          # 配置文件目录"
echo "│   └── config.env   # ES配置文件"
echo "└── docker/          # Docker配置目录"

# 构建并启动服务
echo ""
echo "构建Docker镜像..."
$COMPOSE -f docker/docker-compose.yml build

echo ""
echo "启动服务..."
$COMPOSE -f docker/docker-compose.yml up -d

# 等待服务启动
echo ""
echo "等待服务启动..."
sleep 5

# 检查服务状态
echo ""
echo "服务状态："
$COMPOSE -f docker/docker-compose.yml ps

# 显示访问信息
echo ""
echo "========================================="
echo "🎉 部署完成！"
echo "========================================="
echo ""
echo "📋 定时任务："
echo "- 每天2点: 分析当天数据，TOP 30写入ES"
echo "- 每周一3点: 分析最近7天，TOP 30写入ES"
echo "- 每月1号4点: 分析最近30天，TOP 50写入ES"

echo ""
echo "📁 目录说明："
echo "- 慢日志文件: ./slowlogs/*.log"
echo "- 分析结果: ./output/"
echo "- 运行日志: ./logs/"

echo ""
echo "🔧 常用命令："
echo "- 查看实时日志: $COMPOSE -f docker/docker-compose.yml logs -f"
echo "- 停止服务: $COMPOSE -f docker/docker-compose.yml down"
echo "- 重启服务: $COMPOSE -f docker/docker-compose.yml restart"
echo "- 手动执行当天分析: $COMPOSE -f docker/docker-compose.yml exec mysql-slowlog-analyzer /app/run-analysis.sh daily"
echo "- 手动执行专业Top30: $COMPOSE -f docker/docker-compose.yml exec mysql-slowlog-analyzer /app/run-analysis.sh daily"
echo ""
echo "🚀 国内构建加速："
echo "- 默认使用 DockerHub 官方 python 镜像 + 阿里云 apt/pip 镜像参数"
echo "- 可通过 APT_MIRROR/PIP_INDEX_URL/PIP_TRUSTED_HOST 覆盖"

echo ""
echo "📊 ES数据将写入索引: mysql-slowlog-YYYY.MM.DD"
echo "========================================="
