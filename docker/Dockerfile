# MySQL慢日志分析工具 - Docker镜像
# 使用 DockerHub 官方 Python 镜像；国内构建可通过 build args 配置 apt/pip 镜像加速。
FROM python:3.11-slim-bookworm

ARG APT_MIRROR=
ARG APT_SECURITY_MIRROR=
ARG PIP_INDEX_URL=https://pypi.org/simple
ARG PIP_TRUSTED_HOST=

# 设置工作目录
WORKDIR /app

# 安装系统依赖
RUN if [ -n "$APT_MIRROR" ]; then \
      sed -i "s|http://deb.debian.org/debian|$APT_MIRROR|g" /etc/apt/sources.list.d/debian.sources; \
    fi && \
    if [ -n "$APT_SECURITY_MIRROR" ]; then \
      sed -i "s|http://deb.debian.org/debian-security|$APT_SECURITY_MIRROR|g" /etc/apt/sources.list.d/debian.sources; \
    fi && \
    apt-get update && apt-get install -y --no-install-recommends \
    cron \
    tzdata \
    curl \
    ca-certificates \
    procps \
    && rm -rf /var/lib/apt/lists/*

# 设置时区为中国时间
ENV TZ=Asia/Shanghai
RUN ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone

# 复制依赖文件并安装Python包（使用阿里云PyPI镜像）
COPY requirements.txt .
RUN python -m pip install --no-cache-dir --upgrade pip && \
    if [ -n "$PIP_TRUSTED_HOST" ]; then \
      pip install --no-cache-dir -i "$PIP_INDEX_URL" --trusted-host "$PIP_TRUSTED_HOST" -r requirements.txt; \
    else \
      pip install --no-cache-dir -i "$PIP_INDEX_URL" -r requirements.txt; \
    fi

# 复制应用文件
COPY src/mysql_slowlog_analyzer.py .
COPY docker/scripts/docker-entrypoint.sh .
COPY docker/scripts/run-analysis.sh .
COPY config/crontab-config .

# 设置执行权限
RUN chmod +x docker-entrypoint.sh
RUN chmod +x run-analysis.sh
RUN chmod +x mysql_slowlog_analyzer.py

# 创建必要目录
RUN mkdir -p /app/logs /app/output /app/slowlogs

# 设置crontab
RUN crontab crontab-config

# 启动脚本
CMD ["./docker-entrypoint.sh"]
