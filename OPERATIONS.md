# 运维使用指南

## 构建策略

项目使用 DockerHub 官方镜像 `python:3.11-slim-bookworm`，不再依赖第三方 Python 基础镜像。

国内环境构建时，默认通过 compose build args 使用阿里云 apt/pip 镜像加速：

```bash
APT_MIRROR=https://mirrors.aliyun.com/debian
PIP_INDEX_URL=https://mirrors.aliyun.com/pypi/simple/
PIP_TRUSTED_HOST=mirrors.aliyun.com
```

如需切换到清华源或公司内网源，直接在 `config/config.env` 或 shell 环境中覆盖上述变量。

## 启动

Linux/macOS：

```bash
./docker/scripts/start.sh
```

Windows：

```bat
docker\scripts\start.bat
```

启动脚本会自动优先使用新版 `docker compose`，旧环境回退到 `docker-compose`。

## 手动分析

当天分析：

```bash
docker compose -f docker/docker-compose.yml exec mysql-slowlog-analyzer /app/run-analysis.sh daily
```

最近 7 天：

```bash
docker compose -f docker/docker-compose.yml exec mysql-slowlog-analyzer /app/run-analysis.sh weekly
```

最近 30 天：

```bash
docker compose -f docker/docker-compose.yml exec mysql-slowlog-analyzer /app/run-analysis.sh monthly
```

每次分析会输出基础 CSV 和专业 TopN 优化表：

- `/app/output/slowlog_daily_YYYYMMDD.csv`
- `/app/output/slowlog_daily_topN_YYYYMMDD.csv`
- `/app/output/slowlog_daily_topN_YYYYMMDD.md`

如果配置了 `ES_HOST`，分析结果会同步写入 Elasticsearch；未配置时只输出本地报告，不会失败。

## 定时任务

容器启动时会前台运行 cron，并把 Docker 运行时环境写入 `/app/.container-env`，确保定时任务可以读取 `SLOWLOG_PATH`、`JOBS`、`ES_HOST` 等配置。

默认计划：

- 每天 02:00：当天慢日志
- 每周一 03:00：最近 7 天
- 每月 1 日 04:00：最近 30 天
- 每天 01:00：清理过期输出和日志

## 常见排障

查看容器日志：

```bash
docker compose -f docker/docker-compose.yml logs -f
```

查看 cron 是否运行：

```bash
docker compose -f docker/docker-compose.yml exec mysql-slowlog-analyzer pgrep -a cron
```

查看定时任务：

```bash
docker compose -f docker/docker-compose.yml exec mysql-slowlog-analyzer crontab -l
```

查看输出：

```bash
ls -lah output logs
```

构建慢时：

1. 确认 Docker Desktop/daemon 可访问 DockerHub。
2. 设置国内 Docker registry mirror（Docker daemon 层）。
3. 保留官方 Python 基础镜像，同时通过 `APT_MIRROR` 和 `PIP_INDEX_URL` 加速系统包和 Python 包。
4. 避免 `--no-cache`，让 requirements 层复用缓存。

## 安全和稳定性

- 慢日志目录只读挂载到 `/app/slowlogs:ro`。
- 输出和运行日志分别写入 `/app/output`、`/app/logs`。
- ES 密码不要提交到仓库，生产环境建议通过环境变量或密钥系统注入。
- 健康检查以 cron 进程为准，避免误判正在分析的短时 Python 进程。
