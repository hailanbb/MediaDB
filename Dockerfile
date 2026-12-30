# syntax=docker/dockerfile:1.7

# ==================== Stage 1: Build Vue 3 Console ====================
FROM node:22-alpine AS frontend-builder
WORKDIR /build/frontend

COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci --no-audit --no-fund

COPY frontend/ ./
RUN ./node_modules/.bin/tsc --noEmit && node scripts/verify_ui_interactions.mjs && npm run build

# ==================== Stage 2: Python Production Runtime ====================
FROM python:3.11-slim AS runtime

ARG MEDIADB_BUILD_COMMIT=""
ARG MEDIADB_RELEASE_TAG=""
ARG MEDIADB_BUILD_TIME=""

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Shanghai \
    MEDIADB_PROJECT_ROOT=/app \
    MEDIADB_FRONTEND_DIST_DIR=/app/frontend/dist \
    MEDIADB_BUILD_MANIFEST_PATH=/app/build-manifest.json \
    MEDIADB_HOST=0.0.0.0 \
    MEDIADB_PORT=8000 \
    MEDIADB_DATA_DIR=/app/data \
    MEDIADB_POSTER_DIR=/app/posters \
    MEDIADB_BACKUP_DIR=/app/backups \
    MEDIADB_LOG_DIR=/app/logs \
    MEDIADB_BUILD_COMMIT=${MEDIADB_BUILD_COMMIT} \
    MEDIADB_RELEASE_TAG=${MEDIADB_RELEASE_TAG}

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl tzdata postgresql-client \
    && ln -snf /usr/share/zoneinfo/$TZ /etc/localtime \
    && echo $TZ > /etc/timezone \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml README.md ./
COPY backend ./backend
COPY --from=frontend-builder /build/frontend/dist ./frontend/dist

# 干净安装为标准 Python 包（不使用 PYTHONPATH 双份加载源码），并写入只读镜像构建清单供蓝绿核验
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir ".[postgres]" \
    && python -c "import app, json, os, pathlib; pathlib.Path('/app/build-manifest.json').write_text(json.dumps({'version': app.APP_VERSION, 'release_tag': os.environ.get('MEDIADB_RELEASE_TAG', ''), 'build_commit': os.environ.get('MEDIADB_BUILD_COMMIT', ''), 'built_at': '${MEDIADB_BUILD_TIME}'}, ensure_ascii=False, indent=2), encoding='utf-8')" \
    && chmod 444 /app/build-manifest.json \
    && rm -rf /app/backend /app/pyproject.toml \
    && mkdir -p /app/data/posters /app/data/backups /app/posters /app/backups /app/logs

EXPOSE 8000

HEALTHCHECK --interval=10s --timeout=3s --start-period=15s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8000/readyz >/dev/null || exit 1

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--proxy-headers", "--forwarded-allow-ips=*"]

# 显式 --target regression 才会运行，默认生产镜像不包含测试依赖或源码。
FROM runtime AS regression
WORKDIR /verify
COPY pyproject.toml README.md Dockerfile .dockerignore .env.production.example mediadb.sh docker-compose*.yml ./
COPY doc/PRODUCTION_DEPLOYMENT.md ./doc/
COPY frontend/package*.json ./frontend/
COPY backend ./backend
RUN pip install --no-cache-dir ".[dev]"
ENV MEDIADB_PROJECT_ROOT=/verify
CMD ["python", "-m", "pytest", "-q", "--tb=short", "-k", "not test_p0_d_start_scripts_never_kill_occupying_process"]

FROM runtime AS production
