from __future__ import annotations

from functools import lru_cache
import json
import os
from pathlib import Path
from typing import Any

from pydantic_settings import BaseSettings, SettingsConfigDict


def _resolve_project_root() -> Path:
    """兼容源码目录运行与 wheel 安装（site-packages）运行两种部署形态"""
    env_root = os.environ.get("MEDIADB_PROJECT_ROOT", "").strip()
    if env_root:
        return Path(env_root).resolve()

    resolved_file = Path(__file__).resolve()
    if len(resolved_file.parents) > 3:
        src_candidate = resolved_file.parents[3]
        if (src_candidate / "pyproject.toml").exists() or (src_candidate / "backend" / "app").exists():
            return src_candidate

    cwd = Path.cwd().resolve()
    if (cwd / "frontend" / "dist").exists() or (cwd / "pyproject.toml").exists() or (cwd / "data").exists():
        return cwd

    app_dir = Path("/app")
    if app_dir.exists() and ((app_dir / "frontend" / "dist").exists() or (app_dir / "data").exists()):
        return app_dir

    return cwd


PROJECT_ROOT = _resolve_project_root()


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="MEDIADB_",
        env_file=str(PROJECT_ROOT / ".env"),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    host: str = "127.0.0.1"
    port: int = 8000
    public_base_url: str = "http://127.0.0.1:8000"

    # 双模式数据库：本地默认 SQLite WAL，Docker 生产切换 postgresql+asyncpg://
    database_url: str = "sqlite+aiosqlite:///./data/mediadb.db"

    # 可选生产中间件（本地留空即自动启用进程内等价实现）
    redis_url: str = ""
    meilisearch_url: str = ""
    meilisearch_key: str = ""

    data_dir: str = "./data"
    poster_dir: str = ""  # 可选独立海量海报挂载路径（如 /app/posters -> /mnt/nasvideo/MediaDB/posters），为空时默认 data_dir/posters
    backup_dir: str = ""  # 可选独立备份挂载路径（如 /app/backups -> /mnt/nasvideo/MediaDB/backups），为空时默认 data_dir/backups
    log_dir: str = ""  # 可选独立按周日志归档路径（如 /app/logs -> /mnt/nasvideo/MediaDB/logs），为空时默认 data_dir/logs
    log_retention_weeks: int = 12  # 按周日志归档保留周数（默认 12 周 ≈ 3 个月）
    frontend_dist_dir: str = ""  # 可选显式前端静态目录，wheel 安装后默认从 PROJECT_ROOT/frontend/dist 定位
    build_manifest_path: str = ""  # 镜像只读构建清单（防止共享 .env 覆盖槽位真实构建身份）

    # 安全与默认凭证
    admin_username: str = "admin"
    admin_password: str = "mediadb-admin"
    secret_key: str = "change-me-in-production-mediadb-secret-2026"
    default_api_key: str = "md_dev_mediaflow_key_2026"

    # 并发、调度、角色拆分、导入限额与启动控制
    app_role: str = "all"  # all | api | worker | scheduler | candidate
    env_mode: str = "development"  # development | production
    build_commit: str = ""
    release_tag: str = ""
    slot_name: str = ""  # blue | green | ""
    slot_release_tag: str = ""  # 槽位独立注入标签（优先级高于共享 .env）
    slot_build_commit: str = ""  # 槽位独立注入提交哈希（优先级高于共享 .env）
    cors_origins: str = "*"
    enable_docs: bool = True
    fast_workers: int = 3
    bulk_workers: int = 2
    enable_workers: bool = True
    enable_scheduler: bool = True
    auto_migrate: bool = True
    max_import_upload_bytes: int = 10 * 1024 * 1024
    max_import_xlsx_uncompressed_bytes: int = 50 * 1024 * 1024
    max_import_rows: int = 50_000
    poster_bucket_depth: int = 2  # 2=默认兼容路径；3=超大规模每目录≤100项新桶路径

    # 四大核心外部源凭据（也可全部通过 Web 后台配置并持久化）
    tmdb_api_key: str = ""
    neodb_access_token: str = ""
    bangumi_access_token: str = ""
    douban_cookie: str = ""
    global_proxy: str = ""
    douban_proxy: str = ""

    # MediaFlow 联动配置（仅用于 TMDB 与豆瓣不一致时调用 /api/open/v1/pt/search 搜 PT 站印证）
    mediaflow_url: str = ""
    mediaflow_api_key: str = ""

    # Emby 服务器联动配置（用于存量一键差量导入与定时自动同步新增作品）
    emby_url: str = ""
    emby_api_key: str = ""

    @property
    def resolved_data_dir(self) -> Path:
        p = Path(self.data_dir)
        if not p.is_absolute():
            p = (PROJECT_ROOT / p).resolve()
        return p

    @property
    def posters_dir(self) -> Path:
        raw = (self.poster_dir or "").strip()
        if raw:
            p = Path(raw)
            if not p.is_absolute():
                p = (PROJECT_ROOT / p).resolve()
            return p
        return self.resolved_data_dir / "posters"

    @property
    def backups_dir(self) -> Path:
        raw = (self.backup_dir or "").strip()
        if raw:
            p = Path(raw)
            if not p.is_absolute():
                p = (PROJECT_ROOT / p).resolve()
            return p
        return self.resolved_data_dir / "backups"

    @property
    def logs_dir(self) -> Path:
        raw = (self.log_dir or "").strip()
        if raw:
            p = Path(raw)
            if not p.is_absolute():
                p = (PROJECT_ROOT / p).resolve()
            return p
        return self.resolved_data_dir / "logs"

    @property
    def resolved_frontend_dist_dir(self) -> Path:
        raw = (self.frontend_dist_dir or "").strip()
        if raw:
            p = Path(raw)
            if not p.is_absolute():
                p = (PROJECT_ROOT / p).resolve()
            return p
        return PROJECT_ROOT / "frontend" / "dist"

    def read_build_manifest(self) -> dict[str, Any]:
        raw = (self.build_manifest_path or "").strip()
        cand = Path(raw) if raw else (PROJECT_ROOT / "build-manifest.json")
        if not cand.exists() or not cand.is_file():
            return {}
        try:
            data = json.loads(cand.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def effective_build_identity(self) -> dict[str, str]:
        """槽位显式注入 > 只读镜像构建清单 > 共享环境变量，杜绝蓝绿共享 .env 覆盖新镜像身份"""
        manifest = self.read_build_manifest()
        release_tag = (
            (self.slot_release_tag or "").strip()
            or str(manifest.get("release_tag") or "").strip()
            or (self.release_tag or "").strip()
        )
        build_commit = (
            (self.slot_build_commit or "").strip()
            or str(manifest.get("build_commit") or "").strip()
            or (self.build_commit or "").strip()
        )
        return {
            "slot": (self.slot_name or "").strip(),
            "release_tag": release_tag,
            "build_commit": build_commit,
            "built_at": str(manifest.get("built_at") or "").strip(),
        }

    @property
    def is_sqlite(self) -> bool:
        return self.database_url.startswith("sqlite")

    @property
    def normalized_app_role(self) -> str:
        role = (self.app_role or "all").strip().lower()
        return role if role in ("all", "api", "worker", "scheduler", "candidate") else "all"

    @property
    def effective_auto_migrate(self) -> bool:
        if self.normalized_app_role == "candidate":
            return False
        return bool(self.auto_migrate)

    @property
    def effective_enable_workers(self) -> bool:
        role = self.normalized_app_role
        if role in ("api", "scheduler", "candidate"):
            return False
        if role == "worker":
            return True
        return bool(self.enable_workers)

    @property
    def effective_enable_scheduler(self) -> bool:
        role = self.normalized_app_role
        if role in ("api", "worker", "candidate"):
            return False
        if role == "scheduler":
            return True
        return bool(self.enable_scheduler)

    @property
    def parsed_cors_origins(self) -> list[str]:
        raw = (self.cors_origins or "*").strip()
        if not raw or raw == "*":
            return ["*"]
        items = [x.strip() for x in raw.split(",") if x.strip()]
        return items or ["*"]

    def production_security_warnings(self) -> list[str]:
        if (self.env_mode or "").strip().lower() != "production":
            return []
        warns: list[str] = []
        if self.admin_password == "mediadb-admin":
            warns.append("MEDIADB_ADMIN_PASSWORD 仍为默认开发口令，请尽快修改")
        if self.secret_key == "change-me-in-production-mediadb-secret-2026":
            warns.append("MEDIADB_SECRET_KEY 仍为默认占位值，请更换为高熵随机密钥")
        if self.default_api_key == "md_dev_mediaflow_key_2026":
            warns.append("MEDIADB_DEFAULT_API_KEY 仍为默认测试密钥，请更换为正式密钥")
        return warns

    @property
    def resolved_database_url(self) -> str:
        if self.database_url.startswith("sqlite+aiosqlite:///./"):
            rel = self.database_url.removeprefix("sqlite+aiosqlite:///./")
            abs_path = (PROJECT_ROOT / rel).resolve()
            abs_path.parent.mkdir(parents=True, exist_ok=True)
            return f"sqlite+aiosqlite:///{abs_path.as_posix()}"
        return self.database_url

    def ensure_dirs(self) -> None:
        self.resolved_data_dir.mkdir(parents=True, exist_ok=True)
        self.posters_dir.mkdir(parents=True, exist_ok=True)
        self.backups_dir.mkdir(parents=True, exist_ok=True)
        self.logs_dir.mkdir(parents=True, exist_ok=True)


@lru_cache
def get_settings() -> Settings:
    s = Settings()
    s.ensure_dirs()
    return s
