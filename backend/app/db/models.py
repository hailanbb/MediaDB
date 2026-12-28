from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    JSON,
    SmallInteger,
    String,
    Text,
    TypeDecorator,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

# 双模式兼容类型：Windows 本地 SQLite 正常自增，切 Docker PostgreSQL 自动映射 BIGINT / JSONB
BIGINT_PK = BigInteger().with_variant(Integer(), "sqlite")
JSON_TYPE = JSON().with_variant(JSONB(), "postgresql")


class TZDateTime(TypeDecorator):
    """跨 SQLite / PostgreSQL 精确往返时区的日期时间列（统一以 UTC 落盘，读出恢复 aware UTC）"""

    impl = DateTime(timezone=True)
    cache_ok = True

    def process_bind_param(self, value: datetime | None, dialect: Any) -> datetime | None:
        if value is None:
            return None
        utc_val = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
        if dialect.name == "sqlite":
            return utc_val.replace(tzinfo=None)
        return utc_val

    def process_result_value(self, value: datetime | None, dialect: Any) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    pass


class Work(Base):
    """作品权威主表（电影 / 电视剧 / 动漫剧三级分类 + 全自动免人工审核多源融合）"""

    __tablename__ = "works"
    __table_args__ = (
        UniqueConstraint("media_type", "tmdb_id", name="uq_works_media_type_tmdb_id"),
        Index("idx_works_next_check", "next_check_at"),
        Index("idx_works_status_type", "media_type", "work_status"),
        Index("idx_works_cat_sub", "category_group", "sub_category"),
        Index("idx_works_updated_at", "updated_at"),
        Index("idx_works_data_version", "data_version"),
        Index("idx_works_release_year", "release_year"),
    )

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    media_type: Mapped[str] = mapped_column(String(10), nullable=False, default="tv")  # tv | movie
    tmdb_id: Mapped[int] = mapped_column(Integer, nullable=False)  # 真实 TMDB 正整数 ID

    # 一级与二级标准化分类（电影 / 电视剧 / 动漫剧 + 地区/形态子分类）
    category_group: Mapped[str] = mapped_column(String(16), nullable=False, default="tv")  # movie | tv | anime
    sub_category: Mapped[str] = mapped_column(String(24), nullable=False, default="其他")

    # 核心标题体系
    title: Mapped[str] = mapped_column(Text, nullable=False, default="")
    original_title: Mapped[str] = mapped_column(Text, nullable=False, default="")
    en_title: Mapped[str] = mapped_column(Text, nullable=False, default="")
    aliases: Mapped[list[str]] = mapped_column(JSON_TYPE, nullable=False, default=list)
    sort_title: Mapped[str] = mapped_column(Text, nullable=False, default="")

    # 播期、品类与简介
    is_anime: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    first_air_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    release_year: Mapped[int | None] = mapped_column(SmallInteger, nullable=True)
    work_status: Mapped[str] = mapped_column(String(20), nullable=False, default="unknown")  # ended|returning|upcoming|unknown
    end_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    overview: Mapped[str] = mapped_column(Text, nullable=False, default="")
    tagline: Mapped[str] = mapped_column(Text, nullable=False, default="")
    genres: Mapped[list[str]] = mapped_column(JSON_TYPE, nullable=False, default=list)
    tags: Mapped[list[str]] = mapped_column(JSON_TYPE, nullable=False, default=list)
    origin_country: Mapped[list[str]] = mapped_column(JSON_TYPE, nullable=False, default=list)
    original_language: Mapped[str] = mapped_column(String(16), nullable=False, default="")
    episode_run_time: Mapped[int | None] = mapped_column(SmallInteger, nullable=True)
    community_rating: Mapped[float | None] = mapped_column(Float, nullable=True)
    multi_ratings: Mapped[dict[str, Any]] = mapped_column(JSON_TYPE, nullable=False, default=dict)
    content_rating: Mapped[str] = mapped_column(String(32), nullable=False, default="")
    studios: Mapped[list[str]] = mapped_column(JSON_TYPE, nullable=False, default=list)

    # 视觉资产：仅保留作品主海报（强制两级分桶本地持久化）
    poster_local_path: Mapped[str | None] = mapped_column(Text, nullable=True)
    poster_source_url: Mapped[str | None] = mapped_column(Text, nullable=True)

    # 在册季号总表与电影发行日
    seasons_present: Mapped[list[int]] = mapped_column(JSON_TYPE, nullable=False, default=list)
    theatrical_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    digital_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    physical_date: Mapped[date | None] = mapped_column(Date, nullable=True)

    # 同步状态、全自动裁决与延时复核（完全免人工审核）、字段锁与增量游标
    sync_status: Mapped[str] = mapped_column(String(24), nullable=False, default="skeleton")  # skeleton|enriching|ready
    needs_recheck: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    adjudication_summary: Mapped[str] = mapped_column(Text, nullable=False, default="")
    field_locks: Mapped[dict[str, bool]] = mapped_column(JSON_TYPE, nullable=False, default=dict)
    data_version: Mapped[int] = mapped_column(BigInteger, nullable=False, default=1)
    is_demo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    last_accessed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_synced_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    first_due_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    next_check_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)

    seasons: Mapped[list[Season]] = relationship(back_populates="work", cascade="all, delete-orphan", order_by="Season.season_number")
    external_links: Mapped[list[ExternalLink]] = relationship(back_populates="work", cascade="all, delete-orphan")
    episode_groups: Mapped[list[WorkEpisodeGroup]] = relationship(back_populates="work", cascade="all, delete-orphan")
    credits: Mapped[list[WorkCredit]] = relationship(back_populates="work", cascade="all, delete-orphan", order_by="WorkCredit.display_order")


class ExternalLink(Base):
    """作品级 (season_number=-1) + 单季级 (season_number>=0) 双层跨平台外部 ID 映射"""

    __tablename__ = "external_links"
    __table_args__ = (
        UniqueConstraint("work_id", "season_number", "source", name="uq_ext_work_season_source"),
        Index("idx_ext_source_id", "source", "external_id"),
    )

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    work_id: Mapped[int] = mapped_column(ForeignKey("works.id", ondelete="CASCADE"), nullable=False)
    season_number: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=-1)
    source: Mapped[str] = mapped_column(String(20), nullable=False)  # imdb|douban|neodb|bangumi
    external_id: Mapped[str] = mapped_column(String(128), nullable=False)
    external_url: Mapped[str] = mapped_column(Text, nullable=False, default="")
    confidence: Mapped[float] = mapped_column(Float, nullable=False, default=1.0)
    is_locked: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow, onupdate=utcnow)

    work: Mapped[Work] = relationship(back_populates="external_links")


class Season(Base):
    """单季权威裁决表（含 TMDB+豆瓣双源直通与 MediaFlow PT 印证结果）"""

    __tablename__ = "seasons"
    __table_args__ = (
        UniqueConstraint("work_id", "season_number", name="uq_seasons_work_num"),
        Index("idx_seasons_broadcast_status", "season_broadcast_status"),
    )

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    work_id: Mapped[int] = mapped_column(ForeignKey("works.id", ondelete="CASCADE"), nullable=False)
    season_number: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    season_name: Mapped[str] = mapped_column(Text, nullable=False, default="")
    season_overview: Mapped[str] = mapped_column(Text, nullable=False, default="")
    season_air_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    season_year: Mapped[int | None] = mapped_column(SmallInteger, nullable=True)

    # MediaFlow 核心裁决字段
    total_episodes: Mapped[int | None] = mapped_column(SmallInteger, nullable=True)
    season_broadcast_status: Mapped[str] = mapped_column(String(20), nullable=False, default="unknown")  # finished|airing|upcoming|unknown
    continuing_announcement: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)

    # 全自动智能裁决溯源（双权威一致 / MediaFlow PT 印证 / 自动优先级+延时复核）
    adjudication_source: Mapped[str] = mapped_column(String(36), nullable=False, default="single_authority")
    pt_evidence: Mapped[dict[str, Any]] = mapped_column(JSON_TYPE, nullable=False, default=dict)

    # 物化汇总列（分集更新时重算，使批量巡检免 JOIN 千万级 episodes 表）
    regular_episode_count: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0)
    aired_regular_count: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0)
    dated_regular_count: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0)
    last_episode_air_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    next_episode_air_date: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)

    field_locks: Mapped[dict[str, bool]] = mapped_column(JSON_TYPE, nullable=False, default=dict)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow, onupdate=utcnow)

    work: Mapped[Work] = relationship(back_populates="seasons")


class Episode(Base):
    """单集权威表（Docker PostgreSQL 生产环境按 work_id 16 路 Hash 分区）"""

    __tablename__ = "episodes"
    __table_args__ = (
        UniqueConstraint("work_id", "season_number", "episode_number", name="uq_episodes_work_season_ep"),
        Index("idx_episodes_work_season", "work_id", "season_number"),
    )

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    work_id: Mapped[int] = mapped_column(ForeignKey("works.id", ondelete="CASCADE"), nullable=False)
    season_number: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    episode_number: Mapped[int] = mapped_column(Integer, nullable=False)

    episode_title: Mapped[str] = mapped_column(Text, nullable=False, default="")
    episode_en_title: Mapped[str] = mapped_column(Text, nullable=False, default="")
    episode_air_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    episode_air_timestamp: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    episode_air_time_precision: Mapped[str] = mapped_column(String(16), nullable=False, default="date")  # exact|date|none
    is_regular: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    episode_type: Mapped[str] = mapped_column(String(20), nullable=False, default="standard")  # standard|finale|special|trailer
    episode_overview: Mapped[str] = mapped_column(Text, nullable=False, default="")
    episode_runtime: Mapped[int | None] = mapped_column(SmallInteger, nullable=True)

    field_locks: Mapped[dict[str, bool]] = mapped_column(JSON_TYPE, nullable=False, default=dict)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow, onupdate=utcnow)


class WorkEpisodeGroup(Base):
    """替代剧集分组顺序表（流媒体/DVD/绝对顺序）"""

    __tablename__ = "work_episode_groups"
    __table_args__ = (UniqueConstraint("work_id", "group_id", name="uq_ep_groups_work_group"),)

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    work_id: Mapped[int] = mapped_column(ForeignKey("works.id", ondelete="CASCADE"), nullable=False)
    group_id: Mapped[str] = mapped_column(String(64), nullable=False)
    group_name: Mapped[str] = mapped_column(Text, nullable=False, default="")
    group_type: Mapped[str] = mapped_column(String(24), nullable=False, default="digital")
    episode_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    group_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    groups_data: Mapped[list[dict[str, Any]]] = mapped_column(JSON_TYPE, nullable=False, default=list)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow, onupdate=utcnow)

    work: Mapped[Work] = relationship(back_populates="episode_groups")


class Person(Base):
    """演职员 / 声优（CV）去重主表（演职员海报强制两级分桶本地持久化）"""

    __tablename__ = "people"
    __table_args__ = (
        Index("idx_people_tmdb_id", "tmdb_person_id"),
        Index("idx_people_bangumi_id", "bangumi_person_id"),
        Index("idx_people_douban_id", "douban_person_id"),
    )

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    tmdb_person_id: Mapped[int | None] = mapped_column(Integer, nullable=True, unique=True)
    bangumi_person_id: Mapped[int | None] = mapped_column(Integer, nullable=True, unique=True)
    douban_person_id: Mapped[str | None] = mapped_column(String(32), nullable=True, unique=True)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    original_name: Mapped[str] = mapped_column(Text, nullable=False, default="")
    avatar_source_url: Mapped[str | None] = mapped_column(Text, nullable=True)
    avatar_local_path: Mapped[str | None] = mapped_column(Text, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow, onupdate=utcnow)


class WorkCredit(Base):
    """作品-演职员/声优关联表"""

    __tablename__ = "work_credits"
    __table_args__ = (
        Index("idx_work_credits_work", "work_id", "credit_type", "display_order"),
        Index("idx_work_credits_person", "person_id"),
    )

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    work_id: Mapped[int] = mapped_column(ForeignKey("works.id", ondelete="CASCADE"), nullable=False)
    person_id: Mapped[int] = mapped_column(ForeignKey("people.id", ondelete="CASCADE"), nullable=False)
    credit_type: Mapped[str] = mapped_column(String(20), nullable=False, default="cast")  # director|writer|cast
    role_name: Mapped[str] = mapped_column(Text, nullable=False, default="")
    display_order: Mapped[int] = mapped_column(Integer, nullable=False, default=0)

    work: Mapped[Work] = relationship(back_populates="credits")
    person: Mapped[Person] = relationship()


class SourceSnapshot(Base):
    """双层存储底层：四源（TMDB / 豆瓣 / Bangumi / NeoDB）原始快照表"""

    __tablename__ = "source_snapshots"
    __table_args__ = (
        UniqueConstraint("work_id", "season_number", "source", name="uq_snapshot_work_season_source"),
        Index("idx_snapshot_work", "work_id"),
    )

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    work_id: Mapped[int] = mapped_column(ForeignKey("works.id", ondelete="CASCADE"), nullable=False)
    season_number: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=-1)
    source: Mapped[str] = mapped_column(String(20), nullable=False)  # tmdb|douban|bangumi|neodb
    external_id: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    normalized_data: Mapped[dict[str, Any]] = mapped_column(JSON_TYPE, nullable=False, default=dict)
    raw_payload: Mapped[dict[str, Any]] = mapped_column(JSON_TYPE, nullable=False, default=dict)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)
    last_checked_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)


class ChangeStreamCursor(Base):
    """全局单调变更序号与保留窗口元数据（防止删除/清理后序号回退或复用，并序列化跨事务发布可见顺序）"""

    __tablename__ = "change_stream_cursor"

    id: Mapped[int] = mapped_column(SmallInteger, primary_key=True, default=1)
    last_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    purged_before_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)


class WorkChangeLog(Base):
    """全局严格递增变更流（独立保留 media_type + tmdb_id + action，脱离作品外键级联删除）"""

    __tablename__ = "work_change_log"
    __table_args__ = (
        Index("idx_changelog_work", "work_id"),
        Index("idx_changelog_media_tmdb", "media_type", "tmdb_id"),
        {"sqlite_autoincrement": True},
    )

    seq: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    work_id: Mapped[int | None] = mapped_column(BIGINT_PK, nullable=True)
    media_type: Mapped[str] = mapped_column(String(10), nullable=False)
    tmdb_id: Mapped[int] = mapped_column(Integer, nullable=False)
    action: Mapped[str] = mapped_column(String(20), nullable=False, default="upsert")  # upsert | deleted
    data_version: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    change_scope: Mapped[str] = mapped_column(String(32), nullable=False, default="metadata")
    summary: Mapped[str] = mapped_column(Text, nullable=False, default="")
    changed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)


class SearchDocument(Base):
    """本地多语种/繁简/拼音/演职员检索倒排表（Windows 本地模式；Docker 生产自动切 Meilisearch）"""

    __tablename__ = "search_documents"
    __table_args__ = (
        Index("idx_search_doc_type_year", "media_type", "release_year"),
    )

    work_id: Mapped[int] = mapped_column(ForeignKey("works.id", ondelete="CASCADE"), primary_key=True)
    media_type: Mapped[str] = mapped_column(String(10), nullable=False)
    tmdb_id: Mapped[int] = mapped_column(Integer, nullable=False)
    release_year: Mapped[int | None] = mapped_column(SmallInteger, nullable=True)
    origin_country_csv: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    title_norm: Mapped[str] = mapped_column(Text, nullable=False, default="")
    all_titles_text: Mapped[str] = mapped_column(Text, nullable=False, default="")
    pinyin_text: Mapped[str] = mapped_column(Text, nullable=False, default="")
    credits_text: Mapped[str] = mapped_column(Text, nullable=False, default="")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow, onupdate=utcnow)


class IngestJob(Base):
    """存量批量导入（Excel / CSV / JSON / 文本 / Emby / API）任务主表"""

    __tablename__ = "ingest_jobs"

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    job_name: Mapped[str] = mapped_column(String(128), nullable=False)
    job_kind: Mapped[str] = mapped_column(String(24), nullable=False, default="user_batch")  # user_batch | system_enrich
    media_type: Mapped[str] = mapped_column(String(16), nullable=False, default="tv")  # tv | movie | mixed
    source_format: Mapped[str] = mapped_column(String(24), nullable=False, default="text")
    priority: Mapped[str] = mapped_column(String(16), nullable=False, default="bulk")
    submitted_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    duplicate_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    skipped_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    processed_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    success_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    partial_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="queued")
    needs_reconciliation: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    failed_items: Mapped[list[dict[str, Any]]] = mapped_column(JSON_TYPE, nullable=False, default=list)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    items: Mapped[list[IngestJobItem]] = relationship(back_populates="job", cascade="all, delete-orphan")


class IngestJobItem(Base):
    """批量导入持久化作业明细（重启可续跑、租约超时重领、跨作业共享采集且独立结算）"""

    __tablename__ = "ingest_job_items"
    __table_args__ = (
        UniqueConstraint("job_id", "media_type", "tmdb_id", name="uq_ingest_job_item"),
        Index("idx_ingest_items_status_retry", "status", "next_retry_at"),
        Index("idx_ingest_items_media_tmdb_status", "media_type", "tmdb_id", "status"),
        Index("idx_ingest_items_lease", "status", "lease_expires_at"),
    )

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    job_id: Mapped[int] = mapped_column(ForeignKey("ingest_jobs.id", ondelete="CASCADE"), nullable=False)
    media_type: Mapped[str] = mapped_column(String(10), nullable=False)
    tmdb_id: Mapped[int] = mapped_column(Integer, nullable=False)
    priority: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=2)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="pending")  # pending|claimed|succeeded|partial|failed|skipped
    attempt_count: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0)
    max_attempts: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=3)
    next_retry_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    lease_owner: Mapped[str | None] = mapped_column(String(64), nullable=True)
    lease_generation: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    claimed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    source_origin: Mapped[str] = mapped_column(String(32), nullable=False, default="batch_import")
    target_scope: Mapped[dict[str, Any]] = mapped_column(JSON_TYPE, nullable=False, default=dict)
    error_category: Mapped[str] = mapped_column(String(32), nullable=False, default="")
    error_message: Mapped[str] = mapped_column(Text, nullable=False, default="")
    failed_seasons_by_source: Mapped[dict[str, list[int]]] = mapped_column(JSON_TYPE, nullable=False, default=dict)
    result_summary: Mapped[dict[str, Any]] = mapped_column(JSON_TYPE, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    job: Mapped[IngestJob] = relationship(back_populates="items")


class SchemaMigration(Base):
    """版本化数据库结构迁移记录表（日常启动只校验版本，维护脚本按版本幂等升级）"""

    __tablename__ = "schema_migrations"

    version: Mapped[str] = mapped_column(String(64), primary_key=True)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="")
    applied_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)


class ApiKey(Base):
    """下游系统多应用独立 API Key（供 MediaFlow 等下游调用 REST API v1）"""

    __tablename__ = "api_keys"

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(64), nullable=False)
    key_value: Mapped[str] = mapped_column(String(128), nullable=False, unique=True, index=True)
    scopes: Mapped[list[str]] = mapped_column(JSON_TYPE, nullable=False, default=lambda: ["v1"])
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    request_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)


class AdminUser(Base):
    """Web 管理后台管理员账号"""

    __tablename__ = "admin_users"

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    username: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    password_hash: Mapped[str] = mapped_column(String(256), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)
    last_login_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class SystemSetting(Base):
    """持久化系统运行时配置（四大源凭据/代理/限流、MediaFlow PT 联动、定时调度）"""

    __tablename__ = "system_settings"

    key: Mapped[str] = mapped_column(String(64), primary_key=True)
    value: Mapped[Any] = mapped_column(JSON_TYPE, nullable=False, default=dict)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow, onupdate=utcnow)


class ServiceHeartbeat(Base):
    """多角色拆分部署共享心跳表（API / worker / scheduler 跨容器共享活性、积压与最近异常）"""

    __tablename__ = "service_heartbeats"

    service_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    role: Mapped[str] = mapped_column(String(24), nullable=False, index=True)
    instance_id: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="ok")  # ok | degraded | error
    version: Mapped[str] = mapped_column(String(32), nullable=False, default="")
    build_commit: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    queue_backlog: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    in_flight_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_error: Mapped[str] = mapped_column(Text, nullable=False, default="")
    meta_json: Mapped[dict[str, Any]] = mapped_column(JSON_TYPE, nullable=False, default=dict)
    last_success_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False, default=utcnow)


class SourceDailyUsage(Base):
    """跨进程共享的按源每日请求计数（支持多实例统一按源预算核算）"""

    __tablename__ = "source_daily_usage"
    __table_args__ = (UniqueConstraint("day_cst", "source", name="uq_source_daily_usage_day_source"),)

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    day_cst: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    request_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    updated_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False, default=utcnow)


class SourceUsageFlushBatch(Base):
    """按源每日用量批量冲刷幂等防重记录（按实例启动标识 + 单调批次号去重）"""

    __tablename__ = "source_usage_flush_batches"

    batch_id: Mapped[str] = mapped_column(String(96), primary_key=True)
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False, default=utcnow, index=True)


class WorkRecheckGap(Base):
    """
    结构化未解决复核缺口台账（按作品 + 来源 + 资源种类 + 季号非空联合唯一）：
    - 精确追踪每部作品每个未解决事项，彻底取代仅凭摘要关键词推断复核原因；
    - 禁用源或无资格源置为 paused，不占活跃复核预算且绝不被误销账；
    - 仅当对应来源和资源项真实执行并验证成功后才标记 resolved（记录 resolved_at）。
    """

    __tablename__ = "work_recheck_gaps"
    __table_args__ = (
        UniqueConstraint("work_id", "source", "resource_kind", "season_number", name="uq_work_recheck_gap_key"),
        Index("idx_recheck_gaps_status_allowed", "status", "next_allowed_at"),
        Index("idx_recheck_gaps_work_status", "work_id", "status"),
        Index("idx_recheck_gaps_source_status", "source", "status"),
    )

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    work_id: Mapped[int] = mapped_column(ForeignKey("works.id", ondelete="CASCADE"), nullable=False)
    source: Mapped[str] = mapped_column(String(24), nullable=False, default="unknown")  # tmdb|douban|neodb|bangumi|unknown
    resource_kind: Mapped[str] = mapped_column(String(32), nullable=False, default="work_meta")  # work_meta|season|subresources|mapping|episode_dispute|accepted_pending|legacy_unclassified
    season_number: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=-1)  # -1 表示作品级，非空
    reason: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="open")  # open | paused | resolved
    last_verified_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    next_allowed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_error: Mapped[str] = mapped_column(Text, nullable=False, default="")
    evidence_json: Mapped[dict[str, Any]] = mapped_column(JSON_TYPE, nullable=False, default=dict)
    opened_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False, default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False, default=utcnow)
    resolved_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)


class WorkVerificationFact(Base):
    """
    按作品 + 来源 + 资源类型 + 季号持久化的最近有效验证事实台账（D1）：
    - 允许有效期内跨轮复用证据，逐步把 legacy_unclassified 拆解为具体未验证源任务，绝不一轮因某源 429 无限重跑其他已验证源；
    - 外部绑定 ID、季映射或关键内容签名变化时仅精确失效受影响范围；
    - 区分 verified / no_match_confirmed / low_confidence / error / paused_disabled / accepted_pending。
    """

    __tablename__ = "work_verification_facts"
    __table_args__ = (
        UniqueConstraint("work_id", "source", "resource_kind", "season_number", name="uq_work_verif_fact_key"),
        Index("idx_verif_facts_work_source", "work_id", "source"),
    )

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    work_id: Mapped[int] = mapped_column(ForeignKey("works.id", ondelete="CASCADE"), nullable=False)
    source: Mapped[str] = mapped_column(String(24), nullable=False)
    resource_kind: Mapped[str] = mapped_column(String(32), nullable=False, default="work_meta")
    season_number: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=-1)
    outcome: Mapped[str] = mapped_column(String(32), nullable=False, default="unverified")
    evidence_version: Mapped[str] = mapped_column(String(24), nullable=False, default="v1")
    bound_external_id: Mapped[str] = mapped_column(String(96), nullable=False, default="")
    content_sig: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    last_verified_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    valid_until: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    next_allowed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    detail: Mapped[str] = mapped_column(Text, nullable=False, default="")
    updated_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False, default=utcnow)


class DailyHealingStats(Base):
    """按北京时间自然日原子累加的缺口净消化与作品状态守恒计数表（D5 + v1.2.14 P1-1 + v1.2.15 独立期初）"""

    __tablename__ = "daily_healing_stats"

    day_cst: Mapped[str] = mapped_column(String(16), primary_key=True)
    opening_recheck_works: Mapped[int | None] = mapped_column(Integer, nullable=True, default=None)
    opening_captured_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True, default=None)
    opened_gaps: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    resolved_gaps: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    recovered_works_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    recovered_events_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    first_entered_works: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    reopened_works: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    scope_delta_works: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    stats_schema_version: Mapped[str] = mapped_column(String(24), nullable=False, default="v1.2.15")
    updated_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False, default=utcnow)


class DailyWorkRecovery(Base):
    """按北京时间自然日 + 作品 ID 唯一的恢复事实表（D5：突破 5,000 ID 截断上限，同日反复重开恢复仅计 1 次）"""

    __tablename__ = "daily_work_recoveries"
    __table_args__ = (
        UniqueConstraint("day_cst", "work_id", name="uq_daily_work_recovery_day_work"),
        Index("idx_daily_work_recovery_day", "day_cst"),
    )

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    day_cst: Mapped[str] = mapped_column(String(16), nullable=False)
    work_id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer(), "sqlite"), nullable=False)
    media_type: Mapped[str] = mapped_column(String(10), nullable=False, default="tv")
    tmdb_id: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    recovery_events_count: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    first_recovered_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False, default=utcnow)
    last_recovered_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False, default=utcnow)


class EmbyScanRun(Base):
    """Emby 媒体库扫描轮次记录（E.1/E.2：分离只读预览与正式分批发放，保存按库对账与完整性状态）"""

    __tablename__ = "emby_scan_runs"

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    run_uid: Mapped[str] = mapped_column(String(48), nullable=False, unique=True, index=True)
    scan_only: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    triggered_by: Mapped[str] = mapped_column(String(24), nullable=False, default="manual")
    scope_status: Mapped[str] = mapped_column(String(24), nullable=False, default="ok")
    scan_complete: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    scanned_library_ids: Mapped[list[str]] = mapped_column(JSON_TYPE, nullable=False, default=list)
    per_library_stats: Mapped[list[dict[str, Any]]] = mapped_column(JSON_TYPE, nullable=False, default=list)
    emby_raw_items: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    resolved_unique_total: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    already_in_db_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    already_queued_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    quarantined_failed_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    skipped_no_id_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    staged_new_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    released_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False, default=utcnow)
    finished_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)


class EmbyStagedCandidate(Base):
    """Emby 待发候选持久化清单（E.2/E.3：跨库按 (media_type, tmdb_id) 唯一去重、保留多库归属、崩溃幂等续传）"""

    __tablename__ = "emby_staged_candidates"
    __table_args__ = (
        UniqueConstraint("media_type", "tmdb_id", name="uq_emby_staged_candidate_target"),
        Index("idx_emby_staged_status_order", "status", "id"),
    )

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    media_type: Mapped[str] = mapped_column(String(10), nullable=False)
    tmdb_id: Mapped[int] = mapped_column(Integer, nullable=False)
    title: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    release_year: Mapped[int | None] = mapped_column(SmallInteger, nullable=True)
    library_ids: Mapped[list[str]] = mapped_column(JSON_TYPE, nullable=False, default=list)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="staged")  # staged | enqueued | existing | in_flight | quarantined
    scan_run_uid: Mapped[str] = mapped_column(String(48), nullable=False, default="")
    idempotency_key: Mapped[str] = mapped_column(String(96), nullable=False, default="")
    released_job_id: Mapped[int | None] = mapped_column(BigInteger().with_variant(Integer(), "sqlite"), nullable=True)
    first_staged_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False, default=utcnow)
    released_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False, default=utcnow)


class WorkStateEvent(Base):
    """
    作品复核生命周期最小事件审计表（v1.2.14 P1-1）：
    - 同一事务内记录作品首次进入复核、重开、恢复、范围调入/调出、删除与重分类；
    - 通过唯一幂等键 event_uid 防重，支撑按日作品守恒：期初 + 首次进入 + 重开 - 恢复 ± 范围变动 = 期末；
    - 脱离 works 外键级联删除，保留完整删除与历史轨迹供回放对账。
    """

    __tablename__ = "work_state_events"
    __table_args__ = (
        Index("idx_work_state_events_day_type", "day_cst", "event_type"),
        Index("idx_work_state_events_work", "work_id", "created_at"),
        Index("idx_work_state_events_target", "media_type", "tmdb_id", "created_at"),
    )

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    event_uid: Mapped[str] = mapped_column(String(96), nullable=False, unique=True)
    day_cst: Mapped[str] = mapped_column(String(16), nullable=False)
    event_type: Mapped[str] = mapped_column(String(24), nullable=False)  # first_enter|reopen|recover|scope_in|scope_out|delete|recategorize
    work_id: Mapped[int | None] = mapped_column(BigInteger().with_variant(Integer(), "sqlite"), nullable=True)
    media_type: Mapped[str] = mapped_column(String(10), nullable=False, default="tv")
    tmdb_id: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    category_group: Mapped[str] = mapped_column(String(16), nullable=False, default="tv")
    before_category: Mapped[str] = mapped_column(String(16), nullable=False, default="")
    before_sync_status: Mapped[str] = mapped_column(String(24), nullable=False, default="")
    after_sync_status: Mapped[str] = mapped_column(String(24), nullable=False, default="")
    before_needs_recheck: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    after_needs_recheck: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    trigger_type: Mapped[str] = mapped_column(String(32), nullable=False, default="")
    job_id: Mapped[int | None] = mapped_column(BigInteger().with_variant(Integer(), "sqlite"), nullable=True)
    source: Mapped[str] = mapped_column(String(24), nullable=False, default="")
    season_number: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=-1)
    fields_csv: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    reason: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    evidence_version: Mapped[str] = mapped_column(String(24), nullable=False, default="v1")
    app_version: Mapped[str] = mapped_column(String(24), nullable=False, default="")
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False, default=utcnow)


class EmbyGateDecisionReceipt(Base):
    """
    Emby 自动放行门槛一次性消费回执表（v1.2.14 P0-5）：
    - 每个 decision_id 仅允许在有效期内原子消费一次；重复提交直接返回既有回执，绝不二次放行；
    - 完整持久化采样时刻、失效时刻、阻断原因、扫描轮次、执行 ID、实际入队数与剩余待发数。
    """

    __tablename__ = "emby_gate_decision_receipts"
    __table_args__ = (
        Index("idx_emby_gate_receipts_consumed", "consumed_at"),
    )

    decision_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    run_uid: Mapped[str] = mapped_column(String(48), nullable=False, default="")
    scan_run_uid: Mapped[str] = mapped_column(String(48), nullable=False, default="")
    gate: Mapped[str] = mapped_column(String(24), nullable=False, default="hold")
    allowed_batch: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    enqueued_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    staged_remaining_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    job_id: Mapped[int | None] = mapped_column(BigInteger().with_variant(Integer(), "sqlite"), nullable=True)
    reasons_json: Mapped[list[str]] = mapped_column(JSON_TYPE, nullable=False, default=list)
    receipt_json: Mapped[dict[str, Any]] = mapped_column(JSON_TYPE, nullable=False, default=dict)
    sampled_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    expires_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    consumed_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False, default=utcnow)
