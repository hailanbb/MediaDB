from __future__ import annotations

from urllib.parse import urlparse

from app import APP_VERSION
from app.core.taxonomy import CATEGORY_TREE


def sanitize_doc_origin(raw: str | None, fallback: str = "http://127.0.0.1:5217") -> str:
    """将来源地址规范化为安全的 scheme://host[:port]，防止文档导出注入换行或凭据。"""
    for candidate in (raw, fallback, "http://127.0.0.1:5217"):
        text = str(candidate or "").strip()
        if not text or any(ch in text for ch in ("\r", "\n", "\t", " ", "`", '"', "'")):
            continue
        parsed = urlparse(text)
        if parsed.scheme in ("http", "https") and parsed.hostname:
            host = parsed.hostname
            if ":" in host and not host.startswith("["):
                host = f"[{host}]"
            port = f":{parsed.port}" if parsed.port else ""
            return f"{parsed.scheme}://{host}{port}"
    return "http://127.0.0.1:5217"


def _render_category_lines() -> str:
    lines: list[str] = []
    for key, cfg in CATEGORY_TREE.items():
        subs = " / ".join(f"`{s}`" for s in cfg.get("sub_categories", []))
        lines.append(f"- `{key}`（{cfg.get('label', key)}）：{subs}")
    return "\n".join(lines)


def build_api_v1_markdown(origin: str, app_version: str = APP_VERSION) -> str:
    site = sanitize_doc_origin(origin)
    api_base = f"{site}/api/v1"
    categories_md = _render_category_lines()

    return f"""# MediaDB 对外 REST API 接入文档 (v1)

> - **服务版本**：`v{app_version}`
> - **接口前缀**：`{api_base}`
> - **适用下游**：MediaFlow、MoviePilot、Emby 插件及自动化脚本（高并发只读聚合 + 游标增量同步 + 批量异步入库）
> - **默认安全策略**：生产环境默认关闭公开 `/docs` / `/redoc` / `/openapi.json`，不影响任何 `/api/v1/*` 接口调用。

---

## 一、全局规范与鉴权

### 1. API Key 鉴权方式（三选一，推荐请求头）

所有 `/api/v1/*` 接口均需携带有效的下游 API Key（可在管理后台「系统与数据源设置 → API Key 管理」创建）：

| 方式 | 示例 | 建议 |
| :--- | :--- | :--- |
| 请求头（推荐） | `X-API-Key: <YOUR_API_KEY>` | 不进入反向代理 URL 日志 |
| Bearer Token | `Authorization: Bearer <YOUR_API_KEY>` | 标准 OAuth/HTTP 客户端友好 |
| 查询参数 | `?api_key=<YOUR_API_KEY>` | 仅建议临时联调使用 |

### 2. 时区、海报与版本约定

- **时间与时区**：日期字段为 `YYYY-MM-DD`；精确播出时刻（`episode_air_timestamp`、`next_episode_air_date`）统一返回东八区 ISO-8601（`+08:00` / `Asia/Shanghai`）。
- **海报与头像直连**：`/api/v1/*` 返回的 `poster_url` 与演职员 `avatar_url` 均已拼接 `MEDIADB_PUBLIC_BASE_URL` 指向本地持久化文件（`/posters/...`），下游可直接缓存或展示，零外链防盗链风险。
- **数据版本**：作品每次融合或人工修订都会递增 `data_version` 并追加单调递增变更序号 `seq`（供 `/api/v1/changes` 增量消费）。

### 3. 常见 HTTP 状态码

| 状态码 | 含义 | 说明 |
| :--- | :--- | :--- |
| `200` | 成功 | 响应体为 UTF-8 JSON |
| `400` | 参数错误 | 如 `media_type` 非 `tv`/`movie` |
| `401` | 未鉴权 | 缺少 API Key 或 API Key 无效/已停用 |
| `404` | 资源不存在 | 作品、指定季号或导入任务不存在（且未开启或无法 `auto_fetch`） |
| `422` | 校验失败 | 如 `tmdb_ids` 超出上限、包含非正整数或枚举值非法 |
| `502` | 上游建档失败 | `auto_fetch=true` 实时拉取 TMDB 骨架失败 |
| `503` | 服务未就绪 | 仅 `/readyz` 探针在数据库/迁移/Redis/队列未就绪时返回 |

### 4. 三级分类与核心枚举值

**分类矩阵（`category_group` / `sub_category`）**：
{categories_md}

**状态与裁决枚举**：
- `media_type`：`movie` | `tv`
- `work_status`：`ended`（已完结） | `returning`（连载/回归中） | `upcoming`（未开播/即将上映） | `unknown`
- `season_broadcast_status`：`finished`（已完结） | `airing`（在播连载） | `upcoming`（未开播） | `unknown`
- `sync_status`：`skeleton`（TMDB 快速骨架） | `enriching`（补抓中） | `partial`（部分源待自愈复核） | `ready`（权威齐备）
- `adjudication_source`：`tmdb_douban_consensus`（双源一致） | `mediaflow_pt_verified`（PT 完结包印证） | `mediaflow_pt_tentative_lower_bound`（PT 暂定下界待复核） | `auto_priority_recheck`（分歧暂定待复核） | `single_tmdb` / `single_douban` / `single_bangumi` / `single_authority` | `manual`（人工锁定）
- `evidence_level`：`confirmed_dual_authority` | `confirmed_complete_pack` | `manual_locked` | `tentative_lower_bound` | `inconclusive` | `conflict` | `single_source` | `unavailable`（注：`confirmed_episodes` 与 `tentative_episodes` 互斥表示本轮确认态或暂定态，暂定值绝不单凭等于已播集数宣告整季完结）
- `needs_recheck_reason`：`""`（已确认） | `range_only` | `insufficient_evidence` | `higher_regular_episode` | `future_episode_conflict` | `season_mismatch` | `incomplete_pack` | `consensus_conflict` | `edition_mismatch` | `observed_lower_bound` | `out_of_range` | `pt_reverify_*`
- `episode_type`：`standard`（正片） | `finale`（季终正片） | `special`（特典/S00） | `trailer`（预告/花絮）
- `episode_air_time_precision`：`exact`（精确到时刻） | `date`（仅日期） | `none`（无排期）

---

## 二、`/api/v1` 核心业务接口总览

| 方法 | 路径 | 简要说明 |
| :--- | :--- | :--- |
| `GET` | `/api/v1/works/{{media_type}}/{{tmdb_id}}` | 获取单部作品完整权威资料（支持未入库实时建档） |
| `GET` | `/api/v1/works/tv/{{tmdb_id}}/seasons/{{season_number}}` | 获取指定剧集单季总集数裁决、播期统计与分集清单 |
| `POST` | `/api/v1/works/batch-summary` | 千剧高频批量播期与集数裁决摘要（单次最多 500 部） |
| `GET` | `/api/v1/changes` | 严格递增游标增量变更流（含删除事件与游标过期检测） |
| `GET` | `/api/v1/search` | 本地多语种/简繁/拼音/演职员/ID 组合检索 |
| `GET` | `/api/v1/lookup/external` | 按外部平台 ID（豆瓣/IMDb/NeoDB/Bangumi）反查本地作品 |
| `POST` | `/api/v1/ingest/batch` | 批量异步预入库投递（单次最多 2000 部） |
| `GET` | `/api/v1/ingest/jobs/{{job_id}}` | 查询批量入库任务实时进度与单条明细 |

---

## 三、接口详细说明

### 1. 获取单部作品完整权威资料

- **端点**：`GET /api/v1/works/{{media_type}}/{{tmdb_id}}`
- **路径参数**：
  - `media_type`（必填）：`tv` 或 `movie`
  - `tmdb_id`（必填）：TMDB 正整数 ID
- **查询参数**：
  - `include`（默认 `seasons,cast`）：逗号分隔，可选 `seasons`、`episodes`、`cast`、`episode_groups`（包含 `episodes` 时会自动包含 `seasons`）
  - `regular_only`（默认 `false`）：为 `true` 时分集仅返回正片（`is_regular = true`），过滤预告片/花絮
  - `auto_fetch`（默认 `true`）：本地未收录时实时拉取 TMDB 骨架秒级建档并异步补抓豆瓣/Bangumi/NeoDB
- **返回对象**：`WorkDetail`（详见第四节数据模型）。

### 2. 获取剧集单季裁决与分集明细

- **端点**：`GET /api/v1/works/tv/{{tmdb_id}}/seasons/{{season_number}}`
- **路径参数**：
  - `tmdb_id`（必填）：剧集 TMDB ID
  - `season_number`（必填）：季号（`0` 表示 S00 特典季，`1+` 为正片季）
- **查询参数**：
  - `regular_only`（默认 `false`）：仅返回正片分集
  - `auto_fetch`（默认 `true`）：本地无该作品时先拉取 TMDB 骨架
- **返回对象**：`SeasonDetail`，并额外附加顶层作品上下文字段：`tmdb_id`、`work_title`、`work_status`、`sync_status`、`data_version`。

### 3. 批量查询作品播期与总集数摘要

- **端点**：`POST /api/v1/works/batch-summary`
- **请求体（JSON）**：
  ```json
  {{
    "media_type": "tv",
    "tmdb_ids": [1399, 94997],
    "compact": true
  }}
  ```
  - `media_type`：`tv` 或 `movie`（默认 `tv`）
  - `tmdb_ids`：正整数数组，长度 `1 ~ 500`（后端自动去重）
  - `compact`：布尔值（默认 `false`）。为 `true` 时仅返回播期与集数核心裁决列，进一步缩小响应体。
- **返回结构（JSON）**：
  - `found_count`：命中作品数
  - `missing_tmdb_ids`：本地尚未收录的 TMDB ID 列表
  - `items`：以字符串化 `tmdb_id` 为键的映射对象（`map<string, BatchWorkSummaryItem>`），每项附带精简 `seasons` 数组（`season_number`、`season_air_date`、`total_episodes`、`season_broadcast_status`、`continuing_announcement`、`adjudication_source`、`regular_episode_count`、`aired_regular_count`、`last_episode_air_date`、`next_episode_air_date`）。

### 4. 增量变更流（游标轮询）

- **端点**：`GET /api/v1/changes`
- **查询参数**：
  - `since_seq`（默认 `0`，`>= 0`）：上次同步记录的 `next_seq`
  - `limit`（默认 `200`，范围 `1 ~ 1000`）
- **返回字段**：
  - `since_seq` / `next_seq` / `latest_seq` / `earliest_available_seq`
  - `cursor_expired`（bool）：为 `true` 时表示游标超前或已早于日志保留窗口，下游应改走全量对账
  - `cursor_expired_reason`：`null` | `cursor_ahead_of_latest` | `cursor_behind_retention`
  - `has_more`（bool）：是否仍有后续批次可立即继续拉取
  - `changes`：事件数组，每项包含 `seq`、`action`（`upsert` | `deleted`）、`media_type`、`tmdb_id`、`data_version`、`change_scope`、`summary`、`changed_at`。

### 5. 多维本地检索

- **端点**：`GET /api/v1/search`
- **查询参数**：
  - `q`（默认 `""`）：支持简繁体、原名、英文名、别名、全拼/首字母、演职员/角色名、外部 ID 或精确 `tmdb_id`
  - `media_type`：`tv` | `movie`
  - `category_group`：`movie` | `tv` | `anime`
  - `sub_category`：二级子分类中文名（如 `国产剧`、`日本番剧`）
  - `year`：发行/首播年份（整数）
  - `country`：ISO 国家/地区代码（如 `CN`、`US`、`JP`、`KR`）
  - `sort_by`（默认 `updated_desc`）：`updated_desc` | `air_date_desc` | `rating_desc` | `created_desc`
  - `page`（默认 `1`，`>= 1`）、`page_size`（默认 `20`，`1 ~ 100`）
- **返回字段**：`total`、`page`、`page_size`、`items`（不含 `seasons` 的作品基础信息列表）。

### 6. 外部平台 ID 反查

- **端点**：`GET /api/v1/lookup/external`
- **查询参数**：
  - `source`（必填）：`imdb` | `douban` | `neodb` | `bangumi`
  - `external_id`（必填）：外部平台条目 ID（如 `tt0944947`、`35267208`）
- **返回字段**：`source`、`external_id`、`matches`（每项含 `tmdb_id`、`media_type`、`category_group`、`sub_category`、`title`、`release_year`、`season_number`、`confidence`）。

### 7. 批量异步预入库投递

- **端点**：`POST /api/v1/ingest/batch`
- **请求体（JSON）**：
  ```json
  {{
    "media_type": "tv",
    "tmdb_ids": [1399, 94997],
    "priority": "high"
  }}
  ```
  - `media_type`：`tv` 或 `movie`（默认 `tv`）
  - `tmdb_ids`：正整数数组，长度 `1 ~ 2000`
  - `priority`：`fast` | `high` | `bulk`（默认 `high`）
- **返回字段**：`job_id`、`total`、`submitted_count`、`duplicate_count`、`skipped_count`、`enqueued`、`status`。

### 8. 查询批量入库任务状态

- **端点**：`GET /api/v1/ingest/jobs/{{job_id}}`
- **查询参数**：
  - `include_items`（默认 `false`）：为 `true` 时附带最多 200 条单条明细 `items`
- **返回字段**：`id`、`job_id`、`job_name`、`job_kind`、`media_type`、`source_format`、`priority`、`status`、`needs_reconciliation`、`submitted_count`、`duplicate_count`、`skipped_count`、`total_count`、`processed_count`、`success_count`、`partial_count`、`failed_count`、`item_skipped_count`、`pending_count`、`running_count`、`failed_items`、`created_at`、`updated_at`、`finished_at`、`items`（可选）。

---

## 四、核心数据模型（WorkDetail / SeasonDetail / EpisodeDetail）

### 1. `WorkDetail` 顶层字段

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `id` / `tmdb_id` | `int64` | 本地主键 ID / TMDB ID |
| `media_type` | `string` | `tv` \\| `movie` |
| `category_group` / `category_group_label` / `sub_category` | `string` | 标准三级分类编码、中文大类与二级子分类 |
| `external_ids` | `object` | `imdb_id`、`douban_id`、`neodb_uuid`、动漫含 `bangumi_id` |
| `title` / `original_title` / `en_title` / `sort_title` | `string` | 中文权威标题、原语种名、英文名、排序键 |
| `aliases` / `genres` / `tags` / `studios` | `string[]` | 别名、类型、标签、制作公司 |
| `origin_country` / `countries_zh` | `string[]` | 国家代码与中文地区名 |
| `original_language` / `language_zh` | `string` | 原语种代码与中文语种名 |
| `is_anime` | `bool` | 是否归类为动漫 |
| `first_air_date` / `end_date` / `release_year` | `string?` / `int32?` | 首播/上映日期、完结日期、年份 |
| `theatrical_date` / `digital_date` / `physical_date` | `string?` | 院线 / 流媒体数字版 / 蓝光碟片发行日 |
| `work_status` / `sync_status` / `needs_recheck` | `string` / `bool` | 播映状态、同步完备态、是否待周期自愈复核 |
| `overview` / `tagline` / `content_rating` | `string` | 简介、宣传语、分级 |
| `episode_run_time` | `int32?` | 单集/片长（分钟） |
| `community_rating` / `multi_ratings` | `double?` / `map` | 综合评分与各源明细（`score`、`votes`、`weights`） |
| `poster_url` / `poster_local` | `string?` / `bool` | 本地持久化海报绝对 URL 与落盘标记 |
| `seasons_present` | `int32[]` | 当前存在的季号列表 |
| `adjudication_summary` | `string` | 季级自动裁决摘要说明 |
| `field_locks` | `map<string, bool>` | 人工锁定字段表 |
| `data_version` / `is_demo` | `int64` / `bool` | 递增版本号 / 演示数据标记 |
| `last_synced_at` / `created_at` / `updated_at` | `string?` | 时间戳 |
| `credits` / `cast` / `directors` / `writers` | `CreditEntry[]` | 当 `include` 含 `cast` 时返回 |
| `seasons` | `SeasonDetail[]` | 当 `include` 含 `seasons` 或 `episodes` 时返回 |
| `episode_groups` | `EpisodeGroup[]` | 当 `include` 含 `episode_groups` 时返回 |

### 2. `SeasonDetail` 季级字段

包含：`season_number`、`external_ids`、`season_name`、`season_overview`、`season_air_date`、`season_year`、`total_episodes`、`season_broadcast_status`、`continuing_announcement`、`adjudication_source`、`pt_evidence`、`evidence_level`、`observed_max_episode`、`confirmed_episodes`、`tentative_episodes`、`needs_recheck_reason`、`next_recheck_at`、`snapshot_completeness`、`last_complete_sync_at`、`regular_episode_count`、`aired_regular_count`、`dated_regular_count`、`last_episode_air_date`、`next_episode_air_date`、`field_locks`、`episodes`（可选）。

### 3. `EpisodeDetail` 分集字段

包含：`episode_number`、`season_number`、`episode_title`、`episode_en_title`、`episode_air_date`、`episode_air_timestamp`、`episode_air_time_precision`、`is_regular`、`episode_type`、`episode_overview`、`episode_runtime`、`field_locks`。

---

## 五、常用 `curl` 实战示例

```bash
# 1. 查询单部剧集完整资料（含单季裁决、正片分集与演职员）
curl -sS -H "X-API-Key: YOUR_API_KEY" \\
  "{api_base}/works/tv/1399?include=seasons,episodes,cast&regular_only=true"

# 2. 批量查询作品播期与总集数裁决摘要（单次最多 500 部）
curl -sS -X POST "{api_base}/works/batch-summary" \\
  -H "X-API-Key: YOUR_API_KEY" \\
  -H "Content-Type: application/json" \\
  -d '{{"media_type":"tv","tmdb_ids":[1399,94997],"compact":true}}'

# 3. 按游标增量拉取变更流
curl -sS -H "X-API-Key: YOUR_API_KEY" \\
  "{api_base}/changes?since_seq=0&limit=200"

# 4. 按豆瓣 ID 反查本地 TMDB 映射
curl -sS -H "X-API-Key: YOUR_API_KEY" \\
  "{api_base}/lookup/external?source=douban&external_id=35267208"

# 5. 批量异步预入库投递
curl -sS -X POST "{api_base}/ingest/batch" \\
  -H "X-API-Key: YOUR_API_KEY" \\
  -H "Content-Type: application/json" \\
  -d '{{"media_type":"tv","tmdb_ids":[1399,94997],"priority":"high"}}'
```

---

## 六、免鉴权系统健康探针

- `GET {site}/health` — 进程存活、服务版本号、蓝绿槽位、构建提交号与数据库模式。
- `GET {site}/readyz` — 数据库连通性、Schema 迁移版本、Redis 缓存与队列就绪校验（就绪返回 `200`，未就绪返回 `503`）。
- `GET {site}/cluster-health` — 多角色容器（API / Worker / Scheduler）脱敏在线心跳状态。
"""


def build_api_v1_proto(origin: str, app_version: str = APP_VERSION) -> str:
    site = sanitize_doc_origin(origin)
    return f"""// =============================================================================
// MediaDB Public REST API v1 Protocol Buffers Contract
// Service Version : v{app_version}
// Default Endpoint: {site}/api/v1
// Authentication  : X-API-Key: <KEY> | Authorization: Bearer <KEY> | ?api_key=<KEY>
// Timezone        : Dates use YYYY-MM-DD; exact timestamps use Asia/Shanghai (+08:00)
// =============================================================================
//
// Notes:
// 1. This schema uses standard proto3 and only imports well-known google/protobuf/struct.proto,
//    so it compiles directly with protoc / buf without external googleapis dependencies.
// 2. JSON field names match the snake_case fields returned by MediaDB FastAPI endpoints.

syntax = "proto3";

package mediadb.v1;

option go_package = "mediadb/api/v1;mediadbv1";
option java_multiple_files = true;
option java_package = "com.mediadb.api.v1";

import "google/protobuf/struct.proto";

// -----------------------------------------------------------------------------
// Service Definition (HTTP / JSON Route Mapping)
// -----------------------------------------------------------------------------

service MediaDbService {{
  // HTTP: GET /api/v1/works/{{media_type}}/{{tmdb_id}}
  // Query: include (seasons,episodes,cast,episode_groups), regular_only, auto_fetch
  rpc GetWorkDetail(GetWorkDetailRequest) returns (WorkDetail);

  // HTTP: GET /api/v1/works/tv/{{tmdb_id}}/seasons/{{season_number}}
  // Query: regular_only, auto_fetch
  rpc GetSeasonDetail(GetSeasonDetailRequest) returns (SeasonDetailResponse);

  // HTTP: POST /api/v1/works/batch-summary
  // Body: JSON BatchSummaryRequest (max 500 tmdb_ids)
  rpc BatchWorksSummary(BatchSummaryRequest) returns (BatchSummaryResponse);

  // HTTP: GET /api/v1/changes
  // Query: since_seq (>=0), limit (1..1000)
  rpc GetIncrementalChanges(GetIncrementalChangesRequest) returns (IncrementalChangesResponse);

  // HTTP: GET /api/v1/search
  // Query: q, media_type, category_group, sub_category, year, country, sort_by, page, page_size
  rpc SearchWorks(SearchWorksRequest) returns (SearchWorksResponse);

  // HTTP: GET /api/v1/lookup/external
  // Query: source (imdb|douban|neodb|bangumi), external_id
  rpc LookupExternal(LookupExternalRequest) returns (LookupExternalResponse);

  // HTTP: POST /api/v1/ingest/batch
  // Body: JSON BatchIngestRequest (max 2000 tmdb_ids)
  rpc BatchIngestWorks(BatchIngestRequest) returns (BatchIngestResponse);

  // HTTP: GET /api/v1/ingest/jobs/{{job_id}}
  // Query: include_items
  rpc GetIngestJobStatus(GetIngestJobStatusRequest) returns (IngestJobStatus);

  // HTTP: GET /health (no auth required)
  rpc GetHealth(EmptyRequest) returns (HealthResponse);

  // HTTP: GET /readyz (no auth required; HTTP 200 ready / 503 not_ready)
  rpc GetReadyz(EmptyRequest) returns (ReadyzResponse);

  // HTTP: GET /cluster-health (no auth required; sanitized public probe)
  rpc GetClusterHealth(EmptyRequest) returns (ClusterHealthResponse);
}}

// -----------------------------------------------------------------------------
// Request Messages
// -----------------------------------------------------------------------------

message EmptyRequest {{}}

message GetWorkDetailRequest {{
  string media_type = 1; // "tv" | "movie"
  int64 tmdb_id = 2;
  string include = 3;    // comma-separated: seasons,episodes,cast,episode_groups
  bool regular_only = 4;
  bool auto_fetch = 5;
}}

message GetSeasonDetailRequest {{
  int64 tmdb_id = 1;
  int32 season_number = 2;
  bool regular_only = 3;
  bool auto_fetch = 4;
}}

message BatchSummaryRequest {{
  string media_type = 1;          // "tv" | "movie"
  repeated int64 tmdb_ids = 2;    // 1..500 positive TMDB IDs
  bool compact = 3;               // true returns minimal broadcast/adjudication columns
}}

message GetIncrementalChangesRequest {{
  int64 since_seq = 1; // >= 0
  int32 limit = 2;     // 1..1000 (default 200)
}}

message SearchWorksRequest {{
  string q = 1;
  optional string media_type = 2;     // "tv" | "movie"
  optional string category_group = 3; // "movie" | "tv" | "anime"
  optional string sub_category = 4;
  optional int32 year = 5;
  optional string country = 6;        // ISO-3166-1 alpha-2, e.g. CN, US, JP, KR
  string sort_by = 7;                 // updated_desc | air_date_desc | rating_desc | created_desc
  int32 page = 8;                     // >= 1
  int32 page_size = 9;                // 1..100
}}

message LookupExternalRequest {{
  string source = 1;      // "imdb" | "douban" | "neodb" | "bangumi"
  string external_id = 2;
}}

message BatchIngestRequest {{
  string media_type = 1;       // "tv" | "movie"
  repeated int64 tmdb_ids = 2; // 1..2000 positive TMDB IDs
  string priority = 3;         // "fast" | "high" | "bulk"
}}

message GetIngestJobStatusRequest {{
  int64 job_id = 1;
  bool include_items = 2;
}}

// -----------------------------------------------------------------------------
// Core Domain Models
// -----------------------------------------------------------------------------

message ExternalIds {{
  optional string imdb_id = 1;
  optional string douban_id = 2;
  optional string neodb_uuid = 3;
  optional string bangumi_id = 4; // present for anime works/seasons
}}

message RatingDetail {{
  optional double score = 1;
  optional int64 votes = 2;
  repeated double weights = 3; // optional 5-star to 1-star percentages (e.g. Douban)
}}

message CreditEntry {{
  int64 person_id = 1;
  string name = 2;
  string original_name = 3;
  string role = 4;
  optional string avatar_url = 5;
  bool avatar_local = 6;
  int32 order = 7;
  string credit_type = 8; // "director" | "writer" | "cast"
}}

message EpisodeDetail {{
  int32 episode_number = 1;
  int32 season_number = 2;
  string episode_title = 3;
  string episode_en_title = 4;
  optional string episode_air_date = 5;       // YYYY-MM-DD
  optional string episode_air_timestamp = 6;  // ISO-8601 +08:00
  string episode_air_time_precision = 7;      // "exact" | "date" | "none"
  bool is_regular = 8;
  string episode_type = 9;                    // "standard" | "finale" | "special" | "trailer"
  string episode_overview = 10;
  optional int32 episode_runtime = 11;
  map<string, bool> field_locks = 12;
}}

message SeasonDetail {{
  int32 season_number = 1;
  ExternalIds external_ids = 2;
  string season_name = 3;
  string season_overview = 4;
  optional string season_air_date = 5;        // YYYY-MM-DD
  optional int32 season_year = 6;
  optional int32 total_episodes = 7;
  string season_broadcast_status = 8;         // "finished" | "airing" | "upcoming" | "unknown"
  bool continuing_announcement = 9;
  string adjudication_source = 10;
  google.protobuf.Struct pt_evidence = 11;
  string evidence_level = 12;
  int32 observed_max_episode = 13;
  optional int32 confirmed_episodes = 14;
  optional int32 tentative_episodes = 15;
  string needs_recheck_reason = 16;
  optional string next_recheck_at = 17;
  bool snapshot_completeness = 18;
  optional string last_complete_sync_at = 19;
  int32 regular_episode_count = 20;
  int32 aired_regular_count = 21;
  int32 dated_regular_count = 22;
  optional string last_episode_air_date = 23; // YYYY-MM-DD
  optional string next_episode_air_date = 24; // ISO-8601 +08:00
  map<string, bool> field_locks = 25;
  repeated EpisodeDetail episodes = 26;
}}

message SeasonDetailResponse {{
  int32 season_number = 1;
  ExternalIds external_ids = 2;
  string season_name = 3;
  string season_overview = 4;
  optional string season_air_date = 5;
  optional int32 season_year = 6;
  optional int32 total_episodes = 7;
  string season_broadcast_status = 8;
  bool continuing_announcement = 9;
  string adjudication_source = 10;
  google.protobuf.Struct pt_evidence = 11;
  string evidence_level = 12;
  int32 observed_max_episode = 13;
  optional int32 confirmed_episodes = 14;
  optional int32 tentative_episodes = 15;
  string needs_recheck_reason = 16;
  optional string next_recheck_at = 17;
  bool snapshot_completeness = 18;
  optional string last_complete_sync_at = 19;
  int32 regular_episode_count = 20;
  int32 aired_regular_count = 21;
  int32 dated_regular_count = 22;
  optional string last_episode_air_date = 23;
  optional string next_episode_air_date = 24;
  map<string, bool> field_locks = 25;
  repeated EpisodeDetail episodes = 26;
  int64 tmdb_id = 27;
  string work_title = 28;
  string work_status = 29;
  string sync_status = 30;
  int64 data_version = 31;
}}

message EpisodeGroupMember {{
  optional int32 season_number = 1;
  optional int32 episode_number = 2;
  optional int32 order = 3;
}}

message EpisodeSubGroup {{
  string name = 1;
  optional int32 order = 2;
  repeated EpisodeGroupMember episodes = 3;
}}

message EpisodeGroup {{
  string group_id = 1;
  string group_name = 2;
  int32 group_type = 3;
  int32 episode_count = 4;
  int32 group_count = 5;
  repeated EpisodeSubGroup groups = 6;
}}

message WorkDetail {{
  int64 id = 1;
  int64 tmdb_id = 2;
  string media_type = 3; // "tv" | "movie"
  string category_group = 4;
  string category_group_label = 5;
  string sub_category = 6;
  ExternalIds external_ids = 7;
  string title = 8;
  string original_title = 9;
  string en_title = 10;
  repeated string aliases = 11;
  string sort_title = 12;
  bool is_anime = 13;
  optional string first_air_date = 14; // YYYY-MM-DD
  optional int32 release_year = 15;
  string work_status = 16;             // "ended" | "returning" | "upcoming" | "unknown"
  optional string end_date = 17;       // YYYY-MM-DD
  string overview = 18;
  string tagline = 19;
  repeated string genres = 20;
  repeated string tags = 21;
  repeated string origin_country = 22;
  repeated string countries_zh = 23;
  string original_language = 24;
  string language_zh = 25;
  optional int32 episode_run_time = 26;
  optional double community_rating = 27;
  map<string, RatingDetail> multi_ratings = 28;
  string content_rating = 29;
  repeated string studios = 30;
  optional string poster_url = 31;
  bool poster_local = 32;
  repeated int32 seasons_present = 33;
  optional string theatrical_date = 34;
  optional string digital_date = 35;
  optional string physical_date = 36;
  string sync_status = 37;             // "skeleton" | "enriching" | "partial" | "ready"
  bool needs_recheck = 38;
  string adjudication_summary = 39;
  map<string, bool> field_locks = 40;
  int64 data_version = 41;
  bool is_demo = 42;
  optional string last_synced_at = 43;
  optional string created_at = 44;
  optional string updated_at = 45;
  repeated CreditEntry credits = 46;
  repeated CreditEntry cast = 47;
  repeated CreditEntry directors = 48;
  repeated CreditEntry writers = 49;
  repeated SeasonDetail seasons = 50;
  repeated EpisodeGroup episode_groups = 51;
}}

// -----------------------------------------------------------------------------
// Batch Summary / Changes / Search / Lookup / Ingest Responses
// -----------------------------------------------------------------------------

message BatchSeasonSummary {{
  int32 season_number = 1;
  optional string season_air_date = 2;
  optional int32 total_episodes = 3;
  string season_broadcast_status = 4;
  bool continuing_announcement = 5;
  string adjudication_source = 6;
  int32 regular_episode_count = 7;
  int32 aired_regular_count = 8;
  optional string last_episode_air_date = 9;
  optional string next_episode_air_date = 10;
}}

message BatchWorkSummaryItem {{
  int64 tmdb_id = 1;
  string media_type = 2;
  optional string category_group = 3;  // omitted when compact=true
  optional string sub_category = 4;    // omitted when compact=true
  string title = 5;
  optional string original_title = 6;  // omitted when compact=true
  optional string en_title = 7;        // omitted when compact=true
  optional string first_air_date = 8;  // omitted when compact=true
  optional int32 release_year = 9;     // omitted when compact=true
  string work_status = 10;
  optional string end_date = 11;       // omitted when compact=true
  repeated string origin_country = 12; // omitted when compact=true
  repeated string genres = 13;         // omitted when compact=true
  optional int32 episode_run_time = 14;// omitted when compact=true
  repeated int32 seasons_present = 15;
  string sync_status = 16;
  bool needs_recheck = 17;
  optional string adjudication_summary = 18; // omitted when compact=true
  int64 data_version = 19;
  optional string theatrical_date = 20;      // omitted when compact=true
  optional string digital_date = 21;         // omitted when compact=true
  optional string physical_date = 22;        // omitted when compact=true
  repeated BatchSeasonSummary seasons = 23;
}}

message BatchSummaryResponse {{
  int32 found_count = 1;
  repeated int64 missing_tmdb_ids = 2;
  map<string, BatchWorkSummaryItem> items = 3; // key is stringified tmdb_id
}}

message ChangeEvent {{
  int64 seq = 1;
  string action = 2;       // "upsert" | "deleted"
  string media_type = 3;
  int64 tmdb_id = 4;
  int64 data_version = 5;
  string change_scope = 6;
  string summary = 7;
  string changed_at = 8;
}}

message IncrementalChangesResponse {{
  int64 since_seq = 1;
  int64 next_seq = 2;
  int64 latest_seq = 3;
  optional int64 earliest_available_seq = 4;
  bool cursor_expired = 5;
  optional string cursor_expired_reason = 6; // "cursor_ahead_of_latest" | "cursor_behind_retention"
  bool has_more = 7;
  repeated ChangeEvent changes = 8;
}}

message SearchWorksResponse {{
  int64 total = 1;
  int32 page = 2;
  int32 page_size = 3;
  repeated WorkDetail items = 4; // base work payload without nested seasons/cast
}}

message ExternalLookupMatch {{
  int64 tmdb_id = 1;
  string media_type = 2;
  string category_group = 3;
  string sub_category = 4;
  string title = 5;
  optional int32 release_year = 6;
  optional int32 season_number = 7;
  double confidence = 8;
}}

message LookupExternalResponse {{
  string source = 1;
  string external_id = 2;
  repeated ExternalLookupMatch matches = 3;
}}

message BatchIngestResponse {{
  int64 job_id = 1;
  int32 total = 2;
  int32 submitted_count = 3;
  int32 duplicate_count = 4;
  int32 skipped_count = 5;
  int32 enqueued = 6;
  string status = 7;
}}

message IngestJobItem {{
  int64 id = 1;
  string media_type = 2;
  int64 tmdb_id = 3;
  string source_origin = 4;
  string status = 5; // "pending" | "claimed" | "succeeded" | "partial" | "failed" | "skipped"
  int32 attempt_count = 6;
  int32 max_attempts = 7;
  int32 lease_generation = 8;
  optional string next_retry_at = 9;
  optional string lease_expires_at = 10;
  optional string error_category = 11;
  optional string error_message = 12;
  google.protobuf.Struct failed_seasons_by_source = 13;
  google.protobuf.Struct result_summary = 14;
  optional string updated_at = 15;
}}

message IngestJobStatus {{
  int64 id = 1;
  int64 job_id = 2;
  string job_name = 3;
  string job_kind = 4;
  string media_type = 5;
  string source_format = 6;
  string priority = 7;
  string status = 8;
  bool needs_reconciliation = 9;
  int32 submitted_count = 10;
  int32 duplicate_count = 11;
  int32 skipped_count = 12;
  int32 total_count = 13;
  int32 processed_count = 14;
  int32 success_count = 15;
  int32 partial_count = 16;
  int32 failed_count = 17;
  int32 item_skipped_count = 18;
  int32 pending_count = 19;
  int32 running_count = 20;
  repeated google.protobuf.Struct failed_items = 21;
  string created_at = 22;
  string updated_at = 23;
  optional string finished_at = 24;
  repeated IngestJobItem items = 25; // populated when include_items=true
}}

// -----------------------------------------------------------------------------
// Health & Operations Probes
// -----------------------------------------------------------------------------

message HealthResponse {{
  string service = 1;
  string version = 2;
  string slot = 3;
  string build_commit = 4;
  string release_tag = 5;
  string app_role = 6;
  string env_mode = 7;
  string schema_version = 8;
  string status = 9;
  string db_mode = 10;
  bool docs_enabled = 11;
  bool queue_running = 12;
  bool scheduler_running = 13;
}}

message ReadyzDatabaseCheck {{
  bool ok = 1;
  bool connected = 2;
  bool schema_ok = 3;
  double latency_ms = 4;
  string expected_schema_version = 5;
  string applied_schema_version = 6;
  string error = 7;
}}

message ReadyzRedisCheck {{
  bool ok = 1;
  string status = 2;
}}

message ReadyzQueueCheck {{
  bool ok = 1;
  bool running = 2;
  int32 backlog = 3;
  int32 in_flight = 4;
}}

message ReadyzSchedulerCheck {{
  bool ok = 1;
  bool running = 2;
  optional string last_patrol_at = 3;
  optional double oldest_overdue_seconds = 4;
  string last_error = 5;
}}

message ReadyzChecks {{
  ReadyzDatabaseCheck database = 1;
  ReadyzRedisCheck redis = 2;
  ReadyzQueueCheck queue = 3;
  ReadyzSchedulerCheck scheduler = 4;
}}

message ReadyzResponse {{
  string service = 1;
  string status = 2; // "ready" | "not_ready"
  string version = 3;
  string slot = 4;
  string build_commit = 5;
  string release_tag = 6;
  string app_role = 7;
  string env_mode = 8;
  string db_mode = 9;
  ReadyzChecks checks = 10;
}}

message ClusterHealthResponse {{
  string service = 1;
  string version = 2;
  string slot = 3;
  string release_tag = 4;
  string build_commit = 5;
  string status = 6;
  google.protobuf.Struct details = 7;
}}
"""
