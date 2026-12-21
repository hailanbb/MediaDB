# MediaDB · 自建全自动影视媒体资料平台

面向 **MediaFlow** 的全自动免人工审核影视（**电影 / 电视剧 / 动漫剧**）权威资料中台。以 **TMDB + 豆瓣** 为双核心权威源（辅以 **Bangumi** 动漫分集/声优与 **NeoDB** 跨站 ID 桥接），当双源存在分歧时自动联动 **MediaFlow PT 资源搜索** 进行完结包/最高单集智能印证与周期自愈对齐。

---

## 一、核心特性

1. **三级标准化分类看板与多维资料库**：
   - **电影**：`全部 | 华语 | 欧美 | 韩国 | 日本 | 其他`
   - **电视剧**：`全部 | 国产剧 | 欧美剧 | 日剧 | 韩剧 | 综艺 | 纪录片 | 短剧 | 其他`
   - **动漫剧**：`全部 | 日本番剧 | 国产动画 | 欧美动画 | 其他`
   - 默认按**最近更新时间（由新至旧）**排列，支持片名/繁体/别名/拼音/导演主演/TMDB ID/IMDb ID、年代、播映状态多维组合筛选与排序。
2. **豆瓣风作品详情页 + 仅保留双核心海报本地落盘**：
   - 点击任意作品海报或标题直达豆瓣风详情页（三栏头部、豆瓣评分及 5星~1星百分比条形图、剧情简介、演职员写真墙、分季分集清单、按需折叠的资料编辑与四源快照对比）；
   - **仅保留作品主海报与演职员海报**，全部自动按两级数字分桶永久落盘本地 `./data/posters/` 并由 `/posters/...` 直接零开销输出（已彻底移除 Emby NFO 直出、TMDB v3 兼容层、远程图片代理网关及冗余背景图/剧照/单季海报）。
3. **100% 全自动免人工审核智能裁决引擎**：
   - **第一级（双源一致直通）**：TMDB 与豆瓣一致（或单权威源有效）直接采纳；
   - **第二级（MediaFlow Open API v1 PT 搜种智能印证）**：TMDB 与豆瓣总集数不一致时，自动调用 MediaFlow `POST /api/open/v1/pt/search`（标准 `data-meta` 信封），直接消费 `arbiter_summary`（`complete_pack_consensus` 整季包共识与 4 层防噪声 `max_observed_episode` 最高集号）及种子标题印证采纳；
   - **第三级（周期自动重抓自愈）**：连载前期暂未出完结包或批量期豆瓣冷却的作品自动暂定并排入周期自动重抓计划，待外部源修正或 PT 出完结包后自动对齐，全程零人工审核。
4. **Emby 服务器 API 差量同步 + 多格式批量导入并存**：
   - **Emby API 主力通道**：直连 Emby 服务器拉取顶层 `Movie` 与 `Series`（支持按媒体库勾选过滤，支持 `ProviderIds.Tmdb` → 路径 `[tmdbid=...]` → `ProviderIds.Imdb` 三级提纯），毫秒级本地库差量去重，并支持开启 **定时自动差量同步新增作品**；
   - **文件与智能文本通道**：原生支持 **Excel (`.xlsx`)**、**CSV (`.csv`)**、**JSON / JSONL** 文件上传（内置标准模板下载）及智能文本/TMDB 网址混合粘贴。

---

## 二、Windows 11 本地启动与测试

### 1. 一键启动
- 直接双击项目根目录的 **`start.bat`**（推荐）；
- 或在命令行运行：
  ```powershell
  .\.venv\Scripts\python.exe -m uvicorn app.main:app --app-dir backend --host 127.0.0.1 --port 8000
  ```

### 2. 访问入口与默认凭证
- **Web 管理控制台**：`http://127.0.0.1:8000`
- **Swagger 交互 API 文档**：`http://127.0.0.1:8000/docs`
- **初始管理员账号**：`admin` / `mediadb-admin`（可在 `.env` 修改）
- **默认下游 API Key**：`md_dev_mediaflow_key_2026`

---

## 三、MediaFlow 下游 REST API 速查

所有 `/api/v1/...` 接口均兼容 `?api_key=<KEY>`、`Authorization: Bearer <KEY>` 与 `X-API-Key: <KEY>`：

- 单作品完整详情：`GET /api/v1/works/{movie|tv}/{tmdb_id}?include=seasons,episodes,cast,episode_groups`
- 单季纯净正片：`GET /api/v1/works/tv/{tmdb_id}/seasons/{season_number}?regular_only=true`
- 批量摘要速查（单次最多 500 部）：`POST /api/v1/works/batch-summary`
- 游标增量变更流：`GET /api/v1/changes?since_seq=0`
- 多维检索：`GET /api/v1/search?q=...&category_group=tv&sub_category=国产剧`
- 跨平台外部 ID 反查：`GET /api/v1/lookup/external?source=douban&external_id=...`
- 批量异步预入库：`POST /api/v1/ingest/batch`

---

## 四、Ubuntu 生产部署与交互式运维（Docker + `mediadb.sh`）

在 Ubuntu 22.04 / 24.04 LTS 上以 root 操作，将 [mediadb.sh](https://github.com/hailanbb/MediaDB/raw/main/mediadb.sh) 单独上传至 `/root/docker/MediaDB/`，执行以下命令。

```bash
cd /root/docker/MediaDB
bash mediadb.sh --install
```

脚本从公开仓库 `hailanbb/MediaDB` 的 `main` 分支拉取源码，默认使用 SQLite，直接由应用提供管理台、API 和海报，无需安装 Nginx。升级期间重建应用会短暂中断访问。入口为 `http://服务器IP:5217`。安装时生成独立的管理员密码，保存在服务器 `/root/docker/MediaDB/app/.env` 的 `MEDIADB_ADMIN_PASSWORD` 中。首次登录后在后台配置 TMDB 等数据源。请限制管理端访问范围，公网访问建议配置 HTTPS。

日常运行 `bash mediadb.sh` 打开运维菜单。需要 PostgreSQL 和 Redis 时，请在首次部署前通过菜单 1 选择生产模式。详见[部署与恢复手册](doc/PRODUCTION_DEPLOYMENT.md)。
