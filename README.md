# dysync-bridge

Rust 中间层服务端：跑在 NAS（fnOS Docker）上，位于 DysyncApp 与旧版抖小云
（dysync.net）之间。把抖小云的视频元数据同步到本地 SQLite 并建索引，
给 App 提供统一、快速的信息流 API；播放流 Range 透传代理，封面/头像本地缓存。
抖小云只需局域网可达，不必再暴露公网。

设计文档见 dysync-server-design/DESIGN.md（本仓库为阶段一 MVP）。

## 部署（fnOS Docker）

镜像由 GitHub Actions 自动构建推送到 GHCR，NAS 上直接拉取：

```bash
docker pull ghcr.io/x1027966382/dysync-bridge:latest
```

用仓库里的 `docker-compose.yml`（fnOS Docker 管理界面可导入 compose），
改好环境变量后启动：

| 变量 | 必填 | 说明 |
|---|---|---|
| `UPSTREAM_URL` | 是 | 抖小云地址，局域网地址即可，如 `http://192.168.1.10:10101` |
| `UPSTREAM_USER` / `UPSTREAM_PASS` | 是 | 抖小云账号密码（只存在服务端，不下发 App） |
| `ADMIN_USER` / `ADMIN_PASS` | 是 | App 登录中间层用的账号，自己设强密码 |
| `JWT_SECRET` | 是 | 至少 32 位随机字符串，`openssl rand -hex 32` 生成 |
| `LISTEN` | 否 | 默认 `0.0.0.0:10202` |
| `DATA_DIR` | 否 | 默认 `/data`（SQLite + 封面缓存，compose 已挂卷） |
| `SYNC_INTERVAL_SECS` | 否 | 增量同步间隔，默认 600 秒 |
| `FULL_SYNC_HOUR` | 否 | 每日全量对账的小时（0–23，UTC），不设则只在首次/手动全量 |
| `THUMB_BACKFILL` | 否 | 缩略图后台补齐开关，默认 `off`（按需实时抽帧），`on` 开启后台批量补齐 |
| `THUMB_BACKFILL_PER_MIN` | 否 | 后台补齐速率（条/分钟），默认 30 |
| `THUMB_CONCURRENCY` | 否 | 同时抽帧的 ffmpeg 数量上限，默认 2 |
| `THUMB_CACHE_MAX_MB` | 否 | 封面/缩略图缓存上限（MiB），超限按 LRU 淘汰最久未用，默认 300，`0` 不限 |
| `AVATAR_BACKFILL` | 否 | 博主头像后台补齐开关，默认 `on`，`off` 关闭 |
| `AVATAR_BACKFILL_PER_MIN` | 否 | 头像补齐速率（博主/分钟），默认 60 |

首次启动自动全量同步（5.6 万条约几分钟），之后每 10 分钟增量同步。
App 里把服务器地址改成 `http://<NAS地址>:10202`，用 `ADMIN_USER/ADMIN_PASS` 登录。

端口发布是显式双栈（compose 里分别绑 `0.0.0.0` 与 `::`）：只写
`"10202:10202"` 时 fnOS/Docker 在开启 IPv6 的环境下可能只发布到 IPv6，
表现为域名（IPv6）能连、局域网 IPv4 地址连接超时。已部署的 NAS 改完
compose 后必须重建容器才生效（只 `pull` 镜像不够）：

```bash
cd /vol1/1000/dysync && docker compose up -d
ss -tlnp | grep 10202   # 应同时看到 0.0.0.0:10202 与 [::]:10202
curl -s http://192.168.5.9:10202/api/health   # 局域网 IPv4 应返回 status ok
```

本地开发：`cargo run`（需先 export 上面必填变量），`cargo test` 跑单元测试。

## API

统一信封 `{code:0, data:...}`，错误 `{code:<HTTP状态>, message:"..."}`。
除健康检查与登录外，都需 `Authorization: Bearer <token>`；
播放/封面/头像也可用 `?token=<token>`（方便播放器/下载场景）。

| 接口 | 说明 |
|---|---|
| `GET /api/health` | 健康检查：免鉴权只回 `status/version/sha`；带 token 另回上游状态、视频总数、封面/头像/分类统计 |
| `POST /api/auth/login` | `{username,password}` → `{token,expiresAt,userName}`，token 有效期 30 天；同 IP 连续失败 5 次锁定 15 分钟（429） |
| `GET /api/feed` | 信息流。参数：`type=all\|favorite\|collect\|follow\|custom\|mix\|series`、`cateId`、`authorId`、`keyword`（标题/博主/标签全文搜索）、`category`（风格分类，见下，可与其它参数组合）、`order=random\|latest\|oldest`、`seed`（随机种子，翻页传同一种子不重不漏）、`page`、`pageSize`（≤60） |
| `GET /api/categories` | 风格分类聚合：`{items:[{name,count}], total, categorized}`，按 count 降序，仅 count>0；未分类计入「其他」 |
| `GET /api/summary` | 各分类准确计数 + 博主数 + 收藏夹/合集/短剧列表（带计数） |
| `GET /api/authors` | 博主列表：`keyword`、`page`、`pageSize`、`sort=count\|recent` |
| `GET /api/video/{id}` | 视频详情 |
| `GET /api/video/{id}/play` | 播放流代理，Range 透传（支持拖动进度） |
| `GET /api/video/{id}/cover` | 封面：本地缓存 → 实体封面 → ffmpeg 抽帧生成（宽 360 JPEG）后缓存 |
| `GET /api/video/{id}/avatar` | 博主头像（按视频找博主） |
| `GET /api/author/{id}/avatar` | 博主头像（按博主 ID） |
| `GET /api/sync/status` | 同步状态：运行中/模式/上游状态/上次结果/水位线 |
| `POST /api/sync/run?mode=incremental\|full` | 手动触发同步（异步） |

feed 条目示例：

```json
{
  "id": "2102552555455557632", "title": "...", "authorId": "...", "author": "...",
  "type": "follow", "typeName": "关注", "typeCode": 3,
  "cateId": null, "cateName": null, "category": "美食", "tags": ["美食"],
  "coverUrl": "/api/video/2102552555455557632/cover",
  "avatarUrl": "/api/video/2102552555455557632/avatar",
  "playUrl": "/api/video/2102552555455557632/play",
  "fileSize": 12345678, "resolution": "1080x1920",
  "durationMs": null, "width": null, "height": null,
  "createTime": 1735689600000, "syncTime": 1735689600000, "playable": true
}
```

`coverUrl/avatarUrl/playUrl` 为相对路径，App 拼当前服务器地址。

示例：

```bash
TOKEN=$(curl -s -X POST localhost:10202/api/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"username":"admin","password":"你的密码"}' | jq -r .data.token)
curl -s "localhost:10202/api/feed?type=follow&order=random&seed=42&page=1&pageSize=20" \
  -H "Authorization: Bearer $TOKEN"
curl -s localhost:10202/api/sync/status -H "Authorization: Bearer $TOKEN"
```

## 架构

```
DysyncApp ──▶ dysync-bridge (axum + SQLite) ──▶ 抖小云旧版 :10101
                 │  sync worker 定时拉 paged 接口增量同步
                 │  元数据落 SQLite + FTS5 trigram 全文索引
                 └  播放流 Range 透传 / 封面头像文件缓存
```

- 同步：增量按 `syncTime` 水位线倒序拉取；全量对账软删已消失条目；
  收藏夹列表走上游 cate 接口，不可用时从视频 `cateId` 反推。
- 缩略图：封面缺失/失效时用 ffmpeg 从播放流抽帧（长视频取 10% 处，否则第 1 秒，
  失败退到第 0 秒），同 id 并发只抽一次，全局并发受 `THUMB_CONCURRENCY` 限制；
  默认按需实时抽帧（`THUMB_BACKFILL=off`），不后台批量补齐，避免 5.6 万条
  缩略图占满 NAS 硬盘；设 `THUMB_BACKFILL=on` 后按 `THUMB_BACKFILL_PER_MIN`
  速率补齐无封面视频（同步期间暂停）。封面缓存（实体封面+抽帧）总量受
  `THUMB_CACHE_MAX_MB` 限制（默认 300 MiB），超限按 LRU（命中刷新 mtime）
  淘汰最久未用，插入后与每 10 分钟各检查一次；被淘汰的下次请求重新抽帧。
  失败记录在 `thumb_state` 表退避重试（最多 3 次后冷却 7 天）。
  `/api/health` 与 `/api/sync/status` 的 `thumbs` 字段给出
  cached/failed/pending/backfillEnabled/cacheBytes/cacheMaxBytes。
- 头像：同步保存实体 `AuthorAvatar`（抖小云本地路径）与 `AuthorAvatarUrl`（抖音 CDN）
  两个字段；取图顺序为本地按博主缓存 → CDN（带抖音 Referer+浏览器 UA 过防盗链，
  校验图片魔数后永久缓存）→ 由本地路径推导的上游静态路径（`/.avatars/{uid}.jpg` 等）
  → 上游头像接口（新版抖小云）。后台按 `AVATAR_BACKFILL_PER_MIN` 速率补齐全部博主
  （同步期间暂停），失败记录在 `avatar_state` 表退避重试；`avatars` 字段给出计数。
  升级后旧库自动加列，头像路径在下一次同步（增量/全量）时补齐。
- 风格分类（A+B）：抖音官方三级标签（tag1/2/3）为最强信号，细标签权重高于粗标签
  （生活/美食 → 美食）；再用标题话题（#hashtag）与标题关键词映射到风格词表：
  萌宠 / 汽车 / 游戏 / 舞蹈 / 美食 / 体育 / 旅行 / 科技 / 时尚 / 颜值 / 音乐 / 影视 /
  搞笑 / 情感 / 知识 / 日常（如人文社科/历史/财经/军事 → 知识，动漫/短剧 → 影视，
  三农/亲子/职场 → 日常，明星/变装 → 颜值，穿搭/美妆 → 时尚）。分类物化在
  `videos.category` 列：新/变更行在同步 upsert 时直接分类，同步后重算并用
  博主多数投票补齐无信号条目（博主已分类 ≥5 条且某风格占比 ≥70%）；
  仍无分类的归入「其他」。`GET /api/categories` 给各风格计数，
  `GET /api/feed?category=舞蹈` 按风格筛选（可与 type/authorId/keyword/order 组合），
  feed 条目带 `category` 字段。`/api/health` 的 `categories` 字段给出
  total/categorized/uncategorized 及官方标签覆盖率（tagCovered/tagCoverage）。
  旧库升级自动加列并回填分类，无需手动迁移。
- 鉴权：中间层自有 JWT（HS256），与抖小云凭据解耦，App 拿不到抖小云密码。
- 安全：登录按 IP 限流（连续失败 5 次锁 15 分钟）；无 CORS（原生 App 不需要）；播放流代理无总超时（仅无数据 30 秒断开），接口请求 30 秒总超时；封面/头像抓取流式限读 5MiB。镜像构建先跑测试+clippy，health 的 `sha` 可确认 NAS 拉到的镜像版本。
- 资源：空闲内存 <50MB，单容器，数据在 `/data` 卷。

## 已知限制（MVP）

- 时长/宽高（`durationMs/width/height`）暂未补全（阶段三 ffprobe）。
- 无管理删除/去重/Web 管理页（阶段二）。
- 公网暴露时仍建议放在反代后面并开启 HTTPS（登录已限流、health 免鉴权只回状态与版本）。
