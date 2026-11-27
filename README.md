# Flask 日志轮转控制台

一个可直接用 Docker Compose 启动的日志代际轮转演示/服务。它模拟发布过程：

- 轮转后立即创建并可写新日志（当前代）；
- 旧写端仍持有上一代文件的追加句柄，可在旧进程退出前补写；
- 读者凭不透明游标续读，每次最多 100 行；
- 读者只有在“上一代写端已关闭”且“上一代已读到 EOF”后，下一次请求才跨到新一代；
- 每个日志只保留当前代和上一代；
- 上一代写端未关闭时，再次轮转会返回 `409`，且不改动任何文件；
- 旧写端关闭后，拒绝再向该代追加；
- 轮转不检查读者游标，不等待读者；
- 游标指向的代际已回收时，返回缺口警告，并从最早保留文件的开头续读；
- 旧写端关闭后，值班员可把保留的上一代**流式压缩成 gzip** 腾出磁盘：
  - 压缩按固定大小分块读写，不把整代日志载入内存；
  - 压缩在后台线程执行，同一日志的追加、续读和轮转都不必等待压缩完成；
  - 只有成品严格小于原文件、且目标仍是当前保留的上一代时，才原子替换原文件；
  - 压缩失败、成品未变小或目标已被回收时，清理临时文件并在页面/接口说明原因，保留的明文日志照常可读；
  - 成功后只保留 `*.gz` 压缩件；服务重启后仍可凭压缩前的游标续读，行号与跨代规则不变。

## 快速开始

### Docker Compose

```bash
docker compose up --build
```

打开：

- <http://localhost:5000>
- 也映射了 <http://localhost:8000> 到容器的 `5000`

健康检查：

```bash
curl http://localhost:5000/healthz
```

日志默认持久化到宿主机的 `./logs`，容器内路径为 `/data/logs`。

### 本地运行

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python app.py
```

默认监听 `0.0.0.0:5000`，日志目录默认为 `./logs`。可用环境变量：

- `LOG_DIR`：日志目录，默认 `./logs`；
- `PORT`：本地 `python app.py` 监听端口，默认 `5000`。

Docker/Gunicorn 固定使用单 worker、多线程，以保证进程内写端句柄和锁有效。

## 页面操作

页面提供以下控件：

1. **本地日志文件**：默认 `app.log`，可切换 `LOG_DIR` 内的其他相对路径。
2. **指定代号追加一行**：
   - 只填代号时，追加内容就是代号；
   - 同时填内容时，行格式为 `[代号] 内容`；
   - 写入端可选自动、当前新写端、上一代旧写端。
3. **轮转本地文件**：`app.log` 变为 `app.log.1`，再创建新的 `app.log`。
4. **关闭旧写端**：关闭上一代的实际追加句柄。
5. **压缩上一代为 gzip**：旧写端关闭后可用；后台流式压缩，页面轮询显示进行中/成功/未变小/失败原因，成功后代际表格的“存储”列显示 gzip。
6. **凭游标续读**：填入接口返回的 `next_cursor`；`limit` 最大为 100，超过会截断为 100。

## 典型发布流程

```bash
BASE=http://localhost:5000

# 旧版本 g1 写一行
curl -sS -X POST "$BASE/api/append" \
  -H 'Content-Type: application/json' \
  -d '{"file":"app.log","codename":"v1","message":"starting"}'

# 轮转：g1 成为上一代，g2 成为立即可写的新当前代
curl -sS -X POST "$BASE/api/rotate" \
  -H 'Content-Type: application/json' \
  -d '{"file":"app.log"}'

# 新版本代号 v2 自动写当前 g2
curl -sS -X POST "$BASE/api/append" \
  -H 'Content-Type: application/json' \
  -d '{"file":"app.log","codename":"v2","message":"new process"}'

# 旧版本代号 v1 在自动模式下仍回到未关闭的 g1 旧写端
curl -sS -X POST "$BASE/api/append" \
  -H 'Content-Type: application/json' \
  -d '{"file":"app.log","codename":"v1","message":"old process catch-up"}'

# 读取旧代；到 EOF 后会显示 waiting_for_close=true，不会提前跨代
curl -sS "$BASE/api/read?file=app.log&limit=100"

# 上一代未关闭时，再次轮转被拒绝，原文件保持原状
curl -i -sS -X POST "$BASE/api/rotate" \
  -H 'Content-Type: application/json' \
  -d '{"file":"app.log"}'

# 旧进程退出，关闭旧写端
curl -sS -X POST "$BASE/api/close-old-writer" \
  -H 'Content-Type: application/json' \
  -d '{"file":"app.log"}'

# 使用上一次响应的 next_cursor 再读，即跨到 g2
curl -sS "$BASE/api/read?file=app.log&cursor=<NEXT_CURSOR>&limit=100"
```

## 第二代轮转与游标回收

关闭上一代后可以再次轮转。此时更老的一代会被删除，只留下：

```text
app.log      # 当前代
app.log.1    # 上一代
```

如果读者仍拿着已删除代际的游标，下一次读取会得到：

```json
{
  "ok": true,
  "gap": true,
  "warning": "游标所在的第 g1 代文件已按保留策略回收，可能存在日志缺口；已从最早保留文件 app.log.1 的开头续读。",
  "generation_id": "g2",
  "lines": ["..."]
}
```

随后使用响应中的新 `next_cursor` 继续即可。

## 上一代 gzip 压缩

旧写端关闭后，可以把保留的上一代压成 gzip 腾出磁盘空间。压缩是**后台流式**任务：

```bash
BASE=http://localhost:5000

# 前置：轮转并关闭上一代旧写端
curl -sS -X POST "$BASE/api/rotate" -H 'Content-Type: application/json' -d '{"file":"app.log"}'
curl -sS -X POST "$BASE/api/close-old-writer" -H 'Content-Type: application/json' -d '{"file":"app.log"}'

# 启动后台压缩，立即返回 202 与任务信息（不阻塞追加/续读/轮转）
curl -sS -X POST "$BASE/api/compress-previous" \
  -H 'Content-Type: application/json' -d '{"file":"app.log"}'

# 轮询状态：compression_running=false 表示任务结束
curl -sS "$BASE/api/state?file=app.log"
```

替换规则（全部在收尾阶段于锁内判定）：

| 情况 | 行为 | `compression_job.reason` |
| --- | --- | --- |
| 成品严格更小，且目标仍是保留的上一代 | 原子发布 `.gz` 并删除明文，只留压缩件 | `null`（`status=completed`） |
| 成品不小于原文件 | 删除临时件，保留明文，不替换 | `NOT_SMALLER`（`status=skipped`） |
| 压缩过程报错 | 删除临时件，保留明文，不替换 | `COMPRESS_FAILED` |
| 压缩期间目标代际被轮转回收 | 删除临时件，不复活已回收代际 | `TARGET_RECLAIMED` |
| 旧写端仍开启 / 已是 gzip / 无上一代 | 返回 `409`，不动任何文件 | `OLD_WRITER_OPEN` / `ALREADY_COMPRESSED` / `NO_PREVIOUS_GENERATION` |

压缩期间和压缩之后：

- 网页与 `/api/read` 都能用**压缩前签发的游标**续读；游标只编码（日志、代际、行偏移），与是否压缩无关，因此内容、行号、跨代等待/跨越规则完全照旧。
- 压缩件以透明 gzip 文本方式逐行读取，明文凭据与 gzip 凭据对调用方一致。
- 服务重启后，代际元数据中的 `compressed`/`file` 指向 `*.gz`，续读照常；若上次崩溃留下半成品临时件（`*.compress-tmp-*.gz`），启动时自动清理；若只检测到已提交的 `.gz` 而明文残留，则以 `.gz` 为准并删除明文，保证恢复后仍可读。

## HTTP API

所有 POST 接口同时接受 JSON 或表单字段。常用别名也已注册，便于不同测试习惯。

| 操作 | 主要路径 | 其他路径 |
| --- | --- | --- |
| 页面 | `GET /` | - |
| 健康检查 | `GET /healthz` | `GET /health` |
| 状态 | `GET/POST /api/state` | `/state` |
| 追加一行 | `POST /api/append` | `/append`, `/api/log`, `/api/write`, `POST /api/logs` |
| 轮转 | `POST /api/rotate` | `/rotate`, `/api/rotation` |
| 关闭旧写端 | `POST /api/close-old-writer` | `/close-old-writer`, `/api/close`, `/api/writer/close` |
| 压缩上一代 | `POST /api/compress-previous` | `/compress-previous`, `/api/compress`, `/api/gzip`, `/api/logs/compress-previous` |
| 游标读取 | `GET/POST /api/read` | `/read`, `/api/fetch` |
| 日志列表 | `GET /api/logs` | `/api/files` |

### 追加参数

字段名支持常见别名：

- 文件：`file`、`filename`、`path`、`name`、`log`、`log_name`
- 代号：`codename`、`code`、`alias`、`marker`
- 内容：`message`、`content`、`text`、`msg`
- 完整行：`line`、`raw_line`
- 写入目标：`target`、`to`、`endpoint`、`generation`、`gen`
  - `auto`（默认）：若代号曾绑定到某个仍存在的代际写端，则复用；否则写当前代；
  - `current` / `new`：当前新写端；
  - `old` / `previous`：上一代旧写端；
  - `g1`、`g2` 或数字：指定代际。

一次请求只能追加一行；内嵌换行会返回 `400`。

### 读取响应关键字段

```json
{
  "ok": true,
  "lines": ["..."],
  "items": [{"number": 1, "generation_id": "g1", "text": "..."}],
  "count": 1,
  "limit": 100,
  "next_cursor": "c1_...",
  "cursor": "c1_...",
  "generation_id": "g1",
  "file": "app.log.1",
  "crossed": false,
  "gap": false,
  "warning": null,
  "has_more": false,
  "eof": true,
  "waiting_for_close": true,
  "can_cross": false
}
```

`cursor` 与 `next_cursor` 都是下一次请求可直接回传的新游标；响应也提供 camelCase 的 `nextCursor`。

## 实现说明

- `log_rotation.py`：不依赖 Flask 的状态机、文件句柄、游标编码和保留策略；gzip 流式压缩、后台任务与重启恢复也在此模块。
- `app.py`：Flask 页面与 JSON/表单 API。
- `templates/index.html`、`static/app.js`、`static/style.css`：无构建步骤的前端。
- `.rotation-state.json` 是代际元数据，不是日志文件；重启后当前代写端会重新打开，无法跨进程保留的旧写端会被如实标记为已关闭。
- 压缩临时件命名为 `<file>.compress-tmp-<pid>-<job>.gz`，只在收尾成功时 `os.replace` 成正式 `.gz`；服务启动会清理遗留临时件。
- 路径参数被限制在 `LOG_DIR` 内，避免 `../../` 任意文件读写。

## 测试

```bash
pip install -r requirements-dev.txt
pytest -q
```

当前测试覆盖：

- 100 行上限和翻页；
- 旧写端开启时读者等待、不跨代；
- 关闭后才跨代；
- 未关闭时拒绝轮转且文件不变；
- 关闭后拒绝追加；
- 只保留当前/上一代；
- 已回收游标提示缺口并从最早保留文件开头续读；
- 上一代 gzip 流式压缩：成功替换、未变小保留明文、失败清理临时件、压缩中可追加/续读、目标在压缩中被回收、重启后续读压缩件、半成品临时件清理；
- 压缩前游标在压缩后与重启后仍可续读，行号与跨代规则不变；
- Flask 页面和 JSON/表单 API 主流程（含压缩接口 202、冲突 409 与别名路由）。
