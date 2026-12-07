# 仓库扫码终端 UDP 上联割接探测演练台

面向「仓库扫码终端 UDP 上联割接」的内网演练工具：FastAPI 单页下发参数并运行**带全局编号的 UDP 探测包**，探测包经**旧路、新路两个转发器**发往**同一个 UDP 回声端**；引擎按编号与时限判定每笔回包，自动标出
**旧路最后一笔成功的发包时刻**与**新路第一笔成功的发包时刻**，列出两者之间未成功的探测号，从而圈定割接断流时段。任一侧缺少成功证据时结论标记为 **「待确认」**。

---

## 1. 需求对照

| 需求 | 实现位置 | 说明 |
| --- | --- | --- |
| FastAPI 演练页 | `app/main.py` + `app/static/index.html` | 单文件原生 JS 页面，无外部 CDN，内网可直接用 |
| 带编号探测包经两路转发器到同一回声端 | `app/protocol.py`、`app/engine.py`、`app/forwarder.py`、`app/echo_server.py` | JSON 数据报含 `seq/path/run/ts`；两转发器都转发到同一个 `echo:9000`，回声端原样回显 |
| 可设切换时刻 / 总观察时长 / 每路发包上限 / 单包等待时限 | 页面表单 → `RunRequest` → `RunConfig` | 另加「发包间隔」使上限与时长可调度；带范围与交叉校验 |
| 到点后只从新路发，旧路在途回包按原编号和时限判定 | `engine.plan_slots()` + `ProbeRun` | 旧路槽位严格早于切换点，切换点首槽归新路；在途记录不撤销，回包按原 `seq` 关联 |
| 回包须赶在总时限内 | `ProbeRecord.deadline_mono` | 截止时刻 = `min(发送单调时刻 + wait_ms, t0 + total_s)` |
| 标记旧路最后成功 / 新路第一成功的**发包时刻**，列出其间未成功编号 | `engine.analyze()` + 页面结论卡/时间线/chips | 标记取发送时刻极值；区间为两标记编号之间的全部非成功记录 |
| 缺任一侧成功证据标「待确认」 | `analyze()` 返回 `verdict=pending` + 原因 | 页面琥珀色横幅列出缺哪一侧、各发了多少笔 |
| Docker Compose 启动 | `Dockerfile`、`docker-compose.yml` | 4 个服务 + 健康检查 + 依赖顺序 |
| 网页可试跑「旧路慢回」「新路短时丢包」 | 页面两个场景按钮（另加组合、基线） | 故障由后端按本轮排期把**编号级**故障配置下发给对应转发器 |
| 收尾核对 + 关键操作试跑 + 报告 | `scripts/e2e_check.py`、`scripts/frontend_smoke.cjs`、`docs/` | 59 项 API 断言 + 24 项页面 DOM 断言全部通过（见第 7 节） |

---

## 2. 拓扑与数据流

```
                         Docker Compose 网络（默认 bridge）
  浏览器 ──HTTP──▶ web (FastAPI/uvicorn :8000, 宿主 8000)
                      │  ① POST /api/runs（参数 + 故障选项）
                      │  ② 启动 ProbeRun：按排期生成 #1..#N
                      │     故障配置经控制 HTTP 下发：
                      │       POST http://fwd-old:8081/fault
                      │       POST http://fwd-new:8082/fault
                      │
                      │  ③ UDP 探测（随机源端口，JSON 编号包）
                      ├──────────────▶ fwd-old :9101/udp ──┐
                      │                （旧路转发器+故障注入）│
                      └──────────────▶ fwd-new :9102/udp ──┤
                                       （新路转发器+故障注入）│
                                                           ▼
                                                    echo :9000/udp
                                                    （同一 UDP 回声端，原样回显）
                      ④ 回包沿 回声端→转发器→web 引擎 原路返回
                         转发器按包内 seq 找到 web 发起地址；
                         慢回=在转发器回包方向附加延迟；丢包=直接丢弃指定 seq
```

端口：

| 服务 | UDP 数据面（仅内网） | HTTP 控制/健康 | 宿主发布 |
| --- | --- | --- | --- |
| `web` | — | `8000`（FastAPI） | `0.0.0.0:8000 → 8000`（页面入口） |
| `fwd-old` | `9101` | `8081`（`/health`、`/fault`、`/reset`、`/stats`） | `127.0.0.1:8081` |
| `fwd-new` | `9102` | `8082` | `127.0.0.1:8082` |
| `echo` | `9000` | `8090`（`/health`） | `127.0.0.1:8090` |

> 三个配套服务的 HTTP 端口只绑定宿主机回环，仅供验收脚本直连健康检查与排障；UDP 数据面不发布，外部只能经 `web` 页面驱动。

---

## 3. 目录结构

```
/workspace
├── Dockerfile                 # python:3.12-slim + fastapi/uvicorn，四服务共用镜像
├── requirements.txt           # fastapi==0.115.6 / uvicorn[standard]==0.34.0
├── docker-compose.yml         # echo + fwd-old + fwd-new + web，含 healthcheck
├── .dockerignore / .gitignore
├── README.md                  # 本文件（实现、实测、待完成）
├── app/
│   ├── __init__.py
│   ├── protocol.py            # 探测包 JSON 线格式编解码
│   ├── echo_server.py         # 共享 UDP 回声端 + 健康 HTTP
│   ├── forwarder.py           # 两路 UDP 转发器 + 编号级故障注入 + 控制 HTTP
│   ├── engine.py              # 排期、发送/接收/超时判定、窗口分析（asyncio）
│   ├── control.py             # web → 转发器控制 HTTP 客户端
│   ├── main.py                # FastAPI 路由、请求校验、运行管理、静态页
│   └── static/index.html      # 单页演练台（CSS/JS 全内联，无外部依赖）
├── scripts/
│   ├── e2e_check.py           # 端到端验收（纯标准库，59 项断言）
│   ├── run_local_stack.sh     # 无 Docker 时用本机 Python 起等价四进程并跑验收
│   ├── serve_stack.sh         # 仅起四进程常驻（手工/页面冒烟用）
│   └── frontend_smoke.cjs    # jsdom 页面 DOM 冒烟（可选）
└── docs/
    ├── e2e-验收输出.txt        # 最近一次 59/59 完整验收输出（含服务日志尾）
    └── 页面冒烟输出.txt        # 最近一次 24/24 页面 DOM 冒烟输出
```

---

## 4. 用 Docker Compose 启动（标准交付方式）

在装有 Docker Engine + Docker Compose v2 的主机上：

```bash
cd /workspace
docker compose up --build          # 前台运行，看日志；或加 -d 后台
# 浏览器打开
open http://<宿主机IP>:8000        # 本机即 http://localhost:8000
```

首次构建会拉取 `python:3.12-slim` 并安装 `requirements.txt`。四个服务均带健康检查，`web` 依赖三个配套服务健康后才启动。

验收（另开终端；`scripts/e2e_check.py` 只用 Python 标准库，系统 `python3` 即可）：

```bash
python3 scripts/e2e_check.py http://127.0.0.1:8000
```

该脚本会自动发起 6 轮演练（基线 / 旧路慢回 / 新路丢包 / 组合 / 缺证据待确认 / 取消与 409），并直连 `127.0.0.1:8081|8082|8090` 检查配套服务。

收尾：

```bash
docker compose down               # 停止并删除容器/网络
docker compose logs -f web fwd-old fwd-new echo
```

> 演练记录只保存在 `web` 进程内存（最近 30 次），重启容器即清空；转发器故障配置在每轮结束后由 web 自动复位。

### 无 Docker 环境的等价本地运行（本次实测采用）

```bash
python3 -m venv /tmp/drillvenv            # 若系统缺 pip，可先用 get-pip.py 引导
/tmp/drillvenv/bin/python -m pip install fastapi==0.115.6 'uvicorn[standard]==0.34.0'
bash scripts/run_local_stack.sh           # 自动起 echo/两个转发器/web 并跑 59 项验收
# 或分两步：bash scripts/serve_stack.sh &  然后 node scripts/frontend_smoke.cjs（需 jsdom）
```

`run_local_stack.sh` 启动的模块、参数与 Compose 完全一致，仅把 `echo`/转发器/ web 的主机名换成 `127.0.0.1`（通过 `FWD_*` 环境变量覆盖）。

---

## 5. 页面操作说明

左侧「演练参数」：

| 控件 | 默认 | 约束 | 含义 |
| --- | --- | --- | --- |
| 开测后切换时刻 | `4.0 s` | 0.2–60 | 相对开测的路径切换点；此前旧路，到点起仅新路 |
| 总观察时长 | `12.0 s` | 1–180，且比切换点晚 ≥0.2 s | 硬上限：所有回包必须在 `t0+总时长` 前到达才计成功 |
| 探测发包间隔 | `500 ms` | 50–5000 | 同一侧相邻槽位间隔 |
| 单包等待时限 | `700 ms` | 50–10000 | 单笔探测的 RTT 截止 |
| 旧路发包上限 | `12` | 1–100 | 旧路最多发出笔数 |
| 新路发包上限 | `12` | 1–100 | 新路最多发出笔数 |
| 旧路慢回 | 关；延迟 `950 ms`，作用于旧路末尾 `3` 笔 | — | 勾选后对指定编号的**回包转发**附加延迟 |
| 新路短时丢包 | 关；丢弃新路开头 `3` 笔 | — | 勾选后转发器直接丢弃指定编号探测 |

按钮：

- **▶ 开始割接演练**：按当前表单发起一轮；运行中自动禁用，可 **■ 取消**。
- **试跑：旧路慢回**：填入推荐时序并立即开跑（旧路末尾 3 笔附加 950 ms 延迟 > 700 ms 等待）。
- **试跑：新路短时丢包**：填入推荐时序并立即开跑（新路前 3 笔被丢）。
- **试跑：组合断流**：两种故障同时注入，得到完整断流带。
- **填入基线参数（无故障）**：仅回填表单，不自动开跑。

右侧结果区：

1. **状态条**：空闲/进行中/已完成/已取消/异常、演练号、已用时、启动墙钟。
2. **结论横幅**：`已圈定…（证据齐全）` 或 `待确认：缺任一侧成功证据`（附原因），进行中显示实时初步状态。
3. **三张标记卡**：旧路最后成功 `#seq` + 发包相对时刻/墙钟/RTT；新路第一成功同理；两标记间窗口毫秒数。
4. **未成功探测号 chips**：每个编号标注 `旧/新` 路与原因（`等待超时`、`迟到 952ms`、`超总时限`、`已取消`）。
5. **SVG 时间线**：双泳道（旧蓝/新绿）、秒刻度、橙色切换线、红色圈定底带、边界标记竖线与 `旧末 #n`/`新首 #n` 标牌；成功=实心圆点、失败=红菱加白叉、迟到回包=琥珀虚线连到回包点；鼠标悬停每个图元有明细 tooltip。
6. **各路统计**与**探测明细表**（编号/路径/相对发包时刻/墙钟/判定/RTT 或原因）。
7. **事件日志**：`run_start / switch / send / reply_ok / reply_late / timeout / sending_done / run_done` 等逐条带相对时间。

页面每 250 ms 轮询一次 `GET /api/runs/{id}`；刷新页面若有活跃演练会自动重新接上。

---

## 6. 判定与分析语义（实现要点）

- **确定性排期**（`plan_slots`）：默认参数下编号严格为
  - 旧路：`#1–#8`，发送时刻 `0, 0.5, …, 3.5 s`（`k*interval < switch`）；
  - 新路：`#9–#20`，发送时刻 `4.0, 4.5, …, 9.5 s`（`switch + k*interval < total`，受 `new_cap` 限制）。
  - 全局编号连续，故障注入的编号区间由同一份排期推导，保证「页面选项 → 转发器编号配置 → 实际发包编号」三者一致。
- **双截止**：每笔记录 `deadline = min(send_mono + wait_ms, t0_mono + total_s)`；超时检查器 20 ms 扫一次。回包在截止前到达才置 `ok` 并记 RTT；截止后到达只记 `late_rtt_ms` 与 `reply_late` 事件，**仍判未成功**。
- **切换不撤旧账**：切换后引擎不再向旧路发新包，但旧路在途记录继续参与接收关联与超时判定。
- **窗口分析**：
  - `old_last_ok` = 旧路 `status=ok` 中 `(send_mono, seq)` 最大者；
  - `new_first_ok` = 新路 `status=ok` 中 `(send_mono, seq)` 最小者；
  - 两者都存在 → `verdict=confirmed`，`gap_ms = 新首发包时刻 − 旧末发包时刻`，`between` = 编号开区间 `(old_last.seq, new_first.seq)` 内所有非成功记录（含原因）；
  - 任一缺失 → `verdict=pending`，`pending_reasons` 明确指出缺哪一侧、已发笔数。
- **并发约束**：转发器故障配置是全局的，因此同一时刻只允许一个运行中的演练；重复 `POST /api/runs` 返回 `409` 并带当前演练号。

### 故障注入协议（转发器控制面）

`POST /fault`（JSON）：

```json
{ "latency_ms": 950, "latency_seqs": [6, 7, 8],
  "drop_seqs": [9, 10, 11], "drop_first_n": 0 }
```

- `latency_ms > 0` 且（`latency_seqs` 为空或编号命中）时，在**回声回包转回 web 前** `asyncio.sleep` 附加延迟；
- `drop_seqs` 命中或 `drop_first_n` 计数内的探测在转发器处直接丢弃（回声端收不到，web 侧按超时判失败）；
- `POST /reset` 清空故障；web 在每轮结束的回调中经线程池异步复位两路配置，下一轮不受残留影响。

---

## 7. 实测结果（2026-12-07，本工作区沙箱）

### 7.1 环境说明（如实记录）

- 该沙箱是容器内环境：**没有 `docker`/`docker compose` CLI，也没有 `/var/run/docker.sock`**（宿主机有 docker-data 目录但未把运行时/套接字挂进来），无 sudo、无 podman；系统 Python 为 3.11.2 且无 pip/ensurepip。
- 为完成真实试跑，在 `/tmp/drillvenv` 引导 pip 并安装与 `requirements.txt` 相同的直接依赖版本（`fastapi 0.115.6`、`uvicorn[standard] 0.34.0`，解析到 `pydantic 2.14.4`、`starlette 0.41.3`、`uvloop 0.23.0`）；另在 `/tmp/jsdom-test` 安装 `jsdom 24.1.3` 做页面冒烟。
- 因此**容器镜像本身未在本机实际 build/up**；改为用 `scripts/run_local_stack.sh` 以与 Compose 相同的模块入口和参数启动四个真实进程（uvicorn 同样加载 uvloop），完成端到端验证。Compose YAML 已用 PyYAML 解析并逐项核对服务/端口/健康检查。

### 7.2 API 端到端验收：59/59 通过

命令：`bash scripts/run_local_stack.sh`（内部运行 `scripts/e2e_check.py`），完整输出存于 `docs/e2e-验收输出.txt`，脚本退出码 0：

```
验收结果：59 通过 / 0 失败，共 59 项
🎉 全部关键断言通过
```

关键实测数据（默认参数：切换 4 s、总时长 12 s、间隔 500 ms、等待 700 ms、各路上限 12）：

| 轮次 | 结论 | 旧路最后成功 | 新路第一成功 | 窗口 | 区间未成功编号（实测原因） |
| --- | --- | --- | --- | --- | --- |
| 基线无故障 | confirmed | `#8` @3500 ms（RTT≈0–1 ms） | `#9` @4000 ms | 500 ms | 空（两标记相邻，20/20 成功） |
| 旧路慢回 950 ms×末尾 3 | confirmed | `#5` @2000 ms | `#9` @4000 ms | 2000 ms | `#6/#7/#8`，均超时且回包迟到 **952/951/952 ms** |
| 新路开头丢 3 笔 | confirmed | `#8` @3500 ms | `#12` @5500 ms（`#12` RTT≈1 ms 恢复） | 2000 ms | `#9/#10/#11`，超时且**无迟到回包** |
| 组合（慢回+丢包） | confirmed | `#5` @2000 ms | `#12` @5502 ms | 3502 ms（断言容差 ±80 ms） | `#6–#11`：6–8 迟到型、9–11 丢包型 |
| 旧路 8 笔全慢 2000 ms | **pending** | 空 | `#9` | — | `pending_reasons=['旧路缺少成功证据（已发 8 笔，无一笔在时限内收到回包）']`，旧路 8/8 失败 |
| 长演练 + 重复提交 + 取消 | — | — | — | — | 运行中重复 `POST` → **409**；`cancel` 后状态 `canceled` 且有 `run_canceled` 事件 |

此外断言覆盖：四个服务健康端口、首页 200 且含两个试跑按钮与标题、页面无外部 CDN、`/api/defaults` 含四场景、`switch` 事件存在、统计计数与 RTT 聚合正确。

### 7.3 页面 DOM 冒烟：24/24 通过、0 页面脚本错误

`node scripts/frontend_smoke.cjs`（jsdom 加载真实 `index.html`，`fetch` 指向在跑的真实后端，由脚本点击按钮驱动三轮真实演练），输出存于 `docs/页面冒烟输出.txt`：

```
🎉 页面 DOM 冒烟全部通过（3 轮真实演练经页面驱动）
```

核验到：状态 pill 变「已完成」；旧路慢回后卡片 `#5 / #9 / 2.00 s`、chips 为 `#6旧路 · 迟到 952ms` 等、明细表 20 行、SVG 含 `旧末 #5`/`新首 #9` 标签与 3 个失败菱形、事件日志含切换与迟到；新路丢包后 `#8 / #12`、chips `#9/#10/#11 等待超时`；主按钮基线轮结束后统计 `20/20`、按钮恢复可用、取消按钮隐藏；`jsdomError` 为 0。页面内联脚本另经 `node --check` 语法校验。

### 7.4 验证过程中发现并修复的两个真实缺陷

1. **转发器地址解析误用常量**：`forwarder.resolve_echo_addrs()` 初版使用不存在的 `asyncio.IPPROTO_UDP`，进程启动即 `AttributeError`，健康检查超时。改为 `socket.SOCK_DGRAM` 后四服务正常。
2. **uvloop 下裸 socket 发送不可用（会影响 Docker 镜像）**：引擎初版用 `loop.sock_sendto()` 发探测，在 uvicorn `[standard]` 默认启用的 **uvloop 0.23.0** 下直接抛 `NotImplementedError`（标准 asyncio 循环下正常，故首次直跑引擎未暴露），表现为每轮只发出 `#1` 就进入 `error`。已将引擎 UDP 层重构为 `create_datagram_endpoint + DatagramProtocol + asyncio.Queue + transport.sendto()`，对 asyncio/uvloop 均兼容；重构后在 uvicorn+uvloop 下 59/59 全绿。这也是必须「以与 Compose 相同的 uvicorn 启动方式试跑」的原因。

静态核对：`python -m compileall` 通过、`pyflakes app scripts/e2e_check.py` 无告警、所有模块可导入、`docker-compose.yml` YAML 合法。

---

## 8. 改动核对（本次新增文件）

工作区初始 git 提交为空树（`initial: platform archive`，无受跟踪文件），本次全部为新增未跟踪文件，未执行 commit（按约定仅在明确要求时提交）：

- 新增容器化：`Dockerfile`、`requirements.txt`、`docker-compose.yml`、`.dockerignore`、`.gitignore`；
- 新增后端：`app/__init__.py`、`app/protocol.py`、`app/echo_server.py`、`app/forwarder.py`、`app/engine.py`、`app/control.py`、`app/main.py`；
- 新增前端：`app/static/index.html`（约 900 行，含表单、结论卡、SVG 时间线、明细表、日志与轮询）；
- 新增验证与运行脚本：`scripts/e2e_check.py`、`scripts/run_local_stack.sh`、`scripts/serve_stack.sh`、`scripts/frontend_smoke.cjs`；
- 留存实测证据：`docs/e2e-验收输出.txt`、`docs/页面冒烟输出.txt`。

建议复核命令：

```bash
git -C /workspace status --short
/tmp/drillvenv/bin/python -m pyflakes /workspace/app /workspace/scripts/e2e_check.py
python3 -c "import yaml; yaml.safe_load(open('/workspace/docker-compose.yml'))"
```

---

## 9. 待完成项 / 后续建议

1. **【首要】在具备 Docker 的主机执行一次容器验收**：本沙箱无 Docker 运行时，未能实际 `docker compose up --build`。建议在目标环境执行第 4 节命令，并用 `python3 scripts/e2e_check.py` 复跑；重点确认镜像内 Python 3.12 下依赖构建与 uvloop 数据面（代码已做兼容）。
2. **真实浏览器人工点验**：当前用 jsdom 验证了 DOM 逻辑与渲染产物，但未做视觉截图/交互录屏；建议在浏览器打开页面，分别点击两个试跑按钮确认时间线观感与移动端窄屏布局（CSS 已做 ≤1120 px 单列适配）。
3. **对接真实网络设备的语义校准**：当前回声端/转发器是演练替身；割接实战时可把转发器替换为真实两路 UDP 路径（或让引擎直接向真实网关地址发编号探测），故障注入面板可改为只用于演练环境。
4. **运行历史持久化与多用户**：目前历史在内存（最近 30 次）、单活跃演练约束；如需多人/审计，可加 SQLite 与运行列表 API、登录鉴权，并将 uvicorn 保持单 worker 或把 RunManager 外置。
5. **故障模型增强**：现为「编号区间/前 N 笔」确定性注入；可扩展为相对开测的时间窗丢包、按概率丢包、抖动与乱序，并在时间线上区分注入事件与实测结果。
6. **报告导出**：可增加 `GET /api/runs/{id}/export`（JSON/CSV）与 Markdown 割接窗口报告，便于网管归档。
7. **生产加固**：页面目前无鉴权且绑定 `0.0.0.0:8000`，仅适合内网演练；正式使用应加反向代理、访问控制与 HTTPS。
