# 线程等待时段核查台

给值班员用的网页：从同一次**双核 ftrace 采集**的 CSV 摘录里，查出某线程在某个
切入时段之前到底等了多久 CPU、等待的起止时刻、以及它最终切入哪个核；对证据不全
的时段明确标成**待核对**，不硬算。

## 启动

```sh
docker compose up --build      # 打开 http://localhost:8000
```

数据落在 `./data/waits.db`（SQLite，WAL），容器重启不丢。

本机不装 Docker 时也能跑：

```sh
python3 -m pip install -r requirements.txt
uvicorn app.main:app --port 8000
```

## 数据模型

一次采集一个 `capture id`（默认 `demo`）。每次上传是一份**单核摘录**，带：

- `core`：`0` 或 `1`；CSV 每行的 `cpu` 必须与之一致，否则整份拒收。
- `covered_start` / `covered_end`：统一单调时钟（秒）下这份摘录声称完整的范围。
- `gaps`：范围内丢记录的区间，如 `2.1-3.2`（可逗号分隔多个）。

CSV 必填表头：

```
cpu,ts,task,pid,event,prev_state,next_task,next_pid
```

- `sched_switch`：`task/pid` 是被切出的线程，`prev_state` 是它切出后进入的状态，
  `next_task/next_pid` 是切入的线程。
- `sched_wakeup` / `sched_waking`：`task/pid` 是被唤醒的线程。
- 其它事件行跳过；结构错误（时间戳非数、缺列、cpu 对不上）整份拒收。

### 覆盖与丢档

每核的覆盖是各摘录的**并集**：任何一份摘录覆盖到的区间都算有证据。声明为丢记录的
区间如果被另一份补档摘录盖住，就不再是洞。这与"改指定有效集"的语义一致——按有效
集重新判定，而不是被旧摘录的 gap 永久拉黑。

## 判定规则

选线程 + 切入时段（时间点取该线程最近一次 `next_task = 本线程` 的 switch，且
`ts <= 选中时刻`）：

1. **切出时仍可运行**（`prev_state ∈ {R, R+}`）→ 从切出时刻开始计等待。
2. **睡眠**（`S/D/I…`）→ 从睡眠后的**首次** `sched_wakeup` 开始计时；若该唤醒发生在
   另一核，照样算起点，结果里注明 `wake_core`。睡眠期间其它 wakeup 不算。
3. **两核证据完整性**：起点到切入的整段，必须在**核 0 和核 1**的覆盖范围内、且不
   与任何丢记录区间相交，才给 `duration_ms`；否则 `status=needs_review`，`duration_ms`
   为 `null`，`review_reason` 取 `no-channel-evidence` / `lost-records` /
   `missing-coverage` / `no-start-evidence` / `no-switch-in-evidence`。
4. **按段判定**：某核缺档只污染与它相交的等待段；同一线程另一段证据完整的等待仍然
   正常计时。

切入核 = 该 switch 的 `cpu`（`target_core`），也就是结果里报告的"切入的核"。

## 上传 / 补档 / 替换

- **补传缺段**：上传同核、不同范围（如 `2.1-3.2`）→ 并档，洞被补上。
- **整份替换同核同一时段**：`covered_start/end` 完全相同 → 旧行在插入新行的**同一事务**
  中退休；查询方读旧快照。
- **失败保留旧档**：解析失败 / 结构错误 → 422，事务回滚，旧档原样可用。
- **更新期间照常查询**：SQLite WAL + 每条查询独立连接；提交前读方看旧集，提交后看
  新集并重新判定（覆盖范围和事件一起重算）。

## 复查提速：事件判定缓存

值班员补档后往往立刻用**同一线程、同一时点**复查。等待查询因此拆成两步，只缓存贵的那步：

1. **事件判定**（找切入、上次切出、首次唤醒，需要读 SQLite 里的调度事件）→
   缓存在单进程内存，最多 **128 条**查询判定（LRU）。
2. **覆盖判定**（两核覆盖并集、丢档/丢记录）→ 每次查询都按最新已提交数据重算，
   只读覆盖元数据，不碰事件 blob。

缓存键里带当前已提交**事件指纹**（所有"带事件的有效档"id 的有序集合）：

- 新增**只有表头的空档**、或用空档替换空档 → 指纹不变 → 复查直接复用上次的切入和
  起点判定，不再从 SQLite 重读调度事件，只按最新两核覆盖重新出结果。
- 上传带事件的档（新增或替换掉带事件的旧档）→ 指纹变化 → 重新确认切入和起点；
  同一事件若仍见于其他有效档，去重后仍按一条事件处理。
- 上传失败回滚 → 指纹与旧档都不变，原先可复用的判定继续命中。

每条查询的事件和覆盖取自**同一个读事务（同一份已提交快照）**，查询期间补档、换档
照常提交，不会拼出半新半旧的结果。缓存只在进程内、不改库表，**旧数据卷直接挂载即可
使用**；HTTP 响应结构完全不变。

实测读取量可看 `Store.metrics`（`event_reads` / `event_rows_read`，只统计真正重读
事件 blob 的次数）：补空档后的复查 `event_reads` 不再增长。验证脚本：

```sh
python3 -I scripts/verify_cache.py --in-process          # 单元级全流程 + 读取量断言
python3 -I scripts/verify_cache.py --http-base URL       # 对运行中的服务走 HTTP
python3 -I scripts/stress_http.py URL                    # 并发查询 + 并发换档压测
```

## 样例（可试跑补档）

```sh
docker compose up --build -d
./samples/seed.sh                       # 灌 core0_full + core1_full（core1 声明丢了 2.1-3.2）
curl -s 'localhost:8000/api/captures/demo/waits?thread=worker&ts=5.3'
#   -> needs_review / lost-records
curl -sS -X POST localhost:8000/api/captures/demo/segments \
  -F core=1 -F covered_start=2.1 -F covered_end=3.2 -F gaps= \
  -F file=@samples/core1_patch_2.1-3.2.csv
curl -s 'localhost:8000/api/captures/demo/waits?thread=worker&ts=5.3'
#   -> timed, 4600 ms（首次唤醒在 cpu1 的 0.70；5.30 切入 cpu1）
```

`samples/core1_replacement.csv` 是另一种走法：同核同范围 `0-8` 整份替换，一步补掉洞。

样例里的 `worker`：0.20 在核 0 睡眠 → 0.70 在核 1 被唤醒 → 5.30 在核 1 切入。

## HTTP 接口

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/` | 值班页 |
| POST | `/api/captures/{cid}/segments` | 上传/补传/替换一份单核摘录 |
| GET | `/api/captures/{cid}/segments` | 当前有效档 |
| GET | `/api/captures/{cid}/threads` | 出现过的线程 |
| GET | `/api/captures/{cid}/cut-ins?thread=` | 切入候选（新到旧） |
| GET | `/api/captures/{cid}/waits?thread=&ts=&pid=` | 等待判定 |

## 测试

```sh
python3 -m pytest tests -q
```
