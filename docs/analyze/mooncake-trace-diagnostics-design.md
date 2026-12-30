# Mooncake 请求、URMA 与 SubMaster 故障定位工具设计

**设计基线**　Mooncake `reliable_dev@d7267916f`，Yuanrong `codex/0.9.2@760e727fe`、`master@3c1f2b785`。本文为建议方案。只有标注“现有”的命令、日志和能力已在对应版本中找到。未对生产日志或真实 UB 硬件压测。

## 1. 目标与取舍

现场先回答三个问题。哪些节点、哪些业务、哪个时间段受影响？请求慢在客户端、元数据、数据传输还是恢复控制面？支持这个判断的是哪条记录，还缺什么证据？

建议以 [cluster_mooncake_diag.py](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/benchmarks/cluster_mooncake_diag.py) 为兼容入口，抽出共享解析和统计模块，提供批量离线报告与独立专项命令。先让存量日志能用，再为精确的毫秒流量、池占用、持久化证明增加低开销观测。第一版不改变请求成功条件、HA 协议或 Jetty 状态机。

| 现场问题 | 第一个视图 | 下钻依据 | 证据不足时 |
|---|---|---|---|
| 某批 GET 的 P99 突增 | 节点 × 时间热力图、各读取路径分位数 | 同一请求的查询、选副本、读盘、传输和资源释放 | 展示缺少的阶段和样本覆盖率 |
| Post 突然变少 | 提交需求、Post 接受、业务完成三条时间序列 | 排队、配额、借池失败、隔离、轮询间隔 | 只有任务级数据时仅展示任务首发与末次完成 |
| 健康请求随一个超时一起变慢 | 同 JFC 上的轮询间隔和超时排空时间线 | 同一队列、持锁区间与等锁区间 | 只有时间接近时标为相关线索 |
| PUT 成功，接管后找不到对象 | 请求证据与分区历史并列 | 入队、本地序号、提交批次、备机应用、接管节点与就绪版本 | 指明最后一条已证实的事实，保留未知状态 |

## 2. 两份使用指导如何落到当前版本

| 参考来源 | 源码核对 | Mooncake 取舍 |
|---|---|---|
| 方法一，批量归档串联 | 所查两版的 `scripts/` 均未找到同名 `ds_trace_analysis_pipeline.py`。旧版有分阶段脚本。master 的 `scripts/ds_trace_analysis.py` 分发到 `trace_analysis/cli.py`，`pipeline.py` 使用 `--manifest`、`--output`，有预检、续跑、仅重新渲染等选项 | 借鉴案例发现、缓存签名、失败隔离、批次首页。兼容自动配对和显式清单。Mooncake 允许只拿到一个角色的日志 |
| 方法二，手工筛查 | `perf_analyze/trace_collector.py`、`batch_collect_trace_logs.sh` 和 `kvcache_trace_report.py` 支持按状态、耗时、分位筛选和关联日志。master 增加跨节点筛选 | 同一套过滤器供独立查询和批次使用。全量分母与抽取的慢请求明细分开保存 |
| 旧版 URMA 专项 | 1 ms 的 ServerRecv、Post、Poll 事件计数及 `--report qpm/both` 在 `plot_urma_performance.py`。芯片统计在 `plot_urma_chip_inflight.py`，后者没有上述 `--report`。`plot_urma_inflight.py` 不是该目录下的脚本名 | 保留三条独立曲线。明确每条曲线统计对象、发生位置、时间来源及采样水平。图例直接写“每毫秒事件数” |
| master 性能报告 | `trace_performance_report.py` 从 `URMA_ELAPSED_TOTAL` 提取活跃 Jetty 和 Post 时间，部分记录用日志时间替代。节点排名以有记录的秒桶为分母 | 全窗口和活跃秒两种 QPS 并列。支持 1 ms、10 ms、100 ms、1 s，缺少原始粒度时禁用相应档位 |
| 新旧拓扑 | `trace_topology_report.py` 匹配成功的 `DS_POSIX_*` Worker 记录。旧版 `trace_error_topology.py` 还可用样本正文寻找目标 | 保留尝试目标、实际接收方、最终成功方三类证据。失败、无响应、无法识别单列 |

Yuanrong 的 Worker 在 Mooncake 中没有唯一对应对象。元数据请求到 Master 或 SubMaster，数据可能由本机直接传到远端存储，也可能走卸载服务、本地内存、磁盘或其他路径。TENT 的 worker 多为传输线程。按实际路径建模，避免把同一请求的多层日志算成多笔业务。

## 3. 当前仓库可以复用什么

### 3.1 现有入口和实测缺口

```bash
# 现有命令，只生成示例报告
python3 mooncake-store/benchmarks/cluster_mooncake_diag.py --sample -o sample.html

# 现有命令，复用工作目录中的 collected_logs/ 和 spdiag_show/
python3 mooncake-store/benchmarks/cluster_mooncake_diag.py --analyze-only --work-dir ./run -o report.html
```

现有脚本支持按配置发现 Kubernetes Pod、通过 SSH 拉取日志、解析 SpDiag、8 类操作统计、按 slot 展示部分读操作和最慢请求。当前 `main()` 在判断 `--analyze-only` 前已经调用 `build_targets()`，配置了集群发现时仍可能访问集群。新离线模式必须先分流，只读取本地清单。

| 当前实现位置 | 限制 | 处理建议 |
|---|---|---|
| `parse_logs()`、`parse_bench_aux_logs()` | 两轮读文件，保存原文并排序。辅助关联以 get_into 为主，按 Trace 保存单条同类记录 | 一次解析进本地索引，按需提取上下文。一条 Trace 允许多个 RPC、重试、任务和副本 |
| `aggregate_qps_by_slot()` | 仅统计 get_into 和 batch_get_into，按时分秒分桶，跨日可能合并 | 用带日期和时区的绝对时间。分开显示 API 次数、对象数和批次大小 |
| `aggregate_bandwidth_by_slot()` | 部分缺失字节的读请求按默认块大小折算 | 报告实测字节覆盖率，估算单列。按 1024² 换算标注 MiB/s |
| `aggregate_slowest_requests()` | 读取单条 RPC 字段，无法展开同一请求多个调用 | 显示调用树、重试、并行区间和未匹配事件 |
| 日志发现与时间解析 | 主要用文本文件和 glog 前缀。高频异步日志的前缀受出队排队影响 | 支持压缩和轮转、事件发生时间、明确的采集窗口和时钟误差 |

**最小复核**　在临时目录向现有解析函数输入 8 行合成记录，包括一次 get_into、一次 put、同一 Trace 的 PutStart 和 PutEnd 两次客户端 RPC，以及传输、UB 任务、接管和轮询记录。操作解析命中 2 行，QPS 只计 1 行。辅助解析识别 2 条 RPC，最终映射仅保留 PutEnd 的值。该用例专门验证同类记录覆盖，不代表真实请求耗时或线上复现。

### 3.2 日志适配清单

| 数据源与源码 | 现有记录 | 首版能回答的问题与限制 |
|---|---|---|
| [RealClient](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/real_client.cpp) 和 [Client](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/client_service.cpp) | `get_breakdown`、`put_breakdown`、Into、Batch、`client_put_breakdown`、`transfer_data_breakdown` | 外层端到端与内层分段分别统计。外层存在时内层不再计入 API 分母。部分内层仅覆盖成功路径 |
| [MasterClient](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_client.cpp) 和 [RPC 服务](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/rpc_service.cpp) | `master_rpc_client_breakdown`、`query_rpc_breakdown`、`GetReplicaList`、`PutStart`、`PutEnd` | 连接池查找、调用、结果处理、服务端时长。客户端传输成功不保证服务端业务成功 |
| [TransferTask](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/transfer_task.cpp) | `transfer_trace`，引擎、批次、请求数、字节、提交、等待、观测完成 | 定位批次构造、提交和等待，区分 classic 与 tent。一次批次可以含多个传输任务 |
| [TENT 任务报告](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-transfer-engine/tent/include/tent/transport/ub/task_trace.h) | `ub_task_trace`，首发、末次完成、排队、准备、设备等待、完成处理、重试、路径分布 | 单任务内分片统计。识别 `queue_us[avg/p50/p99/max]=...`。设备等待包含软件路径，不能当作裸链路时延 |
| [TENT Workers](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-transfer-engine/tent/src/transport/ub/workers.cpp) | `urma_slice_chip_bindings`、`ub_poller_stats`、`UB business:`、`UB completion settled:` | 芯片绑定、限额、借用、排空和结算。轮询统计约一秒一窗且可被采样，业务摘要约五秒且空闲可不打印。结算日志受每千次限频 |
| [经典 UB](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-transfer-engine/src/transport/kunpeng_transport/urma/urma_endpoint.cpp) 和 [UB Context](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-transfer-engine/src/transport/kunpeng_transport/ub_context.cpp) | `urma_queue_depth`、`urma_slice_chip_bindings`、导入、建连及 `ub_worker_breakdown` | 支持旧引擎。相同事件名按引擎和字段签名区分，不套用 TENT 池化语义 |
| [探测](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-transfer-engine/tent/src/transport/ub/probe_link_manager.cpp) 和 [Jetty 池](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-transfer-engine/tent/src/transport/ub/send_jetty_pool.cpp) | `UB probe path state:`、探测轮次摘要、借还、退休和删除日志 | 能还原部分状态变化，正常借还受日志级别和详细开关影响。不能仅凭成功借出量确定瞬时池占用 |
| [CVM](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/cvm/cvm_controller.cpp)、[MasterService](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_service.cpp)、[备机](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/ha/oplog/partition_oplog_replica.cpp) | `partition_takeover`、`partition_ready_report`、`partition_oplog_commit_failed`、`partition_replay_baseline`、快照及迁移事件 | 接管、回放、快照、日志提交异常可分区追踪。仅有 Ready 上报不足以证明最终稳定 |
| [Watchdog](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/tools/mooncake_monitor.py)、[SpDiag](../spdiag_integration_guide.md)、[批日志压测](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/benchmarks/report_oplog_batch.py) | 隔离结果、进程代次、性能点统计、已有压测输出 | 作为节点、进程或实验窗口证据。不能把累计统计直接归属到单一请求 |

**可见性预检**　读取启动配置快照、日志类型及丢弃告警。按 [采样实现](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-common/src/mooncake_logging.cpp)，本版本 `MC_HIFREQ_LOG_SAMPLE_RATE` 未设置时为 1.0，非零 Trace 按 ID 稳定选择，零值走随机选择。仍受 INFO 级别、分支条件和独立开关限制。`MC_TRANSFER_TRACE_MIN_BYTES` 默认 0，常规传输报告需开启正字节门槛。Store 按批次、TENT 按请求判断大小，覆盖群体可能不同。`MC_UB_SLICE_CHIP_DIAG` 需要单独开启且任务命中采样。识别 `async log ring overran`、`ub_task_trace dropped`。配置无法确认时显示未知。

## 4. 总体结构与使用方式

```mermaid
flowchart LR
    A["已有日志目录 / 压缩包"] --> D["发现案例与预检"]
    B["可选 SSH / Kubernetes 采集"] --> D
    D --> E["按引擎及版本解析"]
    E --> F["分片事件索引与全量统计"]
    F --> G["异常筛选和关联"]
    G --> H["请求和瓶颈"]
    G --> I["URMA 和拓扑"]
    G --> J["SubMaster 与恢复"]
    H --> K["证据校验与离线站点"]
    I --> K
    J --> K
    F --> K
```

建议新增 `scripts/mc_diag.py` 和 `scripts/mc_diagnostics/`。使用不同名字避免入口与包同名。旧脚本保留参数和 HTML 输出，通过同一核心库逐步替换解析逻辑。库内将 `collect/`、`ingest/`、`correlate/`、`analysis/`、`render/` 分开，命令行只负责参数、并发和退出码。每个分析器声明所需事件、最低时间精度和缺失时的降级方式。

### 4.1 方法一，批量巡检及离线交付

以下为拟议接口，尚未实现。离线命令不执行集群发现或远程命令。

```bash
# 单个旧版工作目录，也支持单个 tar.gz、单个日志目录
python3 scripts/mc_diag.py pipeline ./run -o ./report --preflight-only
python3 scripts/mc_diag.py pipeline ./run -o ./report --jobs 2

# 多归档，多案例
python3 scripts/mc_diag.py pipeline --input-dir ./archives --pattern "**/*.tar.gz" \
  -o ./batch --jobs 4 --resume

# 清单指定节点、业务窗口、版本与时钟信息
python3 scripts/mc_diag.py pipeline --manifest ./cases.json -o ./cases-report
python3 scripts/mc_diag.py validate ./cases-report
python3 scripts/mc_diag.py render ./cases-report --render-only
```

**建议清单**　以下为虚构的测试输入。路径相对清单所在目录，运行配置来自采集方，未知项省略。

```json
{
  "schema": 1,
  "cases": [{
    "id": "get-fault-a",
    "revision": "d7267916f",
    "engine": "tent",
    "timezone": "+08:00",
    "window": ["2026-11-02T11:00:00+08:00", "2026-11-02T11:10:00+08:00"],
    "sources": [
      {"node": "n01", "role": "client", "path": "run/collected_logs/client01"},
      {"node": "n02", "role": "submaster", "path": "run/collected_logs/sm02"},
      {"node": "n03", "role": "store", "path": "run/collected_logs/store03"}
    ]
  }]
}
```

1. **发现**。优先使用清单，再识别 `collected_logs/<target>/`、`spdiag_show/`、轮转和压缩日志。兼容用户提供的 `all-core_<case>` 与 `time_<case>` 目录组织，按同一归档、相同父目录和完整后缀配对。仅兼容目录布局，DataSystem 日志正文不自动当作 Mooncake。重复、歧义或未配对项写入清单。严格配对模式下跳过不完整对，常规模式支持单源降级。
2. **预检**。检查输入格式、解包预算、磁盘空间、版本、角色、时区、时间精度、时间覆盖、日志开关、重复采集和丢弃记录。归档按成员流式读取，拒绝路径穿越、外部链接和过量展开。全无可识别来源时非零退出。
3. **执行**。案例内按预检、解析、统计、关联、专项分析、校验、发布顺序执行。专项可按数据依赖并行。同一总并发预算下调度案例和文件，禁止每个案例再单独开满线程。失败不影响其他案例。缺 URMA 数据允许只交付请求报告。
4. **续跑**。按归档内容摘要或目录文件清单及内容摘要、案例匹配、时钟校正、解析器和配置版本生成缓存签名。命中时还要验证产物完整性。只改样式可重新渲染。拒绝 `--resume` 与 `--force` 同用。每个案例完成后原子发布首页和清单，失败保持上一个完整结果。
5. **交付**。输出根目录包含 `index.html`、`batch.manifest.json`。每个 `runs/<case-id>/` 下有质量页、结论页、专项页、`analysis.json`、`evidence/`、`pipeline.manifest.json`。状态区分完成、部分可用、失败、跳过。任一必需阶段失败时批次非零退出。HTML、脚本、图表字体和数据切片全部离线可用，直接打开文件无需 CDN 或本机服务。

### 4.2 方法二，按问题单独分析

```bash
# 以下仍为拟议命令。先建一次索引，再按需反复查询
python3 scripts/mc_diag.py index ./run -o ./case
python3 scripts/mc_diag.py select ./case --op get,get_into --percentile 99.9 --limit 200
python3 scripts/mc_diag.py select ./case --status non-ok --duration 5ms..20ms --limit 500
python3 scripts/mc_diag.py trace ./case --trace-id 9137
python3 scripts/mc_diag.py perf ./case --group node,op --bucket 100ms
python3 scripts/mc_diag.py urma ./case --device ub0 --bucket 1ms --view flow,pool,probe,numa
python3 scripts/mc_diag.py topology ./case --mode slow --threshold 5ms
python3 scripts/mc_diag.py ha ./case --namespace prod --partition 37 --epoch 7
python3 scripts/mc_diag.py compare ./baseline ./candidate --group op,size,path
```

同一选项内多值取并集，不同条件取交集。明确耗时筛选和绝对时间窗口的区别，时长强制带单位，区间左闭右开。分位先对同操作、路径与大小的完整合格样本计算，再限制导出的明细条数。按错误码分别限量，避免高频错误淹没其他问题。

### 4.3 采集量与性能

- **全量概览与定向明细并行保留**。远程首轮按节点扫描外层记录、计数、配置、异常和周期摘要，汇总候选 Trace。第二轮仅取命中 Trace 的详细 INFO、关联任务和错误前后时间窗内无 Trace 的资源事件。失败没有外层记录时，仍可直接从节点故障、分区或令牌发起采集。单独提供完整日志打包。用同一来源坐标合并两轮结果，防止计数翻倍。
- **默认本地分析**。在线采集必须显式指定目标清单和时间范围，复用已有 SSH/Kubernetes 适配，限制并发、字节上限和超时。凭据用已有身份或外部配置注入，报告不包含密码、原始对象名和环境全量。对象、租户、地址按同一案例稳定脱敏。HTML 输出转义，原文仅保留授权片段。
- **大文件**。Python 流式解码，按来源生成独立 SQLite 分片和时间桶摘要，按 Trace 或资源哈希分区归并。保留行号或解压后的逻辑偏移。压缩输入需要二次定位时，缓存命中片段或一次顺序重扫。批量写入、单分片单写者，内存超限时落盘。默认只加载粗粒度图和最慢 200 条，缩放再读取细粒度切片。计数按求和聚合，峰值保留最大值，时延从原始样本或可合并直方图计算，不能平均节点 P99。

## 5. 关联规则和统计口径

### 5.1 同一套事件模型，四条关联链

每条记录保留 `case_id, node, role, process_instance, engine, event, wall_time, mono_ns, timestamp_source, trace_id, status, fields, source_file, line_no`。附加时钟精度、采样范围、解析器版本和原始事件名。缺失保留空值。统一时延为微秒、物理量为字节，64 位 ID 在 JSON 中使用字符串。

| 关联范围 | 首选字段与约束 |
|---|---|
| 请求与 RPC | 案例、发起实例、非零 Trace、操作、方法、尝试号。允许同 Trace 多个调用。远端无发起实例时按 Trace 查候选，再校验方法、目标、时间包络和唯一性 |
| 数据传输 | 本进程实例、引擎、批次、任务、分片、尝试。批次可关联多个任务。只凭批次地址或任务指针不能跨进程关联，复用时增加创建时间 |
| URMA 资源 | 传输实例、设备、JFC、令牌、池代次、通道代次、成员 ID。探测与业务分开。路径按本地网卡、对端身份、远端网卡及拓扑版本关联 |
| HA 控制面 | 集群、分区、分区代次、分配版本、注册版本、主节点任期。写入方本地序号须同时带写入方身份和注册代，再映射到分区批次 |

解析 `trace_id[123]`、`trace_id=123`、`key[value]`、`key=value`、嵌套的 `lease{...}`、`drain{...}` 和多值分位数组。前缀与正文 ID 冲突时保留二者并标冲突。`none`、0 和缺失值禁止相互关联。按原始文件身份、偏移和采集批次识别重复记录。不同请求即使内容相同也不能按文本去重。

- **直接证据**。明确的关联 ID、版本和唯一匹配，可展示调用边或状态变化。
- **候选关联**。只有目标、对象摘要、方法和时间相符，单列候选及理由，不能自动拼成一次成功链路。
- **未知**。跨机时钟不可信、重试存在多个候选、日志缺段或版本不匹配。显示缺失的下一条证据。

同进程优先用单调时钟做差。跨机使用带时区的事件时间、同步偏移和误差界限。误差覆盖事件先后差时不推断顺序。异步 MC_LOG 的 glog 时间接近写日志时间，不能替代事件发生时间。只具备日志时间时展示观测趋势，不据此算单向网络耗时。

### 5.2 请求与拓扑

- GET 分查询、选副本、分配、读取、释放，按本地内存、远端内存、卸载等实际路径展示。PUT 分校验、准备、PutStart、数据传输、PutEnd、失败撤销。Batch 同时展示批次数、对象数、成功与失败对象数。
- 展示整窗 QPS、活跃秒 QPS、成功率、超时率、吞吐、P50/P95/P99/P99.9、最大值和样本数。整窗包含已知空闲时间，缺失日志时段标为空缺。抽样时展示观测样本率，若有同口径全量计数器优先采用。只收集错误或尾部样本的归档不计算总体分位或失败率。
- 一个 API 只选一个权威根记录。内部 RPC、传输和重试独立计数。示例中 10 秒有 2 秒各 100 次请求，整窗为 20 次/秒，活跃秒为 100 次/秒。仅有两秒日志且其余覆盖未知时，不能假设其余时间空闲。
- 时间线展示父子嵌套和并行。只有共同时间基准的完整区间才算并集和独占耗时，禁止将端到端、RPC 和嵌套服务端耗时相加。仅当请求与服务端调用唯一配对且测量区间兼容时，给出客户端耗时减服务端耗时的差值，注明包括排队、编解码、传输和调度。
- 拓扑分元数据与数据传输两层。边显示尝试、服务端已观测、成功、失败、超时、慢请求、字节和样本数。只有客户端目标时标为尝试，缺失时进入未知桶。同一请求多次尝试在节点层去重，边层独立展示。按节点、网卡、芯片、分区、代次和时间刷选后，能下钻到对应证据。

## 6. URMA 专项，补齐 1 ms 三曲线与 Jetty 占用

### 6.1 三条曲线要比较什么

Mooncake 客户端可以直接发起单边传输，远端未必有与每次传输对应的 Worker 请求到达日志。建议主图在同一发起端对齐，另设业务视角。不要把请求结束时打印的日志当成到达事件。

| 图层 | 曲线及计数单位 | 建议采集位置 |
|---|---|---|
| 业务层 | API 进入、返回成功、返回失败，单位为请求。服务端 RPC 到达和结束另列 | RealClient 外层入口和统一退出。Master RPC 在服务处理入口记录，标为处理开始，不能等同网络收包 |
| 传输层第一条 | 每毫秒首次进入待发队列的业务分片数，重试重新入队另计 | [UbWorkers](https://github.com/HangCong126/Mooncake/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-transfer-engine/tent/src/transport/ub/workers.cpp) 的 submit / submitBatch 汇合后的实际入队点，每分片仅计一次 |
| 传输层第二条 | 每毫秒确认被硬件接受的业务 WR 数，部分接受只计接受数量；明确拒绝和接收未知另列 | 非池化 `adapter_->post` 和池化 `adapter_->postOne` 返回、解释接收结果后，记录返回时刻。避免把尝试调用次数当作接受数 |
| 传输层第三条 | 每毫秒业务完成队列条目数，成功和错误分开 | JFC 首次取出完成时记录时间，令牌归属确认后分类。排除探测、结束标记、重复转交。原生排空旁路要保存原取出时间和来源，无法覆盖时标明 |
| 辅助图层 | 队列深度、在途 WR、在用 Jetty、轮询间隔、排空积压、配额拒绝 | 单独维护计数、瞬时值、区间峰值和时延分布。显示单位和来源，时间轴联动 |

旧版的接收、Post、Poll 在业务上可能一对多。例子中一次 PUT 写两个副本、每副本四个分片、每片一次提交且各返回一条业务完成，业务图计 1，传输图累计 8、8、8。若只看到 7 个完成，先查跨桶、错误、接收未知、排空旁路和观测缺口，再判断是否仍在途。完成可能早于 Post 返回，单桶差值不代表在途数量。

**已有数据的降级展示**　`ub_task_trace` 只提供任务首尾时间和分片分布，不能把所有分片平摊到区间内。`urma_slice_chip_bindings` 能提供部分已提交信息，不能还原所有原生完成。现有 `ub_poller_stats` 没有业务/探测角色分栏，本基线中同一轮询线程可服务两类队列。不能由一秒摘要倒推一千个毫秒桶。面板需显式标注“任务级样本”“秒级摘要”或“原生计数未采集”。

### 6.2 Jetty、链路和 NUMA

- **在用 Jetty**。定义为当前持有有效业务租约的唯一发送池成员。成功借出增加，正常归还或首次转入退休时移出，每个成员只结算一次。展示区间末值、峰值，必要时增加时间加权均值。按设备、池和通道代次隔离。新采集窗口先记录初始值。与“窗口内使用过的 Jetty 数”“有未完成 WR 的 Jetty 数”“原生对象总数”分别命名。
- **池容量**。同时展示目标、空闲、占用、创建中、退休、隔离、删除待重试、预算占用和短缺持续时间。可服务容量按同一时刻的可用空闲及有效占用计算，不将创建中或隔离中当作可服务。记录借用失败原因、退役到允许删除、删除到补齐的阶段耗时。原生删除成功与后续记账完成分开。
- **链路状态**。按源网卡、对端、目标网卡、拓扑和故障代次显示首次故障、隔离、探测调度、发出、结果、通道重建、恢复门禁、首次恢复业务。分别标记本地资源不足、远端错误、超时、过期证据。探测成功不直接判为业务可用。
- **芯片与 NUMA**。按方向、节点、设备、源/目标芯片、内存位置统计 WR、字节和耗时。区分请求绑定、实际携带绑定参数、可验证的硬件执行位置。未绑定、未知和不支持单列。没有拓扑快照或硬件证据时只展示请求分布，不判定远端 NUMA 或强制调度。
- **完成与排空**。逻辑结果、硬件执行结果、资源安全分别展示。记录排空登记、等待标记、软件排空、删除就绪、删除返回、重新补齐和停机移交。区分未知执行结果与确认失败，避免建议对未知执行结果自动重试。

### 6.3 建议新增的最小观测接口

下面是示意字段，均需开发。优先在已有状态转换处采集。应用层成功返回时点保持不变。

| 事件或指标 | 建议字段 | 频率与开销控制 |
|---|---|---|
| `mc_flow_bucket` | 进程实例、传输实例、设备、线程分片、桶起点、桶宽、序号、初次入队、重试、接受、未知、拒绝、业务成功/错误完成、探测完成、标记、缺桶数 | 限时开启。每线程本地桶计数，后台归并成块写入独立诊断文件。无流量时压缩零区间 |
| `mc_pool_window` | 设备、池代次、可服务目标、空闲、占用、峰值、创建中、排空中、隔离、预算、借用失败分类 | 常态秒级或变化摘要。热点路径只在已有同步边界取数，不增加跨线程抢锁。精确峰值需池级更新，不能相加各线程峰值 |
| `mc_wr_link` | Trace、传输批次、任务、分片、尝试、令牌、完成队列、设备、池及通道代次、接收状态 | 仅跟踪选定请求或故障窗口。复用已有记录，避免两条路径重复打印 |
| `mc_poll_stall`、`mc_drain_stage` | 同一 JFC、轮询角色、间隔、等锁、排队、持锁和原生调用起止、阶段、结果 | 超阈值首条、持续摘要、恢复一次。锁外输出，轮询线程不执行额外排空或同步写盘 |
| `mc_clock_anchor` 与质量记录 | 进程启动标识、墙钟、单调时钟、误差、日志配置、掉队/丢弃计数、首尾序号 | 启动、周期校准和退出时记录。区分正常静默、采集暂停和数据丢失 |

1 ms 诊断建议限定节点、设备和时长，初始可设 30 秒。按单调时钟起点划分半开区间，同一进程线程共享起点。取已有时间戳优先，后台读取已封口的桶，带序号和溢出计数。以每个计数分片每毫秒 64 字节、32 个分片为例，30 秒原始数据约 58.6 MiB，另计索引和元数据。不能每个请求或每毫秒写一行 glog。关闭后不增加逐 WR 的时钟读取、堆分配或全局互斥。持续异常时先保留计数，允许丢弃明细并报告丢弃量。

## 7. SubMaster 专项和自动定界

### 7.1 关联请求成功与故障恢复

```text
请求          PutStart → 传输 → PutEnd → 客户端结果
                                 │
日志          本地入队 → 组批 → 分区提交确认 → 备机应用
                                      │
接管          分配版本变化 → 基线和回放 → 物化 → Ready 上报 → 主节点确认稳定
```

现有事件支持按分区展示接管、迁移、快照和异常。要把一次 PUT 追到接管节点，建议补齐以下映射。与先前 DFX 设计中的拟新增项共用同一个出口。

1. **请求到入队**。记录请求标识、分区、写入实例、注册版本、本地序号、入队结果。按启用的 HA 模式和业务分支解释结果，区分本地可见与后端提交。
2. **组批到确认**。建立本地序号到本地批次、分区代次、分区批次和最后序号的映射。区分事务成功、异常后回读确认、拒绝、未决。混合批次逐分区标明结果。序号不连续时不能用单一首尾区间冒充完整映射。
3. **回放到就绪**。记录备机、基线、目标与实际应用批次、物化结果、分配和注册版本、Ready 结果与稳定确认。只对相同历史比较水位，换代后重新建立基线。
4. **隔离与进程**。Store 实例、段 ID、端点、租约、视图版本共同定位。端点复用不等于原副本恢复。Watchdog 的故障确认、隔离结果、等待交接、重启预算和新进程按代次串联。

常态用分区级摘要和状态变化，按需采样保留请求映射。超过容量显示缺口。已确认写入要在崩溃后可审计，需另外定义持久证据来源和读取权限，诊断日志本身不提供数据恢复保证。

### 7.2 首批诊断规则

每条规则输出影响范围、时间窗、支持证据、反例、缺失证据、建议下一步，附原始文件与行号。先给事实，再给推断。只有阶段直接证据齐全时才确认相应现象。

| 观测组合 | 优先检查 | 禁止直接推断 |
|---|---|---|
| 业务进入稳定，传输入队下降，查询耗时升高 | 路由刷新、连接池、元数据服务端 | 网卡故障 |
| 入队稳定，接受数下降，排队增长且借用失败增加 | 同设备空闲数、额度、排空和补池 | 一定是 Jetty 数不足 |
| 接受稳定，业务完成下降，轮询间隔尖峰与排空锁重叠 | 同 JFC 等锁时间、调度暂停与原生调用 | 单凭完成变慢判定链路拥塞 |
| 探测成功但业务仍未恢复 | 代次是否匹配、节点和端口门禁、首次业务验证 | 探测成功等于业务已恢复 |
| 写成功后接管查询失败 | 最后可证实的入队、提交、应用与就绪版本，另查过期、删除、租户和段隔离 | 没有提交日志即数据丢失 |
| 部分分区写慢且排队增加 | 写入线程未决批次、事务耗时、重试、等待槽占用 | 用单个平均值判定整个集群过载 |

## 8. 实施顺序与验收

按一名熟悉代码的开发者估算，包含单元测试和离线样例，未包含真实多机环境准备、驱动排障及灰度周期。

| 阶段 | 交付 | 估算 |
|---|---|---:|
| P0 存量日志 | 旧入口兼容、纯离线预检、版本适配、请求和多次 RPC 关联、跨节点日志证据、耗时分组和质量页 | 5～8 人天 |
| P1 专项分析 | 批量归档和续跑、现有 UB 任务及池摘要、拓扑、HA 时间线、离线报告和案例比较 | 8～12 人天 |
| P2 精确计数 | 限时毫秒桶、池快照、令牌映射、排空慢阶段和持久化关联、开销验证 | 10～16 人天 |
| P3 规模化采集 | 分布式两阶段筛选、限流、失败重采、脱敏和大日志压测 | 5～8 人天 |

首个可交付版本为 P0，完整方案估计 28～44 人天。若核心诉求是 1 ms 三曲线，在 P0 期间先完成单节点计数原型和基准测试，优先于批次站点美化。

**回归与性能验收**

- 保留旧工具的 8 类操作统计样例。加入同一 Trace 多 RPC、两次重试、两副本多分片、空 Trace、同号跨进程、共享 JFC、重启换代、午夜跨日、异步乱序、日志轮转和重复归档。逐项核对输入行、关联边、独立请求和未知数。
- 用固定事件序列验证毫秒边界、部分接受、接收未知、完成早于提交返回、迟到完成、探测与标记混入、窗口开始时已有在途。无丢弃时，各粒度总数与注入数一致。有丢弃时缺桶必须可见。
- 对比同一节点正常与故障窗口，模拟借池失败、排空延迟、链路隔离、注册换代、日志提交异常。仅有错误包时不输出全量成功率。缺少接管确认时不得标记恢复完成。
- 断网打开报告并从异常图跳到脱敏证据。破坏一个子报告后续跑仅重算相关案例。跨节点时钟误差超过桶宽时禁用精确合并。压缩包异常和单节点缺日志不能拖垮整批。
- 性能按关闭、常态、限时明细三组与基线交替压测。记录吞吐、P99/P99.9、CPU、内存、日志速率及丢弃量。建议将关闭模式吞吐下降 1%、P99 增长 2% 作为首轮复测触发线，依据实际噪声和业务目标再定发布标准。分析器测量不同并发度下的峰值内存、临时空间、处理吞吐及索引命中率。

## 9. 证据范围

本次对照两个本地 Yuanrong 版本、Mooncake 当前源码和用户提供的使用指导，调用了现有 Python 解析与聚合函数做合成输入复核。未连接 K8s、SSH、etcd 或生产环境，未执行 Yuanrong 全量分析、实际故障注入或硬件性能测试。前文新增命令、事件与报告均为设计接口。
