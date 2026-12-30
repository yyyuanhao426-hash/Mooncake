# Mooncake SubMaster HA 定位定界与日志 DFX 设计建议

[通俗概述版](submaster-ha-dfx-overview.md) · 文中 C01～C11 沿用 SubMaster HA 代码评审的问题编号，定位速查见第 8 节。

| 项目 | 内容 |
| --- | --- |
| 分析版本 | `reliable_dev@d7267916f`，代码链接与行号以该版本为准 |
| 涉及范围 | 客户端路由、SubMaster RPC、CVM、OpLog、回放、快照、Store 租约、Watchdog、公共日志模块 |
| 设计目标 | 日常运行少输出，故障期间保留首个异常和影响面，恢复后能解释耗时和原因 |
| 实施状态 | 设计评审稿。第 2 节描述现有实现，其余章节明确标明复用项和建议新增能力。日志示例为模拟现场，参数是待验证的初值 |

## 1. 现场要回答的五个问题

值班人员看到 PutEnd 超时或分区长期迁移时，需要按顺序回答以下问题。

1. **影响多大**　限于一个请求、一个分区、一台主机，还是多个节点同时异常？
2. **卡在哪一步**　客户端在重试，业务线程在等锁，Writer 在等事务，还是接管节点在等 Ready？
3. **从何时开始**　第一条异常之前，是否发生租约更换、归属切换、队列达到上限或快照复制？
4. **证据是否充分**　能否用相同的节点实例、分区版本和日志水位串起因果关系？哪些信息仍未知？
5. **是否真正恢复**　重试是否成功，积压是否消退，接管是否稳定，恢复用了多长时间？

建议复用现有 glog、`MC_LOG`、SpDiag 和 `HAMetricManager`。常驻指标说明影响面，关键事件记录状态变化，按请求采样关联前后台，内存环形记录保存故障前的短期现场。

```mermaid
flowchart LR
    A[客户端与业务 RPC] --> E[统一诊断入口]
    B[CVM 与 Store 租约] --> E
    C[Writer 与回放快照] --> E
    D[Watchdog] -->|关联代际和事件编号| L[事件时间线]
    E --> M[低基数指标与阶段耗时]
    E --> S[首次异常与周期汇总]
    E --> R[有界内存记录]
    S --> L
    M --> H[管理接口与监控]
    R -->|异常触发或按需| F[现场文件]
    R --> H
```

**业务边界**　普通 SubMaster 对象的 [PutEnd](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_service.cpp#L10235) 在日志入队后可以对外可见。[提交到本地队列](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_service.cpp#L17942)、etcd 已持久化、Standby 已回放是三个时点。日志必须分别表示。诊断改造不改变成功语义，不让业务线程等待日志落盘，也不代替 C01～C11 的功能修复。

## 2. 现有能力和主要缺口

### 2.1 公共日志路径

| 能力 | 现有实现 | 对排障的影响 |
| --- | --- | --- |
| 同步日志 | `LOG`、`LOG_EVERY_N` 和 `VLOG` 直接使用 glog | 故障期间在 RPC 或持锁路径逐次打印，会放大格式化与输出竞争 |
| 异步日志 | [AsyncLogQueue](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-common/src/mooncake_logging.cpp#L103) 使用带互斥锁的预分配环形队列，默认 65,536 个槽位、2 个后台线程、约 1 秒周期刷新 | 队列满时覆盖最旧记录，已有累计丢弃告警，但不同严重程度共用容量。队列有界仍有生产侧锁和字符串开销 |
| 请求采样 | [ShouldSampleHiFreqLog](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-common/src/mooncake_logging.cpp#L311) 对非零 Trace ID 做稳定采样，零值退回线程局部随机采样 | 跨层使用同一个非零 ID 才能做出一致采样决定。首次读取后缓存采样率 |
| 日志参数 | [普通宏和采样宏](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-common/include/mooncake_logging.h#L68) 的条件判断位置不同 | 关闭 INFO 后，普通 `MC_LOG(INFO)` 仍可能执行参数表达式。采样宏可短路跳过 |
| 队列时间 | [LogEntry](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-common/src/mooncake_logging.cpp#L95) 保留文件、行号、级别、Trace ID 和消息，后台调用 glog 输出 | 落盘顺序和打印时间不能准确还原多个线程的事件产生顺序 |
| 运行配置 | `MC_LOG_QUEUE_SIZE`、`MC_LOG_WORKERS`、`MC_LOG_FLUSH_SECS`、`MC_HIFREQ_LOG_SAMPLE_RATE` | 容量和采样是不同控制点。单纯增加队列只能延后溢出，无法控制持续日志速率 |

### 2.2 两项已经验证的现象

[头文件注释](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-common/include/mooncake_logging.h#L17) 写明高频日志默认采样率为 0.1，[解析实现](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-common/src/mooncake_logging.cpp#L42) 在未配置时返回 1.0。使用当前 `mooncake_logging.cpp` 编译独立小程序，分进程测试非零 Trace ID 1～100000，得到下表。

| `MC_HIFREQ_LOG_SAMPLE_RATE` | 命中数 | 解释 |
| --- | ---: | --- |
| 未配置 | 100000 | 默认全部通过采样判断 |
| `0.001` | 84 | 对该组固定 ID 的实测值，其他 ID 集合会不同 |
| `0` | 0 | 关闭受此开关控制的高频采样 |

将 `FLAGS_minloglevel` 设置为 1，并在两个 INFO 宏的流参数中分别递增计数器。普通 `MC_LOG` 计数为 1，`MC_LOG_SAMPLED` 为 0。建议统一为惰性判断，改造前审查参数中的副作用，确保业务状态更新不依赖日志是否执行。

**日志量估算**　假设每秒 10 万次 Put，每次 PutStart 和 PutEnd 各输出一行，每行 300 字节，INFO 可见且无其他限频。按十进制单位估算，全天约 5.18 TB。即使只采样 0.1%，也有约 5.18 GB。这个算例说明仍需每秒条数与字节上限，未测量生产磁盘吞吐。

### 2.3 业务模块现状

| 链路 | 可复用的证据 | 当前盲点 |
| --- | --- | --- |
| 客户端及 RPC | [路由重试](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_client.cpp#L885) 已有 60 秒汇总及 SpDiag。[PutEnd](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/rpc_service.cpp#L666) 接收客户端 Trace ID | [PutStart](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/rpc_service.cpp#L645) 和 PutEnd 的部分失败路径逐请求打同步 WARNING，未受成功日志采样控制 |
| CVM | [接管决策](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/cvm/cvm_controller.cpp#L1572)、[Ready 上报](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/cvm/cvm_controller.cpp#L1037)、[交接超时](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/cvm/cvm_controller.cpp#L1425) 与 etcd 健康变化 | 交接超过 30 秒有告警，但未完整说明目标节点正在执行的阶段、跳过 Ready 的原因和最终恢复耗时 |
| Writer | [运行快照](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/include/ha_metric_manager.h#L150) 含槽位、队列、在途序号、重试和终止状态 | [混合批次失败日志](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_service.cpp#L17694) 只记录首个分区，无法证明它导致了失败。按次数限频也无法保证单位时间的输出量 |
| 回放与快照 | [回放循环](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/ha/leadership/master_service_supervisor.cpp#L962) 有停滞、缺口、安装失败等事件。[分区副本](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/ha/oplog/partition_oplog_replica.cpp#L175) 有基线和快照事件 | 需要区分单个分区无进展、整轮执行过慢与同线程上的快照任务阻塞 |
| Store | [租约维护](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/client_service.cpp#L1581)、[CVM 巡检](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/cvm/cvm_controller.cpp#L3041) 和 [隔离集合更新](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_service.cpp#L15703) | 缺少跨实例、跨租约和跨 Segment 的统一关联，难以区分续租失败、注册冲突和本机视图滞后 |
| Watchdog | [健康应答](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/ha/submaster_watchdog.cpp#L110) 包含业务、CVM、回放进度。[report](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/tools/mooncake_monitor.py#L634) 对相同故障和确认状态按 30 秒限频 | 同一隔离事件从判定、预算检查到重新准入和恢复缺少连续时间线 |
| 指标与性能 | [HA 指标导出](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/ha_metric_manager.cpp#L600)、[管理 HTTP](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_admin_service.cpp#L1501)、[周期摘要](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_admin_service.cpp#L297) | [详细 OpLog 性能开关](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/CMakeLists.txt#L71) 默认关闭。现有周期摘要启用后默认间隔 10 秒，不保证捕获短时峰值 |

### 2.4 三个容易误判的信号

- `ha_writer_accepting=1` 不能证明下一次 Reserve 必然成功。还要看等待槽位、提交组大小及 Commit 阶段的字节和归属校验。
- `ha_writer_stuck_first_sequence` 非零只说明当前有在途批次。是否超时要结合批次年龄、重试次数和上次成功时间。
- [当前 txn_latency_us](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/ha/oplog/ordered_oplog_writer.cpp#L711) 包含整个 `write_batch()`，可能包括前序水位读取、编码和结果核对。[callback_latency_us](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/ha/oplog/ordered_oplog_writer.cpp#L629) 统计到回调开始，未覆盖回调自身运行时间。这两组耗时需拆开。

## 3. 事件格式与跨线程关联

### 3.1 统一字段

保留 `event=名称 key=value` 风格。每行一个事件，字段值带空格或控制字符时统一转义。字段按需填写，无法确认的信息标明 `unknown`，不要把未知值写成 0。

| 类别 | 建议字段 | 使用约束 |
| --- | --- | --- |
| 事件来源 | `event`、`module`、`cluster`、`node`、`process_instance`、`event_seq` | 进程启动实例独立于主机启动 ID。序号用于同进程排序，可按线程分配号段并保留线程 ID |
| 时间 | `event_time_us`、`elapsed_us`、`last_progress_age_ms` | 生产侧记录系统时间，单调时钟量本地耗时。跨节点依据版本和事件关系校对，不能相减单调时钟 |
| 分区及节点身份 | `partition_id`、`epoch`、`assignment_rev`、`registration_rev`、`leader_term` | 区分 Owner 变化、分配记录更新、同名节点重注册和 Leader 变化 |
| 请求与批次 | `trace_id`、`operation_id`、`writer_generation`、`local_seq`、`local_batch`、`batch_id`、`seq` | 本地与分区流序号分别命名。写入一批、过滤部分条目时显式标记映射结果 |
| Store 与快照 | `store_instance_id`、`segment_id`、`endpoint`、`lease_generation`、`snapshot_id` | 端点可复用，不能作为唯一实例标识 |
| 诊断结果 | `stage`、`reason`、`error`、`result`、`evidence`、`retry_count`、`suppressed` | 原因使用固定枚举。配置项、错误码与实际观测结果分开记录 |

**证据等级**　`confirmed` 代表有直接返回值、同一事务比较结果或一致的权威证据。`observed` 代表失败后读到的状态。`unknown` 代表尚无足够证据。普通 CAS 失败不能直接推断哪一项比较失败，更不能把混合批次里的首个分区当作故障分区。

### 3.2 一次请求怎样串到 Standby

```mermaid
sequenceDiagram
    participant C as Client
    participant M as MasterService
    participant W as Writer
    participant E as etcd
    participant S as Standby
    C->>M: PutEnd，trace_id 1001
    M->>W: 接收入队，writer_generation 3，local_seq 201
    M-->>C: 返回成功
    W->>W: 封批 local_batch 15
    W->>E: 分区 37，epoch 7，batch_id 8，seq 98
    E-->>W: 提交确认
    S->>E: 读取分区 37 的批次 8
    S->>S: 应用到 seq 98
```

1. 客户端和服务端沿用 `ScopedTraceId`。对有采样资格的请求，在 Writer 的 `PendingEntry` 中保存最小诊断上下文。跨线程显式传递，禁止读取后台线程原有的线程局部 ID 来代替。
2. 封批和重排时，记录 `(writer_generation, local_seq) → (partition_id, epoch, batch_id, seq)`。条目被过滤、事务待核对和已确认持久化分别记录，映射以最终提交结果为准。
3. Standby 按分区和批次范围关联。共享批次可能包含多个请求，不能把整批标成一个 Trace ID。未来若有日志流代际，也纳入关联键。
4. 默认只为采样请求保留明细，不修改持久化 OpLog 协议。进程异常退出可能丢失内存中的映射，现场缺证据时只能给出已确认的范围。

## 4. 输出策略与公共日志模块

### 4.1 日志级别与故障生命周期

| 级别 | 适用场景 | 推荐输出 |
| --- | --- | --- |
| ERROR | 已确认的校验失败、日志断链、不可恢复的状态损坏 | 保留首条及关键版本，重复错误聚合，触发受限现场保存 |
| WARNING | 续租风险、持续背压、无进展、依赖异常 | 首次异常与持续汇总，带影响面、持续时间和重试结果 |
| INFO | 配置生效、选主、接管、隔离和恢复 | 输出关键状态变化。一次涉及大量分区时合并为一组 |
| VLOG(1/2) | 分区选择、细粒度回放、单次比较等 | 限定模块和对象，设置失效时间 |
| 请求明细 | 业务链路及阶段时间 | 明确开启后按 Trace ID 采样，另设总量预算 |

`OBJECT_ALREADY_EXISTS`、`OBJECT_NOT_FOUND` 等符合业务预期的返回先计数。`STALE_ROUTE`、`PARTITION_MIGRATING` 和 `PARTITION_NOT_OWNED` 要同时统计初次失败与重试后终态。短时自愈仅作汇总，重试耗尽、比例激增或长时间未恢复再升级。严重异常绕过普通请求采样，仍受独立事故预算保护。

```mermaid
stateDiagram-v2
    [*] --> Healthy
    Healthy --> FirstFailure: 首次异常
    FirstFailure --> Degraded: 持续失败
    Degraded --> Degraded: 到期汇总
    FirstFailure --> Recovering: 首次成功
    Degraded --> Recovering: 首次成功
    Recovering --> Degraded: 再次失败
    Recovering --> Healthy: 连续成功且业务水位恢复
```

**状态管理**　按模块、事件、原因及有界对象身份维护首次发生时间、最后发生时间、总次数、窗口次数、影响对象数、最大耗时和最近错误。状态表满时归并到模块级其他项并计数。新代际不继承旧代成功证据。首条失败后即使没有下一次请求，也由后台定时任务推进汇总。没有新消息不能推断故障已恢复。

**建议起始预算**

| 控制点 | 初始策略 |
| --- | --- |
| 单一故障 | 首次记录，5 秒、30 秒后输出摘要，之后每 60 秒一次。有明确恢复证据时输出结束记录 |
| 同类故障 | 每秒 5～10 条详细样例，批量故障只列影响面及 Top 5 对象 |
| 进程普通诊断 | 每秒 50～100 条并限制总字节速率，单条 2～4 KiB，超长字段截断并标记 |
| 关键事件 | 独立预留容量和预算，优先首因、隔离决策及恢复终态。超限时保留聚合和丢失计数 |
| 正常请求 | 默认不逐条打印或极低比例采样。采样与全局条数、字节预算同时生效 |

单个对象的首条事件受上层总预算约束。1024 个分区同时失败时，优先保留节点级首因和分区样例，其余明细进入有界内存记录。区分主动抑制 `suppressed`、队列覆盖 `dropped` 和记录器覆盖 `overwritten`，避免误判。

### 4.2 公共接口和并发约束

以下接口为设计示意，当前代码尚未提供。

```cpp
MC_LOG_RATELIMIT(WARNING, EventId::ETCD_TXN_FAILED,
                 std::chrono::seconds(30))
    << "module=oplog error=" << error;

MC_LOG_ON_CHANGE(INFO, EventId::CVM_ROLE_CHANGED, old_role, new_role)
    << "node=" << master_id;

MC_LOG_SLOW(WARNING, EventId::REPLAY_LOOP_SLOW, elapsed_us, threshold_us)
    << "partition_count=" << count;

diag.ReportFailure(EventId::OPLOG_BACKPRESSURE,
                   FailureReason::WAITING_SLOTS_FULL, context);
diag.ReportRecovery(EventId::OPLOG_BACKPRESSURE, context);
```

- 公共宏负责惰性求值、时间限频和预算。HA 模块负责定义有效的状态变化、故障范围和恢复条件。采样、等级与预算判断都应放在主机查询、字符串构造和对象遍历之前。
- 热路径只更新分片或线程局部计数。故障状态使用有界分片表，不按对象 Key 无限扩展。记录状态与抑制数时考虑并发首次失败只输出一次。
- 业务锁内只复制必要的标量，锁外格式化。后台消费者不反向获取业务锁。日志下游满时禁止阻塞 RPC 等待磁盘，禁止为了输出日志发起额外的同步网络请求。
- 保留现有严重终止日志的语义。普通队列与关键记录分配独立容量，丢弃统计通过独立计数器导出，不能递归向拥塞队列写告警。
- 默认不输出对象内容、原始 Key、凭据、完整 Token 或认证参数。需要关联对象时使用受控的脱敏标识。清理客户端与 RPC 已有明文 Key 日志，敏感字段不得进入 Dump。


## 5. 各业务流程的诊断设计

下文标注“保留”的事件在当前版本已存在，其余事件名及新增字段为建议。示例用单行表示一条记录，时间和数值仅用于展示定位逻辑。

### 5.1 CVM 成员、选主与自隔离

| 诊断点 | 事件与字段 |
| --- | --- |
| 注册与选举 | `cvm_registration_changed`、`cvm_leader_changed`，记录新旧注册修订号、租约代际、新旧 Leader 和任期 |
| 自隔离 | `cvm_self_fence_enter`、`cvm_self_fence_exit`，记录原因、最后成功续租距今、视图版本及隔离持续时间 |
| 依赖与 Watch | 保留 `cvm_etcd_health`，新增 `cvm_watch_broken`、`cvm_watch_recovered`、`cvm_assignment_refresh_failed`，区分成员和分区 Watch |
| Leader 调度 | `cvm_leader_tick_slow`，分解刷新视图、读取控制信息、Store 巡检、归属协调、再均衡和快照调度 |

[自隔离条件](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/cvm/cvm_controller.cpp#L2006) 可能同时成立，建议记录主原因与条件集合。明确区分 etcd 不可达、续租失联、接近租约安全边界、注册消失、注册变更和视图尚未重新确认。健康查询返回异常时不要在每次业务访问中重复打印。

下面模拟一次 [LeaderTick](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/cvm/cvm_controller.cpp#L3072) 执行过慢时的记录。

```text
event=cvm_leader_tick_slow node=SM01 total_ms=3852 refresh_assignment_ms=22 refresh_inputs_ms=7 store_lease_ms=3612 reconcile_ms=186 rebalance_ms=13 snapshot_ms=12
```

本例中 Store 巡检耗时 3612 ms，占整轮约 94%。下一步查巡检扫描量、异常段数量和事务耗时，避免把整个延迟归给选举。

### 5.2 故障接管与 Ready 闭环

```mermaid
flowchart TD
    A[原 Owner 缺失] --> B[选择接管节点]
    B -->|等待追平| C[记录落后量和等待原因]
    C --> B
    B --> D[切换归属并进入迁移态]
    D --> E[准备恢复基线]
    E --> F[回放到提交水位]
    F --> G[安装到业务服务]
    G --> H[上报 Ready]
    H --> I[等待 Leader 确认]
    I -->|注册代际变化| H
    I --> J[分区稳定]
    E -->|确认历史缺口| K[尝试其他节点或受控冷启动]
    K --> E
```

图中的注册代际变化回到上报阶段是建议的恢复行为，对应 C01。增加诊断不能自动修复当前去重问题。

[目标节点安装入口](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/ha/leadership/master_service_supervisor.cpp#L891) 和 [Leader 判定](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/cvm/cvm_controller.cpp#L1351) 应共享分区与代际标识。每次进入阶段更新内存状态，只在关键转移、失败、超时和完成时输出。

| 阶段 | 事件 | 关键证据 |
| --- | --- | --- |
| 发现故障与选点 | `partition_owner_lost`、`partition_takeover_waiting` | 离线时长、候选数、等待原因、备份进度及允许落后量 |
| 切换归属 | 保留 `partition_takeover` | 原节点、目标节点、旧新 Epoch、任期、接管路径。区分切换前后修订号 |
| 恢复与安装 | `partition_recovery_started`、保留 `partition_replay_baseline`、`partition_install_failed` | 基线来源、已应用和已提交批次、对象量、安装错误 |
| 上报与确认 | 保留 `partition_ready_report`，新增 `partition_ready_invalidated`、`partition_recovery_stalled` | 当前注册与上报注册版本、安装版本、跳过原因、最近进展、Ready 观测来源 |
| 最终稳定 | `partition_handoff_completed` | 选点、切换、回放、安装、上报、等待确认及总耗时，是否使用冷启动 |

**C01 示例**　节点已追平但分区仍在迁移，建议输出以下现场。

```text
event=partition_recovery_stalled node=SM02 partition_id=37 epoch=7 stage=WAIT_STABLE elapsed_ms=10321 applied_batch=123 durable_batch=123 installed_epoch=7 reported_epoch=7 reported_registration_rev=100 registration_rev=182 ready_key_present=false reason=READY_REGISTRATION_CHANGED evidence=observed
```

此时优先核对租约替换与 Ready 补报。`ready_key_present` 来自已有权威读或限额诊断查询，没有观测时填写 `unknown`。若上报成功但 Leader 仍未确认，再查 assignment 版本、Leader 的缓存水位和 CAS 结果。总接管时间由一个观察者计量，阶段耗时由执行节点独立记录，避免跨节点重复相加。

### 5.3 业务 RPC、路由与副本状态

- 客户端将同一逻辑请求的初次错误、刷新路由、切换节点、退避和最终结果关联。沿用 [路由耗时统计](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_client.cpp#L885)，分别统计自动重试成功和预算耗尽。避免客户端、服务端和底层依赖重复打印同一业务错误的整段堆栈。
- 分别统计 `PutStart`、`PutEnd`、`CopyEnd`、`MoveEnd`、`Remove` 的拒绝阶段。采样明细记录操作类型、分区、请求和服务端所见 Epoch、错误码以及是否已产生本地可见变化。
- 对 [MoveEnd](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_service.cpp#L12220) 增加失败后状态一致性检查。若源副本由 COMPLETE 转为 REMOVED、目标仍为 PROCESSING 且提交遭拒绝，记录 `replica_transition_inconsistent`。从已有对象锁保护的状态复制前后值，包含引用计数变化及任务是否保留，锁外输出。此类异常不应混在普通限流摘要中。

### 5.4 OpLog Writer 与混合批次

```mermaid
flowchart LR
    A[预留和校验] --> B[入队等待]
    B --> C[封批和分组]
    C --> D[读取水位及编码]
    D --> E[etcd 事务]
    E -->|结果不确定| F[核对不可变记录]
    F -->|未决| G[重试等待]
    G --> E
    E -->|成功| H[结算并唤醒]
    F -->|确认提交| H
    H --> I[回调排队]
    I --> J[回调执行]
```

| 建议字段 | 计量边界 | 能区分的问题 |
| --- | --- | --- |
| `reserve_lock_wait_us`、`prepare_us` | 从请求锁到获得锁，随后计量归属与预算检查 | 锁竞争、校验慢 |
| `queue_wait_us`、`seal_batch_us` | 提交进入队列至开始封批，以及封批本身 | Writer 排队或封批开销 |
| `group_us`、`prefix_read_us`、`encode_us` | [分区分组和记录构造](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_service.cpp#L17527) 的三个阶段 | 本地计算、权威读、序列化 |
| `etcd_txn_us`、`verify_us` | [TxnCompareAndPut 及结果核对](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_service.cpp#L17661) 分别计时 | 写事务慢、回读核对慢 |
| `retry_wait_us`、`inflight_age_ms` | 累计退避，当前批次至今总年龄 | 重试放大、后端调用未返回 |
| `callback_wait_us`、`callback_exec_us` | 持久化至回调开始，回调开始至结束 | 消费积压、回调自身或对象锁慢 |

**拒绝原因**　保留对外错误码，内部区分 `WAITING_SLOTS_FULL`、`BUFFER_BYTES_FULL`、`ENTRY_TOO_LARGE`、`GROUP_TOO_LARGE`、`NOT_ACCEPTING`、`PARTITION_MIGRATING`、`OWNER_CHANGED`、`PARTITION_QUARANTINED`、`SELF_FENCED`、`WRITER_STOPPED`。在实际拒绝分支记录原因，不能只根据 RPC 错误码反推。

**C05 示例**　当前 [单批条数](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_service.cpp#L17723) 和 [等待槽位](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/ha/oplog/ordered_oplog_writer.cpp#L323) 共用上限。评审定向测试中，首批阻塞后另一个分区提交 100 条 1 KiB 日志，24 条成功、76 条拒绝。下例展示如何将大量重复拒绝压缩成三种记录，示例数值并非该测试的计数。

```text
event=oplog_admission_rejected node=SM01 reason=WAITING_SLOTS_FULL waiting_slots=24 waiting_limit=24 buffered_bytes=28672 buffer_limit_bytes=268435456 inflight_batch=125 inflight_age_ms=318
event=oplog_backpressure_summary node=SM01 window_sec=10 reason=WAITING_SLOTS_FULL rejected=186532 affected_partitions=218 oldest_pending_ms=821 top_partitions=37,58,103 suppressed=186531
event=oplog_backpressure_recovered node=SM01 duration_ms=12583 rejected_total=213521 affected_partitions=221 max_pending_ms=952 remaining_queue=0
```

槽位满是本次拒绝的直接原因。还需结合在途批次、事务耗时和最近成功时间查清为何不能及时封批。

**C06 混合批次**　沿用 [FindRejectedOpLogEntries](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_service.cpp#L17471) 已有读结果，记录 `stream_count`、`rejected_entries`、`surviving_entries`、原子组数、涉及分区样例、当前重试阶段。若只有事务比较失败，输出 `failed_partition=unknown`。事后读取发现 Owner 变化时，同时给出预期与观测的节点、Epoch 和修订号，标记 `evidence=observed`。核对已提交的事务应单独计数，防止将可恢复的网络超时误记成数据丢失。

### 5.5 Standby 回放、Checkpoint、Snapshot 和裁剪

[当前循环](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/ha/leadership/master_service_supervisor.cpp#L1035) 在同一线程完成多种任务。需要同时保留“当前线程在哪一步”“本轮哪个分区最慢”“单分区多久没有进展”。仅在循环结束时统计总耗时，无法定位尚未返回的调用。

```text
event=partition_replay_loop_slow node=SM02 loop_ms=5862 partitions=512 active_partitions=32 empty_partitions=480 poll_ms=816 restore_ms=30 checkpoint_ms=21 snapshot_ms=4832 install_ms=93 progress_report_ms=70 slowest_partition=83 slowest_stage=SNAPSHOT_RETAIN
event=partition_replay_stalled partition_id=37 role=STANDBY epoch=8 stage=READ_BATCH baseline=CHECKPOINT applied_batch=125 durable_batch=168 compaction_floor=98 lag_batches=43 last_progress_age_ms=5321 retry_count=5 error=ETCD_OPERATION_ERROR
```

- 在进入可能阻塞的调用前更新线程、分区、阶段和单调时钟起点，返回后更新结果。由独立观察者读取固定容量状态，不能让卡住的线程负责给自己报超时。
- 回放游标没有变化时先区分已追平与有待处理数据。依据 [PollOnce](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/ha/oplog/oplog_batch_standby_reader.cpp#L66) 区分等待后缀、裁剪水位超前、批次缺失、校验失败、序号断裂、应用失败。暂时不可见不能直接升级成历史损坏。
- [Checkpoint 恢复](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/ha/oplog/partition_oplog_replica.cpp#L328) 记录候选来源、拒绝原因、CRC、格式版本、批次和回退路径。C10 引入身份校验后再增加日志流代际字段，当下无法确认的身份不得伪造。
- 快照记录本地读写、编码、远端复制、保留确认、发布、裁剪和 GC 分阶段耗时。保留 `partition_snapshot_published`、`partition_snapshot_retained` 等事件。记录字节数、对象数、对端、当前与目标裁剪水位、阻塞 Standby 及其进度。
- 正常空轮询、逐对象回放和逐块复制只计数。无变化的大批量定时快照按窗口汇总，异常时列出最慢任务。

### 5.6 Store 租约、挂载与副本隔离

```mermaid
sequenceDiagram
    participant S as Store
    participant E as etcd
    participant C as CVM
    participant M as SubMaster
    S->>E: 注册端点与实例，绑定租约
    S->>M: MountSegment
    M->>E: 查询注册并发布段描述符
    S->>E: KeepAlive
    C->>E: 读取注册与描述符，判定隔离
    E-->>M: 通知描述符变化
    M->>M: 更新可读与可分配集合
```

| 阶段 | 建议事件 | 定界证据 |
| --- | --- | --- |
| 端点注册与换租 | `store_registration_created`、`store_registration_conflict`、`store_lease_replaced` | 请求实例、观测到的持有者、注册版本、换租原因和结果。当前无条件写不能可靠识别冲突，C02 完成条件注册后才能确认拒绝 |
| 描述符发布 | `store_descriptor_publish_failed`、`store_descriptor_unmanaged` | 查询失败、明确兼容模式或键缺失，是否已开放分配，重试结果 |
| 续租维护 | `store_keepalive_degraded`、`store_lease_loop_slow` | 上次成功距今、TTL、锁等待、清理数量及耗时、KeepAlive RPC 耗时 |
| CVM 决策 | `store_isolation_decision`、`store_recovered` | 注册实例与描述符实例、决策原因、CAS 结果、隔离持续时间 |
| 本机生效 | `store_isolation_applied`、`store_endpoint_reused` | Watch 版本、旧新 Segment、端点是否复用、受影响段数和实际匹配依据 |

```text
event=store_lease_loop_slow node=Store01 lease_ttl_ms=10000 last_keepalive_age_ms=8420 lock_wait_ms=260 cleanup_count=8 cleanup_rpc_ms=5102 keepalive_rpc_ms=320
event=store_endpoint_reused endpoint=E old_instance=A new_instance=B old_segment_id=S1 new_segment_id=S2 old_segment_isolated=true endpoint_isolated=false
```

第一条优先排查 C08 的清理顺序与锁等待。第二条提示 C09 的身份复用，仍需确认读取时命中的 Segment、Buffer 可用性及旧代清理状态，不能仅据此断言发生了误读。正常 KeepAlive 不逐次打印。

### 5.7 Watchdog 进程级诊断

将 [故障观测](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/tools/mooncake_monitor.py#L422)、[隔离](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/tools/mooncake_monitor.py#L686) 和 [重启准入](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/tools/mooncake_monitor.py#L645) 串成一条时间线。故障事件 ID 跨进程保存，重新注册后记录新旧 generation 及总恢复时间。

```text
DETECTED → CONFIRMED → BUDGET_CHECK → PROCESS_PAUSED → ETCD_FENCED
         → PROCESS_EXITED → WAIT_HANDOFF → RESTART → REGISTERED → RECOVERED
```

每一步记录执行结果和未进入下一步的原因。区分隔离预算不足、实例已变化、事务结果未知、进程未完全暂停、分区交接未完成和重启预算耗尽。兼容旧布局时输出实际选择的归属前缀及剩余归属数量，定位 C11。

```text
event=watchdog_fault_confirmed event_id=WD1024 node=SM02 generation=8 pid=12345 fault=business-stalled business_running=32 business_completed_delta=0 business_probe_delta=0 cvm_progress_delta=156 replay_progress_delta=23 etcd_reachable=true stall_ms=7231
```

本例将范围缩小到业务执行路径。还需通过线程池、锁等待和持久化等待证据定位具体调用。保留现有对 Socket 失败、etcd 不可用和仅回放停滞的谨慎处理，日志等级不直接驱动杀进程。

建议在发出暂停信号前尽力获取最近有效快照。初始总预算 100～300 ms，超时记录 `capture_result=timeout` 并继续原有安全流程。冻结进程可能完全无法响应，应优先使用进程外已有证据。禁止为 Dump 取消准入校验、跳过隔离预算或延迟必要的保护动作。

## 6. 故障前的内存记录与现场导出

建议在进程内增加固定容量的环形记录器（Flight Recorder）。它用于回答“告警之前发生了什么”。它可以覆盖旧记录，不参与元数据提交、回放和恢复，不作为持久化证明。

### 6.1 记录排列与成本

```cpp
struct HaTraceRecord {
    uint64_t timestamp_ns, event_seq, trace_id, epoch, arg1, arg2;
    uint32_t partition_id, thread_id;
    uint16_t event_id, stage;
    int32_t error_code;
};
static_assert(sizeof(HaTraceRecord) == 64);
```

事件字典按版本说明两个参数的含义和单位。例如 Writer 提交事件使用本地序号与批次号，Ready 事件使用注册修订号与分配修订号。文件头记录字典版本、进程启动标识、节点、时钟基准和覆盖量。禁止存放指针、悬空引用和原始业务数据。

| 槽数 | 仅记录体占用 | 每秒写 1 万条时约可回看 |
| ---: | ---: | ---: |
| 16,384 | 1 MiB | 1.6 秒 |
| 65,536 | 4 MiB | 6.6 秒 |
| 262,144 | 16 MiB | 26 秒 |
| 1,048,576 | 64 MiB | 105 秒 |

建议从每进程 4～16 MiB 的记录体开始，另算索引、发布标记和导出缓存。为低频控制事件与采样请求分别预留空间。上表按均匀速率估算，实际窗口取决于各分片写入速率。导出时给出最早和最晚有效时间，避免承诺固定回看时长。

- 启动时预分配有上限的分片，优先单写者。热路径只写定长标量，按线程分配局部序号，不为每个对象建表。
- 可用双缓冲分片，写方在记录边界切换并发布只读块，读方用 acquire 获取已 release 发布的块，完成读取后才允许复用。缓冲用尽时记丢失，业务线程不等导出完成。禁止读写同时访问仍会被覆盖的普通结构体。
- 导出线程只取已发布的块，超时分片返回 `partial=true` 和缺失范围。进程无响应时不能要求写线程配合。若必须保留强杀前的现场，可二期评估受权限保护的共享内存和进程外读取。

### 6.2 自动触发与降级

建议先覆盖以下条件。阈值以故障注入结果和实际超时配置校准，安全动作不依赖导出结果。

| 触发条件 | 随记录附带的快照 |
| --- | --- |
| Writer 有待处理条目且连续 3 秒没有进展 | 最老批次、排队深度、当前事务阶段、退避、回调进度 |
| 接管停在同一阶段 10～30 秒 | 上次推进时间、归属与注册版本、已回放水位、Ready 判定 |
| 首次校验失败、快照重试耗尽 | 基线身份、失败批次、来源、校验结果、备选来源 |
| Store 实例冲突、隔离异常或错误率持续升高 | 新旧实例、受影响段数、最后成功时刻、错误分布 |
| Watchdog 将执行隔离 | 进程身份、检测链、最近已发布的状态与采集结果 |

同一事故合并触发，建议单进程 5 分钟内最多自动导出一次，单文件上限 32 MiB，最多保留 5 份且不超过 24 小时。限额内优先保留控制事件与故障前最近的记录。目录固定、仅运维授权可读、临时文件写完再发布。磁盘满、权限错误或超时只计失败并退避，避免循环触发。日志只输出导出编号、原因、覆盖时间和结果。

## 7. 监控指标与现场查询

### 7.1 复用已有指标

[HAMetricManager 导出逻辑](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/ha_metric_manager.cpp#L600) 已具备以下观测点。先将其接入同一看板，再按缺口补充。

| 现有前缀 | 代表性后缀 | 用途 |
| --- | --- | --- |
| `ha_writer_` | `accepting`、`waiting_slots`、`committed_queue_depth`、`callback_queue_depth` | 对比接收状态、暂存和回调积压 |
| `ha_writer_` | `retry_count`、`retry_delay_ms`、`last_error`、`durable_batch_id`、`durable_sequence` | 判断重试和 Writer 进度，不能替代逐分区权威水位 |
| `ha_submaster_` | `handoffs_ready_total`、`handoffs_overdue_total`、`under_replicated_partitions` | 观察接管和备份覆盖情况 |
| `ha_submaster_` | `snapshot_degraded_partitions`、`prune_backlog_batches` | 观察快照退化和裁剪积压 |

**建议新增指标**

| 范围 | 常驻计数或状态 | 阶段耗时与分布 |
| --- | --- | --- |
| CVM | `ha_cvm_self_fenced`、`ha_cvm_keepalive_age_ms`、`ha_cvm_assignment_cache_age_ms` | `ha_cvm_leader_tick_duration_us` |
| 接管 | `ha_handoff_inflight`、`ha_handoff_oldest_ms` | `ha_handoff_stage_duration_us` |
| Writer | `ha_writer_buffered_bytes`、`ha_writer_reject_total{reason}`、`ha_writer_oldest_pending_ms` | `ha_writer_txn_duration_us`、`ha_writer_callback_exec_us` |
| 回放与快照 | `ha_replay_lag_max_batches`、`ha_replay_stalled_partitions` | `ha_replay_loop_duration_us`、`ha_snapshot_peer_copy_duration_us` |
| Store | `ha_store_lease_keepalive_age_ms`、`ha_store_registration_conflict_total`、`ha_store_isolated_segments` | `ha_store_lease_lock_wait_us`、`ha_store_lease_rpc_us` |
| 日志模块 | `mc_log_dropped_total{severity}`、`mc_log_suppressed_total{module}`、队列水位、导出失败次数 | 输出排队时间、最近成功刷新距今 |

常驻指标只使用有限枚举标签。分区号、对象 Key、节点实例、Trace ID、错误文本都不作为动态标签。高频耗时分布可采样，记录样本量和采样率。仪表板注明观察节点、统计窗口和数据新鲜度。没有待处理任务时停滞时长归零，观测失败单独标为未知。

### 7.2 诊断接口建议

现有 [Master 管理接口](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/master_admin_service.cpp#L1501) 提供 `/metrics`、`/metrics/summary` 和 `/ha_status`，[CVM 接口](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/src/cvm/cvm_http_server.cpp#L140) 提供 `/partitions` 和 `/segment_view`。部署时先确认目标进程实际启用的监听端口和路由。以下为建议扩展的管理接口。

| 方法及路径 | 用途 |
| --- | --- |
| `GET /diagnostics/ha` | 本节点角色、版本、隔离原因、各模块最后进展和主要告警 |
| `GET /diagnostics/partition/37` | 分区 37 的归属、接管阶段、恢复来源、水位和未满足条件 |
| `GET /diagnostics/oplog`、`GET /diagnostics/replay` | 当前批次、最近拒绝原因、最慢阶段和落后分区样例 |
| `GET /diagnostics/store`、`GET /diagnostics/snapshot` | 注册冲突、隔离范围、复制与裁剪阻塞原因 |
| `GET /diagnostics/logging` | 实际采样率、剩余调试时间、队列占用、抑制和丢弃数 |
| `POST /diagnostics/dump` | 触发一次有界异步采集，返回任务编号和是否被限频 |

以查询分区 37 为例，下面的模拟返回能说明为何“日志已经追平”仍未恢复业务。

```json
{
  "node": "SM02",
  "partition_id": 37,
  "epoch": 7,
  "state": "MIGRATING",
  "stage": "WAIT_STABLE",
  "stage_age_ms": 10321,
  "applied_batch": 123,
  "durable_batch": 123,
  "registration_rev": 182,
  "reported_registration_rev": 100,
  "ready_key_present": false,
  "blocked_by": "READY_REGISTRATION_CHANGED",
  "source": "cached_observation",
  "observation_age_ms": 210
}
```

读取接口默认只读本地缓存，返回采样时间、数据来源和失效标志，限制查询并发、响应字节和条目数。禁止遍历完整对象表或每次查询都同步访问 etcd。管理面需鉴权并限定访问网络，导出和临时调试需要单独授权、审计与自动到期。未提供保护时关闭新增接口。

## 8. 现场定位速查

先确认节点、进程代际和时间窗口，再按下表缩小范围。单个指标只用于筛选，根因结论需要同一代际的事件或权威状态佐证。

| 现场表现 | 先看证据 | 下一步 |
| --- | --- | --- |
| 多个节点同时停止服务 | 各节点最近成功续租、etcd 访问错误、视图年龄与隔离时点 | 多节点同期异常检查公共依赖。单节点异常查本机网络、线程停顿或注册变化 |
| 分区迁移不结束（C01） | 安装与回放已完成，上报注册版本落后 | 核对 Ready 是否随旧租约消失、补报是否被去重、Leader 是否看到新记录 |
| Store 重启后副本突然不可用（C02、C03、C09） | 新旧实例注册顺序、查询是失败还是确认为空、被隔离的 Segment | 分开验证旧实例覆盖、查询异常时放行和误伤同节点其他段 |
| MoveEnd 失败后读不到源副本（C04） | 拒绝前后源、目标副本状态与引用数 | 对照失败分支的回滚及任务清理 |
| 写请求大量被拒绝（C05） | 等待槽位满、字节水位低，或拒绝原因是隔离 | 先确定哪一项限额生效，再查最老批次为什么未推进 |
| 多分区一起变慢（C06） | 混合批次组成、事务与核对耗时、回调队列增长 | 持久化不动查提交链。持久化在推进而回调堆积查执行线程和对象锁 |
| 备份普遍落后或只有一处落后（C07） | 一轮耗时、每轮扫描量、最慢分区、复制与恢复阶段 | 区分串行扫描拖慢整轮、个别历史缺口及快照下载阻塞 |
| 续租偶发超时（C08） | 等锁、持锁和网络耗时，最近成功距今 | 核对是否在锁内执行慢 RPC，区分本地排队和网络延迟 |
| 重建后恢复到可疑历史（C10） | Checkpoint 的集群、分区和代际身份，校验结果 | 核实是否加载了其他历史或复用了测试目录 |
| Watchdog 误判或重启停滞（C11） | 布局来源、隔离预算、进程身份、最后完成的动作 | 核对旧 `ring_slots` 与新 `partitions` 的解析和接管等待条件 |
| 客户端收到成功，切主后对象缺失 | 请求入队、本地可见、持久化确认、目标应用四项证据 | 定位最后已证实的阶段。样本缺失或提交结果未知时标注证据不足 |
| 告警期间日志突然变少 | 主动抑制数、队列丢弃数、记录覆盖量、导出结果 | 确认是否超出预算或输出端阻塞，避免将没有日志解释为恢复 |

## 9. 配置、改造顺序与工作量

### 9.1 三种运行方式

| 方式 | 建议策略 |
| --- | --- |
| 生产默认 | 保留关键变化与低成本指标，正常 RPC 明细关闭，存在异常时每 30～60 秒汇总。定期摘要与单故障摘要共用预算 |
| 临时性能分析 | 对指定模块按请求采样 0.1%～1%，开启阶段耗时分布，5～15 分钟自动恢复 |
| 单点故障调试 | 限定节点、分区、事件和级别，持续 1～5 分钟。即使定向全采样，也要限制每秒条数和字节 |

下例为拟议的临时调试策略，当前环境变量不能直接解析该 JSON。仅对 SM02 的分区 37 生效，5 分钟后恢复原配置。

```json
{
  "module": "replay",
  "node": "SM02",
  "partition_id": 37,
  "sample_rate": 0.01,
  "ttl_sec": 300,
  "max_lines_per_sec": 10,
  "max_bytes_per_sec": 32768
}
```

新配置先校验范围和权限，再以不可变快照整体切换。统一采样配置与头文件说明，显式记录启动生效值。已有进程级采样开关可能影响其他模块，建议先在 HA 明细入口增加独立开关，保留旧配置兼容路径，测量影响后再调整公共默认值。

### 9.2 建议落点

- 公共层沿用 `mooncake-common/include/mooncake_logging.h` 和 `src/mooncake_logging.cpp`，分步引入 `log_rate_limiter`、`flight_recorder` 的头文件与实现。优先复用现有消费线程，避免每个模块自建线程。
- HA 层建议增加 `mooncake-store/include/ha/ha_diag_events.h`、`ha_diagnostics.h` 及对应实现。统一维护事件字典、故障状态和快照，业务模块在实际决策点提供原因。
- 监控层扩展 `ha_metric_manager.cpp`、`master_admin_service.cpp` 和 `cvm_http_server.cpp`。Watchdog 使用同一组进程、代际和分区标识，与进程内日志对齐。
- 保留 [接管测试](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/tests/st/submaster/submaster_failover_test.cpp#L496) 和 [快照测试](https://github.com/ma-xiang/Supercache/blob/d7267916fb0a54d3bce4fce7d46be92ad4d6c07f/mooncake-store/tests/st/submaster/submaster_snapshot_test.cpp#L688) 依赖的连续文本 `event=partition_takeover partition_id=`、`event=partition_snapshot_published partition_id=`。扩展字段追加到原有匹配片段之后。后续逐步让测试按字段解析。

### 9.3 分期估算

以下按熟悉当前实现的开发人员估算，包含模块自测。D13 是跨模块验证，单独计入。估算不含 C01～C11 功能修复、集群部署及外部监控平台建设。

| 编号 | 工作项 | 优先级 | 人天 |
| --- | --- | --- | ---: |
| D01 | 采样默认值治理、关闭日志时跳过参数计算 | P1 | 1～2 |
| D02 | 时间限频、首次异常、汇总与恢复 | P1 | 2～3 |
| D03 | 事件字典、关联字段与时间口径 | P1 | 1～2 |
| D04 | CVM 自隔离、接管阶段与 Ready 判断 | P1 | 2～3 |
| D05 | Writer 拒绝原因、阶段耗时、跨分区影响 | P1 | 2～3 |
| D06 | Store 注册、续租、隔离和恢复证据 | P1 | 2～3 |
| D07 | 回放、快照、Checkpoint 与裁剪 | P1 | 2～4 |
| D08 | 基础指标与日志丢失统计 | P1 | 2～3 |
| D09 | Watchdog 进程外现场关联 | P2 | 1～2 |
| D10 | 关键队列容量预留和过载降级 | P2 | 2～3 |
| D11 | 环形记录器和受限导出 | P2 | 4～6 |
| D12 | 诊断接口与临时过滤策略 | P2 | 3～5 |
| D13 | 故障注入、性能对比和并发验证 | P1，贯穿两期 | 3～5 |

一期 D01～D08 约 14～23 人天，先使现有值班日志能够解释拒绝、卡点和恢复。二期 D09～D12 约 10～16 人天，补足故障前证据和在线查询。连同 D13 合计约 **27～44 人天**。若资源有限，优先完成 D01～D05 和配套验证。

## 10. 验证方法与验收建议

下列数值是拟议目标，尚需在相同硬件、相同请求分布和相同日志输出端下做对照测试。

| 场景 | 验证内容与建议目标 |
| --- | --- |
| 正常稳定运行 | 高并发读写与长时间空闲各跑一轮。新增 HA 诊断日志平均每节点每秒不超过 1 条，既有周期指标日志单列，正常请求无逐条打印 |
| 性能基线 | 分别对比原版本、仅计数、默认诊断、临时采样。观测吞吐、P99、CPU、锁等待、分配次数及磁盘写入。默认模式吞吐下降目标小于 1%，P99 增幅小于 3%，多轮报告波动范围 |
| 同类故障持续发生 | 持续阻塞事务并高并发写入。健康输出端在检测后 1 秒内看到首条异常，持续期按限频策略汇总，恢复后有清晰的影响面和持续时间 |
| 分区批量异常 | 注入多分区故障及注册变化。总预算生效、影响数正确、保留典型样例。值班人员能在 1 分钟内判断异常模块和阶段 |
| 故障与恢复交错 | 同时触发首次异常、并发恢复、代际更换、旧回包迟到。验证首条去重、窗口计数、恢复证据和无后续流量时的汇总 |
| 持久化与回放 | 分别阻塞入队、事务、回调和回放，切换 Owner。逐一确认最后可证明的阶段，验证未知结果不会误报为已持久化或已丢失 |
| 输出端失效 | 模拟慢磁盘、队列满、磁盘满与导出超时。检查关键记录的独立容量、丢弃计数和业务线程无同步等待。输出全失效时仍能从指标判断证据缺口 |
| 并发与停机 | 使用线程检测工具覆盖写入、分片切换、导出、配置变更和停止竞争。验证无数据竞争、锁循环、悬空访问或因诊断新增的无限等待 |
| 兼容性与安全 | 回归现有采样、接管、快照和 Watchdog 测试。核查敏感字段、调试到期、导出权限、文件上限及故障时原有隔离动作不被跳过 |

验收时为每次故障保留输入条件、首个异常、阶段耗时、影响范围、恢复依据以及未取得的证据。若无法从记录区分两个可能原因，优先在实际判断分支补充一个原因字段，避免开启全链路逐条打印。
