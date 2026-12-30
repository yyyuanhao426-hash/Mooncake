# Mooncake URMA 链路管理、可靠传输与 Jetty 池化 DFX 设计

[通俗概述版](ubfault-urma-dfx-overview.md) · [分析基线 4a6fe66d4](https://github.com/HangCong126/Mooncake/commit/4a6fe66d4406984dfe7356e40dc2c15d153a1946)

| 项目 | 说明 |
| --- | --- |
| 分支 | `ubfault_dev`，分析时本地与 `hc147/ubfault_dev` 一致。源码链接固定到该提交 |
| 主路径 | TENT 的 UB Transport，RM 单边 READ/WRITE，重点为物理端口、可靠设备、按需探测、池化发送 Jetty |
| 边界 | 区分仅探测、仅池化及两者同时启用。传统 Kunpeng Transport、原生 RC、独立库有序收发不套用本文全部结论 |
| 证据 | 代码和已有测试用例的静态分析。文中的故障现场是构造示例，阈值和工作量是建议初值，未做硬件压测 |
| 交付范围 | 日志、指标、现场采集及验证设计。新增事件、字段和查询能力均为提案，不改变重试、仲裁、排空或资源释放语义 |

## 1. 设计结论

**优先补齐默认运行时的故障证据，以及请求从逻辑层到物理层的关联。** 当前已经能按开关追踪探测结果、Jetty 退休和补池。现场仍可能答不出“为什么这一笔没有发出去”“为什么探测成功还不能走原路径”“为什么还有空闲 Jetty，健康请求也在排队”。

遇到吞吐下降、尾延迟突升或传输失败时，按四层逐步定界。

| 层次 | 首先回答 | 最有区分度的证据 |
| --- | --- | --- |
| 请求 | 哪些请求受影响，是否真正交给硬件 | 请求与分片标识、最后完成阶段、被接收的证据、最终结果 |
| 路径 | 单条本地到远端的边异常，还是本地端口整体不可用 | 候选淘汰原因、原生完成状态、探测证据、端口与对端版本 |
| 资源 | 借不到成员、排不干净、删不掉，还是补不回来 | 各池存量、共享限额、最老未完成阶段、原生调用耗时 |
| 调度 | 硬件慢，还是软件没有及时轮询、处理或分发 | 轮询间隔、等锁和持锁时间、维护进度、逻辑完成队列等待 |

设计采用四类互补证据。低成本计数器常开，状态改变才输出事件，少量请求保留完整耗时，定长内存记录用于回看告警前的过程。严重故障的首个样例独立于正常请求采样。

## 2. 对照当前代码理解传输链

### 2.1 组件分工

```mermaid
flowchart TD
    A[请求拆成 Task 和 Slice] --> B[UbWorkers 路由与配额]
    B --> C[可靠 Adapter 逻辑 Jetty]
    C --> D[Device 选择物理路径并租用成员]
    D --> E[URMA 提交及业务 JFC]
    E --> F[处理原生完成与结算]
    F --> G[逻辑 JFC 分发给原请求]
    G --> H[完成或受控重试]
    F -->|符合条件的故障| P[验证本地到对端的边]
    P --> Q[独立探测 JFC]
    Q -->|有效探测证据| R[隔离或恢复该边]
    R --> D
    F -->|池化成员故障| T[退休与排空]
    T --> U[重置和删除]
    T --> V[按剩余预算补池]
    U -->|释放容量| V
    V --> D
```

- [安装器](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/install.cpp#L189) 把多条物理 Rail 包装成逻辑设备 `reliable_dev`。这里的 `reliable_dev` 是运行时设备名。上层看到的逻辑 NIC、逻辑 Jetty 与底层实际发送的端口、Jetty 并不一一对应。
- [配置选择](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/selection.cpp#L352) 要求原生探测使用独立 JFC。[线程创建](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/resources.cpp#L222) 和 [维护循环](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L733) 显示，启用后台维护时有一个维护线程，启用发送池时另有退休和补池线程。业务侧 [pollJfc](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L857) 和维护侧都可进入 `progress()`，由 [servicePaths](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/probe.cpp#L302) 推进探测。**独立探测 JFC 并不意味着有独立探测轮询线程。** 不能沿用旧版本的线程假设解释延迟。
- [物理完成分发](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/adapter.cpp#L851) 先从可靠设备汇聚完成，再按原始 token 放回所属逻辑 JFC。TENT 对独立单边操作启用乱序完成，已完成的分片可以越过另一条 Rail 上未完成的分片。这里仍有 Adapter 互斥锁和 Device 锁两层串行点。

| 池化 | 探测 | 排障时应观察 |
| --- | --- | --- |
| 关 | 关 | 常规原生路径。先核实实际安装的设备，不能期待可靠设备的池化日志 |
| 开 | 关 | 有独占发送成员和退休补池，无探测证据。`skipped reason=disabled` 属配置结果 |
| 关 | 开 | 直接使用发布的 Jetty，可按需探测。共享发送资源出错时不能推断存在独占成员替换 |
| 开 | 开 | 发送成员生命周期和路径健康分别管理，两者都要检查 |

### 2.2 几个容易混淆的对象

| 对象 | 含义 | 诊断时不能混用的状态 |
| --- | --- | --- |
| Device / Rail / Lane | 可靠设备、物理路径资源及其运行状态。一个设备组可包含多个 EID | 逻辑设备仍在服务，不代表每条 Rail 均可用 |
| Edge | 本地 Rail 到某个对端发布目标的连接关系 | 一条边隔离不能推断整个端口掉线，同端口其他对端可能正常 |
| Jetty | 本地提交或接收工作的队列资源 | 锚点 Jetty、池化发送成员、探测 Jetty、逻辑 Jetty 各有独立身份 |
| WR / CQE / JFC | 一次工作请求、完成记录及其完成队列 | 一次请求可拆成多个 WR。原生完成、逻辑完成和业务终态发生在不同时间 |
| Fence | 证明旧操作不会再访问相关资源的安全条件 | 能安全回收不等于业务写入必定成功，也不证明从未执行 |

### 2.3 现有诊断能力与缺口

本分支最近两个提交已经补充了物理成功路径和故障链追踪。下面列的是现有能力，后文以此为基础增加诊断。

| 现有入口 | 触发方式和内容 | 使用限制 |
| --- | --- | --- |
| [安装日志](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/install.cpp#L169) | `UB reliable_dev physical_ports=… jetty_pool=… probe=…`。`observability.verbose_events` 与 `topology_dump_limit` 控制物理端口明细 | 仅看模块开关，无法还原每端口真实探测能力、各类配额与生效后的超时 |
| [任务采样](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub_transport.cpp#L826) 和 [ub_task_trace](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/include/tent/transport/ub/task_trace.h#L246) | `MC_TRANSFER_TRACE_MIN_BYTES` 配置正数门槛，结合高频采样和 INFO，输出排队、准备、提交、设备等待及完成耗时 | 逻辑层的 `device_us` 含软件等待，不能直接解释为线路时延。报告队列有上限 |
| [ub_pre_post](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/workers.cpp#L1200) | 已采样任务按事件类型控制重复输出，记录阶段、对端、分片、重试等。普通等待还需开启任务跟踪或分片诊断 | 未被采到的失败缺少常驻原因分布 |
| [urma_slice_chip_bindings](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/workers.cpp#L1423) | `MC_UB_SLICE_CHIP_DIAG=1` 且任务采样命中时打印 token、分片及逻辑绑定 | 逻辑 Jetty ID 不能直接当成物理发送成员 ID。现有输出含任务指针 |
| [ub_poller_stats](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/workers.cpp#L656) | 高频采样启用时约每秒尝试输出逻辑 Poll 次数、空轮询、耗时、完成数和休眠数 | 缺少每条物理 Rail 的轮询空窗、锁等待和探测调度延迟 |
| [ub_rm_path](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/adapter.cpp#L419) | `MC_UB_RM_PATH_DIAG=1` 且池化开启。[成功结算](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L690) 时每个 Context 最多保留前 2048 条，正常关闭排空后通过 `LOG(INFO)` 输出 | 仅成功样本，达到上限后不滚动。进程被强杀或关闭一直忙时可能没有输出，不能据此估算长期失败率或 P99 |
| [fault_log 接入](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/adapter.cpp#L393) | 未传自定义回调时，`MC_UB_RM_FAULT_DIAG=1` 安装 `MC_LOG(INFO)` 回调，输出故障、探测、退休、删除和补池事件 | 默认关闭。打开后没有逐事件时间预算，INFO 被过滤时仍可能已完成底层格式化 |
| [ub_rm_pool_stats](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/fault_diag.h#L64) | 默认 TENT 安装下，故障诊断开启后，维护线程约每秒逐 Rail 输出存量和累计值 | 持 Device 锁遍历边。多处累计值及时间戳只有设置 `fault_log` 才更新，`faults_total` 只覆盖经过相应函数的 routed 故障，不能当全部错误数 |

**三个开关之间的关系**

1. [全局高频采样](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-common/src/mooncake_logging.cpp#L42) 未配置时实现返回 1.0。设为 0 会关闭受其控制的任务和轮询采样，无法关闭单独启用的 `ub_rm_fault` 或 `ub_rm_path`。后两者在创建 Context 时读取开关，现场修改环境变量不会更新已有 Context。
2. [observability.sample_every](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/selection.cpp#L244) 已解析。在本版本可靠设备的故障回调和路径采集入口未找到按该值采样的逻辑。不能把它当作当前故障日志的限流器。
3. [diag::log](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/fault_diag.h#L45) 在调用线程构造字符串，再调用回调。[公共异步队列](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-common/src/mooncake_logging.cpp#L124) 入队要获取互斥锁，满时覆盖旧消息。即使写磁盘在后台，格式化和队列竞争仍可能影响提交、轮询及维护。`LOG_EVERY_N` 仅按次数抽取，故障速率越高，每秒输出越多。

**量级示例**　假设 8 条 Rail、每条每秒输出一条 400 字节池统计，一天约 69 万条、276 MB，尚未计入探测、退休、补池和公共日志前缀。该估算只说明常开全量诊断的成本，与实际运行压测无关。

## 3. 怎样把一次请求与故障现场串起来

### 3.1 跨层身份与时间

```mermaid
sequenceDiagram
    participant W as TENT Worker
    participant A as Adapter
    participant D as 可靠 Device
    participant N as 物理 Jetty
    participant P as 探测通道
    W->>A: task / slice / attempt_no / completion_token
    A->>D: WR.user_ctx = completion_token
    D->>N: WR.user_ctx = native_attempt
    N-->>D: CQE.user_ctx = native_attempt
    D->>P: 请求验证相关边并记录原因
    D-->>A: 结算后恢复原 completion_token
    A-->>W: 逻辑完成及执行确定性
    P-->>D: probe_token 和原生探测结果
```

图示为失败后可能出现的一种顺序，探测、业务结算和补池可以并行。不能依赖日志打印先后恢复因果。

| 层次 | 保留或新增字段 | 关联规则 |
| --- | --- | --- |
| 进程和设备 | `node_id, boot_id, context_id, event_seq, time_ns` | 进程重启、Context 重开均换代。单调时钟用于同一时钟域内的耗时，补充墙钟与误差用于跨节点对照 |
| 业务请求 | `trace_id, task_id, slice_id, attempt_no, op, bytes, deadline_left_us` | Trace ID 可能为零或多个任务共用。增加进程内任务序号，避免依赖地址 |
| 一次物理尝试 | `completion_token, native_attempt, rail, generation, slot, slot_epoch, native_jetty` | [原生提交](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L275) 改写 user_ctx。现有 `ub_rm_fault token` 是上层 cookie，`attempt` 是底层 token。换路可在同一上层 token 下创建新尝试 |
| 远端目标 | `device_group, eid_index, peer_incarnation, topology_epoch, target_epoch, remote_jetty` | 同一个 EID 或 Jetty 数字可复用。远端换代时旧记录只解释旧代际 |
| 探测和事故 | `incident_id, verify_id, channel_id, channel_epoch, probe_token, trigger_token` | 探测计数属于通道，多次业务失败可合并为一次验证。保留首个触发和合并次数，不能直接与业务 token 等值关联 |

为兼容现有工具，原日志字段保留并追加新字段。建议在 [Adapter 提交](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/adapter.cpp#L815)、[Device 结算](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L671) 和 [Worker 完成](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/workers.cpp#L1560) 三处各记一条定长关联记录。正常请求只采样，故障路径从现有 Pending 或 Inflight 复制必要标量。不要依赖 Poll 线程当前的线程局部 Trace ID。

### 3.2 最小事件契约

每条关键记录带 `event / phase / reason / scope / outcome / evidence`。同一事故的首次记录、汇总和结束复用 `incident_id`。业务状态码、原生返回码、原生 CQE、软件合成状态分别记录。未知填 `unknown`，缺失时间不填 0。下例均为拟议格式。

```text
event=ub_attempt_result ctx=3 token=712 native_attempt=980 rail=2 gen=8 jetty=41 op=WRITE source=cqe_length native_status=SUCCESS expected_bytes=4096 observed_bytes=512 effective_status=LOC_LEN_ERR verify=false
event=ub_retry_decision ctx=3 token=712 execution=failed retry=false reason=MEMORY_ERROR final=true
```

[长度检查](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L623) 可以把错误长度的成功完成改判成本地长度错误。现有 `source=cqe_length code=0` 中的 0 可能是原生成功码。保留原始值与改判值，防止把这类故障误归给链路。

## 4. 链路发现、选路和资源准入

### 4.1 安装与绑定

[安装计划](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/install.h#L52) 的初值包括每条 Rail 6 个池成员、探测间隔和超时各 1000 ms、退避上限 30000 ms、每端口同时探测 1 个、每个对端实例预算 4 个、补池周期 50 ms。用户配置、设备能力和安装路径会影响最终值。现场优先读取实际生效值。

[安装校验](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/selection.cpp#L217) 要求池化使用物理 RM 端口，且与旧的 `jetty_reuse.enable` 配置互斥。下文的成员复用专指发送池内部的借出归还。

**建议每次安装只输出一条摘要。** 记录逻辑设备、实际模式、物理端口数、设备组数、每条 Rail 的 JFC 深度及保留量、每组替换额度、探测启用范围、超时、采样和诊断开关。端口多时摘要给出分布、差异和截断数量，详情由快照提供。

| 代码位置 | 需要增加的证据 | 排查目的 |
| --- | --- | --- |
| [安装配额](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/install.cpp#L21)、[预创建](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/resources.cpp#L190) | `target_limit, reserved, active, release_pending, failed_rail, failed_step, rollback_result` | 区分节点目标 Jetty 限额、创建 JFC/JFR 失败、锚点失败、发送成员预填失败和探测区注册失败 |
| [物理配对](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/adapter.cpp#L282) | 原始候选、EID 范围过滤、邻接过滤、对端缺失端口、成功数和首个失败样例 | 部分端口可用时，逻辑连接成功可能掩盖物理路径减少 |
| [版本化绑定](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/resources.cpp#L454) | 新旧拓扑与目标版本、`import_reused, import_us, generation_before/after, stale_reason` | 相同目标可复用导入句柄。新发布失败不可推断旧目标已退役，旧代完成不可计入新代 |
| [分段和路径匹配](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L15) | 可用目标数、匹配内存段数、导入失败阶段、耗时、剩余请求预算 | 区分绑定成功但内存段不匹配、首次导入过慢以及业务 WR 未提交 |

[配置解析](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/selection.cpp#L261) 将部分历史参数读到 `unused`，包括 `probe.failure_threshold`、`probe.area_reimport_threshold`、`jetty_pool.retire_timeout_ms`。建议在显式配置这些参数时合并输出一次兼容性提示，注明本路径未按该值执行。不要拿配置值解释第一次验证即隔离，或推断到期后一定删除。

### 4.2 为什么有端口却发不出去

[路径过滤](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability-core/path_router.cpp#L32)、[排序](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability-core/include/ub_reliability/core/path_score.h#L28) 和 [租用成员](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L171) 分属不同判断。可用候选按拓扑、在途负载、配额占用、路径及共享目标压力、已有带宽样本等排序。选中后仍可能无法租用。

```mermaid
flowchart TD
    A[尝试发送] --> B{有当前版本且可用的路径}
    B -->|否| C[区分版本过期和路径不可达]
    B -->|是| D{有空闲成员和业务额度}
    D -->|否| E[暂缓并统计压力来源]
    D -->|是| F{租用及最终校验通过}
    F -->|否| G[记录共享预算或状态变化]
    F -->|是| H[提交给 URMA]
    H --> I[跟踪接收证据与完成]
```

| 原始信号 | 建议内部原因 | 需要同时记录 |
| --- | --- | --- |
| `ESTALE` | `PUBLICATION_RETIRED / SEGMENT_ROUTE_STALE` | 对端版本、上次刷新、是否再次命中旧缓存 |
| `ENETDOWN` | `RAIL_INELIGIBLE / AWAITING_PEER / EDGE_ISOLATED / PARAM_INVALID / ROUTES_EXHAUSTED` | 原始候选、已尝试路径、各原因淘汰数 |
| `EAGAIN` 或上层 TooManyRequests | `NO_IDLE / DELETE_IN_PROGRESS / JFC_CREDIT / QUEUE_CAP / QUARANTINE_LIMIT / TOMBSTONE_LIMIT / LOGICAL_DEPTH` | 发生在哪一层、当前占用和上限、本次推迟时长与累计次数 |
| `ENODATA / ETIMEDOUT` | `SEGMENT_IMPORT_FAILED / DEADLINE_BEFORE_POST` 等 | 是否到达原生提交、耗时分解、剩余预算和是否可证明未执行 |

原因值在实际分支采集，表中映射不穷尽所有返回路径。[chooseReadWritePath](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L358) 对无候选结果做归并。不要见 `EAGAIN` 就判断池小，也不要见 `ENETDOWN` 就判定网线故障。复用扫描过程中已有的判断，单个候选只记首个淘汰原因，记录候选总数与已检查数，禁止为诊断再遍历一遍全部路径。

[TENT 发包](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/workers.cpp#L1380) 设置 `defer_on_pressure`。遇到 [Adapter 压力返回](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/adapter.cpp#L778) 后，Worker 可将分片放回 [deferred_](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/workers.cpp#L726)。Adapter 的 `waiting_` 另有适用分支。要分开统计两处队列，避免把推迟发包统计成线路重传。

**性能定界**　按 Rail 维护被选次数、字节占比、无候选次数和最大等待时间。只有在存在多个同等可用候选且持续偏斜时，才导出胜出路径与最多两个落选样例。比较业务流量、候选可用时间和拓扑优先级，避免把正常的就近路由当成负载均衡故障。

## 5. 可靠传输与重试判定

### 5.1 业务实际执行到了哪一步

[原生 post](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L260) 之前先登记尝试。post 返回错误时，还要看 bad WR 指针以及是否出现矛盾完成。[核心结算](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability-core/pooled_host_api.cpp#L258) 将接收证据、完成数量与 Fence 合并判断。

| 证据 | 当前行为要点 | 建议记录 |
| --- | --- | --- |
| 未下发，或明确拒绝且没有矛盾完成 | 可以证明未执行。[特定链路错误](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L496) 可在 Device 内尝试其他 Rail | `acceptance=not_accepted, execution=not_executed, next_rail, retry_layer=device` |
| 正常接收且恰有一个有效完成 | 依据完成结果和长度结算，失败时上层按类别处理 | `native_status, effective_status, completion_count, expected_bytes, observed_bytes` |
| 接收不明、重复或矛盾完成、排空时仍缺完成 | 必须等待安全证明，可能以执行未知结束 | `acceptance, evidence, fence_reason, proof, execution=unknown`。拒绝与完成矛盾时保留两份原始证据 |
| 设备已经结算，客户端仍超时 | 继续查逻辑队列分发、超时竞争和上层剩余预算 | `settle_to_ready_us, ready_to_dispatch_us, resolution_winner, final_outcome` |

[分类转换](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/adapter.cpp#L238) 把 ACK 超时映射为 TIMEOUT，本地访问错误映射为 REMOTE_PATH_ERROR，本地长度和数据污染错误归为 MEMORY_ERROR。保留原生值与转换结果。`REMOTE_PATH_ERROR` 是软件处理类别，不能据此认定远端设备损坏。

[完成处理](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/workers.cpp#L1605) 对执行不明的特定 WRITE 错误禁止重试。[超时重试门槛](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/workers.cpp#L1779) 还检查请求截止时间、`not_executed` 和 `retry_timeout_write`。建议记录实际 `retry_allowed`、最终是否调度、重试层、尝试上限、剩余时间和拒绝原因。**超时、资源已安全释放、写入未执行是三个不同判断。** 不从一个字段推断其余两个。

### 5.2 识别超时与并发等待

| 时间点 | 当前证据 | 新增观测建议 |
| --- | --- | --- |
| 发包前 | [提交前截止时间检查](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L476) | 连接、导入、等待配额、推迟累计耗时，标明尚未提交 |
| 物理 WR 超时 | [progress](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L812) 轮询业务 JFC 后扫描已发送条目 | `posted_ns, deadline_ns, detected_late_us, last_poll_gap_us, oldest_pending_us`，区分到期与发现到期 |
| 上层分片超时 | [业务 Poll 循环](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/workers.cpp#L650) 周期进入 [scanTimeouts](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/workers.cpp#L1638)，持 `endpoint_drain_mutex_` 扫描并调用 quiesce | `scan_lock_wait_us, scan_hold_us, expired_count, quiesce_us, drained_count, still_inflight` |
| 逻辑 Jetty 排空 | [Adapter::quiesceJetty](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/adapter.cpp#L895) 循环推进，休眠约 50 µs 时释放 Adapter 数据锁 | 记录进度循环数、最后变化时间、待决量及成功证明。上层扫描锁的范围仍需单独测量 |
| 结算后 | [逻辑完成分发](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/adapter.cpp#L879) 再交给 Worker | 记录就绪队列等待、被超时流程先处理的次数、迟到或无主完成数 |

**最值得验证的性能风险**　一次慢 quiesce 可能让当前 Poll 线程停留在超时处理，其他扫描线程也可能在同一把锁上等待。另一个风险是 Device 锁内执行探测资源操作及日志格式化。二者都可以产生“业务完成很慢”的表象。建议分别测量尝试加锁到获得锁、锁内执行、原生调用和两次轮询之间的空窗。嵌套耗时不要重复相加。代码显示了潜在等待路径，尚不足以证明死锁或线上性能下降。

## 6. 探测、状态转换和恢复

### 6.1 一次业务报错如何触发验证

[failAttempt](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/probe.cpp#L241) 处理失败成员并按条件请求验证。业务长度错误、数据污染、本地操作错误、未支持操作码不按普通链路故障请求验证。本地操作错误还可能触发 Rail 故障。探测关闭、对端缺少探测区、同一条边已在验证或已隔离时，不会为每笔业务失败新发一次探测。

```mermaid
stateDiagram-v2
    [*] --> Eligible
    Eligible --> Verifying: 业务异常且允许验证
    Verifying --> Eligible: 有效成功或未取得隔离证据并结束验证
    Verifying --> Isolated: 有效本地访问错误或 ACK 超时
    Isolated --> Isolated: 重复失败或没有有效恢复证据
    Isolated --> Eligible: 当前边有效探测成功
    Eligible --> Retired: 发布被替代
    Verifying --> Retired: 发布被替代
    Isolated --> Retired: 发布被替代
```

图为诊断视角的归纳。代码实际由多个标志组合表达。[blocked](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/internal.h#L263) 检查旧边、隔离和参数失效，`verify=true` 本身不封锁选路。图中 Eligible 仅表示探测这层未阻塞。**未取得失败证据和已经确认成功应分别计数。**

[调度器](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/probe.cpp#L302) 先消费在途探测，再按对端实例预算、每端口通道数和轮转顺序安排下一次。没有绑定的旧边会逐步淘汰。健康路径没有持续的全量心跳。建议对 `VERIFY_PENDING` 记录 `wait_reason=BACKOFF / PEER_BUDGET / PORT_BUSY / SAME_EDGE_INFLIGHT / NO_BINDING / RAIL_DRAINING`，并记录请求验证至首次发包的等待时间。

### 6.2 什么证据有资格改变链路状态

[ProbeChannel::start](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/probe.cpp#L514) 按需创建或重建探测通道，导入专用探测区，发出 1 字节 WRITE。[poll](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/probe.cpp#L605) 过滤标记、错误方向和不匹配 token。非歧义、未进入重置、未停机、截止前且长度合法的结果才进入观测。成功的 WRITE 完成长度允许为 0 或 1。

| 观测 | [状态处理](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/probe.cpp#L67) | 诊断重点 |
| --- | --- | --- |
| 有效 SUCCESS | 清隔离并清零连续失败。恢复后停止本轮探测 | 记录隔离时长、有效通道代际和第一笔恢复业务 |
| 有效 LOC_ACCESS_ERR | 置隔离，按固定间隔复查 | [通道重置策略](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/probe.cpp#L636) 在失败计数为 1 或达到配置间隔的倍数时请求重置。不能仅凭此状态认定物理断链 |
| 有效 ACK_TIMEOUT_ERR | 置隔离，按失败计数指数退避至上限，请求重置 | 记录退避、实际发起时刻和调度超出量。两种错误共用失败计数 |
| 其他原生完成错误 | 此次 verify 结束，保持原隔离状态 | 未隔离时不新增隔离，已隔离时不恢复 |
| post 被拒、导入失败、缺通道 | [按类型重试或结束验证](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/probe.cpp#L88) | 分开统计首次拒绝、被拒重试、达到上限、下次允许时间 |
| 软件等到截止、poll 出错、提交不明、迟到、重复或长度不符 | 不构成有效的隔离或恢复证据，按情况排空或重置通道 | 不能把软件 `reason=deadline` 当成原生 `ACK_TIMEOUT_ERR`。旧 token 只参与旧尝试处理 |

当前已有 `ub_rm_probe event=verify_requested / post / result / state / ignored / unconfirmed / reset_requested` 等事件。建议保留其字段，新增 `verify_id`、调度等待、通道代际、证据是否被当前发布采纳及合并的触发次数。首次故障和隔离状态变化常规输出，重复探测只按结果聚合。

### 6.3 探测成功后仍然不可用

| 独立条件 | 当前代码依据 | 需要补充的事件 |
| --- | --- | --- |
| 本地 Rail 是否可服务 | [fault](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L578) 可禁用 Rail 并排空。符合条件的 [repair](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L719) 重建后增加 generation，进入 awaiting_peer。[confirmLane](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/resources.cpp#L425) 在重新绑定时确认 | `rail_disabled / repair_started / repair_failed / awaiting_peer / peer_confirmed`，记录前后代际与停留时长 |
| 边是否仍有效 | [绑定替换](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/resources.cpp#L549) 将旧边置 retired，旧引用仍可等待回收 | `publication_replaced / stale_completion / old_import_reclaimed`，记录新旧身份、待回收数与最老年龄 |
| 邻接关系是否单独失效 | 启用声明邻接相关策略时，[连续参数错误](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/edge_invalid_tracker.h#L33) 可将本地 Rail 与远端 EID 组合在本次安装内标为无效。真实长度或数据污染错误参与，软件合成长度错误不参与 | `declared_edge_invalid`，记录阈值、连续次数及原生原因。探测恢复不会自动清除此记录 |
| 发送资源是否充足 | [面向目标的 pathState](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/probe.cpp#L431) 可返回 Ready，租用仍可能受空闲量、删除和共享预算限制 | `route_eligible, leaseable, blocked_by, first_business_success_us` 分开记录 |

建议区分四个恢复时间点。探测通过、可被选路、重新获得成员、业务第一次成功。长时间无新请求时标为“路径已具备条件，尚无业务验证”，避免一直告警或过早宣告端到端恢复。

## 7. Jetty 池复用、退休、排空、删除与补池

### 7.1 正常复用与故障分支

[Lane::create](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/resources.cpp#L14) 在槽 0 留下发布给对端的锚点，后续槽存放独占发送成员。池化请求从 `idle.back()` 借出一个成员，正常结算后 [releaseUnused](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L229) 将未退休成员放回末尾。新建替代成员插到开头，优先复用刚归还的成员。低并发下同一 Jetty 反复出现符合后进先出策略。

```mermaid
flowchart TD
    I[空闲发送成员] -->|独占借出| B[在途]
    B -->|正常结算| I
    B -->|失败或超时| R[退休并移出可服务容量]
    R --> E[请求进入 ERROR]
    E --> M[等待匹配的发送方向标记]
    M --> F[排空发送队列并取得安全证明]
    F --> O[确认在途引用已释放]
    O --> X[RESET 与 DELETE]
    X -->|失败| Q[隔离并保留计费]
    Q -->|后续重试| X
    X -->|成功| D[释放旧成员预算]
    R --> W[补池线程检查缺口和预算]
    D --> W
    W -->|有额度| C[创建新成员]
    C -->|成功| I
    C -->|失败| T[退避]
    T --> W
```

图中排空和引用释放是删除前必须满足的条件，先后顺序取决于完成证据。已经收到确定失败完成时，业务可先结算。缺少有效完成时，可能要由 [servicePaths](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/probe.cpp#L409) 先取到安全证明才能结算。另一条补池路径有额外预算即可先行，**成员删除、池容量恢复和边恢复是三条独立时间线**。

### 7.2 排空卡点要能直接看见

[SendSlot](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/resources.cpp#L46) 的常规原生路径先将 Jetty 置 ERROR，识别发送方向、匹配本地 Jetty ID 的 `URMA_CR_WR_FLUSH_ERR_DONE`，再等待 `urma_flush_jetty` 返回 0。独立库还支持调用者提供的 `drained` 证明，若采用需记录来源。不能用 sleep 超时、一次空 Poll 或软件产生的普通完成替代安全证明。

| 建议阶段 | 已有证据与不足 | 建议新增字段 |
| --- | --- | --- |
| `RETIRE` | `ub_rm_retire` 有成员 ID、触发尝试和存量。首次调用 beginFlush 后才输出 | `retire_reason, slot_epoch, outstanding, error_request_us, modify_rc`，原生调用前先发布开始标记 |
| `WAIT_MARKER` | marker 在 [Lane::marker](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/resources.cpp#L81) 内匹配，收到前可能长时间无后续记录 | `marker_expected, marker_seen, wait_us, unmatched_count, last_jfc_poll_age_us` |
| `FLUSH_SQ` | `drainSq()` 将非零结果归并为未完成 | 原始返回值、尝试次数、最后进展，按 SDK 语义区分仍有记录与调用错误。不要每次重试都写日志 |
| `WAIT_RELEASE` | 退休线程跳过 outstanding 非零的成员 | 在途数、最老尝试、是否已结算、最近证据。区分等待自身释放与等待硬件 |
| `RESET / DELETE` | [retireMembers](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/probe.cpp#L124) 有 fenced、quarantined、deleted，首次失败会给出失败步骤 | 分别记录两次调用耗时、返回码、隔离年龄与重试次数。`drain_us` 是观察到该阶段时距退休的时间，不能代表硬件独占耗时 |
| `CLOSE` | [Device::close](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L1034) 可能多次返回 EBUSY，之后仍要推进探测排空 | `busy_reason, creating, deleting, pending_wr, inflight_probe, unreleased_imports, close_attempts, elapsed_ms` |

建议用固定数量的阶段状态记录标明“哪个调用已进入但仍未返回”。观测者读取最近发布的标量快照，不依赖再次取得已经被慢调用占用的 Device 锁。没有结束记录时先排除日志覆盖、停机和采集失败。

### 7.3 为什么补池迟迟未完成

[补池逻辑](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/probe.cpp#L182) 先检查 `serving < desired` 和退避时刻。如果 `serving + retired` 已达到目标，额外成员受单 Rail 的 `refill_extra` 及同一 `device_group` 共享的 `replacement_reserve` 限制。创建失败从补池间隔开始倍增退避，受最大冷却时间限制。

| 指标 | 计算和解释 |
| --- | --- |
| 可服务缺口 | `max(desired - serving, 0)`。`serving` 包含忙碌的健康成员。`idle=0` 可仅表示忙，不能直接算缺口 |
| 本 Rail 超额占用 | `max(serving + retired - desired, 0)`。隔离成员仍计在 retired 内，不能重复相加 |
| 设备组替换占用 | 对同一设备组的各 Rail 超额占用求和，和共享替换上限比较。原生创建尚未结束时另列 creating |
| Device 级压力 | [tryLease](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L180) 汇总各 Lane 的 retired、quarantined，达到 `tombstone_budget` 或 `quarantine_budget` 可影响其他健康 Rail |
| 补池速度 | 分开统计缺口出现至启动创建、原生创建耗时、等待退避、恢复到目标容量的时间 |

建议增加 `ub_rm_refill_blocked` 及恢复事件。拒绝原因至少覆盖 `COOLDOWN / RAIL_EXTRA_LIMIT / GROUP_RESERVE / DRAINING / AWAITING_PEER / CREATE_IN_PROGRESS / CREATE_FAILED`。区分“没有调用 create”和“调用已失败”。

**例子**　同一设备组两个 Rail 的目标各为 6，共享替换额度为 2。Rail A 有 6 个服务成员和 2 个待删除成员，已用完两个额外名额。Rail B 有 5 个服务成员和 1 个待删除成员，仍有 1 个缺口。即使 B 的单 Rail 额外额度充足，也可能无法提前补齐。此时先查 A 或 B 最老的退休成员卡在哪一步。

```text
event=ub_rm_refill_blocked phase=first ctx=3 group=0 rail=B reason=GROUP_RESERVE desired=6 serving=5 retired=1 group_used=2 group_limit=2 oldest_stage=WAIT_MARKER
event=ub_rm_refill_blocked phase=summary ctx=3 group=0 rail=B window_s=30 suppressed=593 create_calls=0 deficit=1
event=ub_rm_refill_blocked phase=recovered ctx=3 group=0 rail=B duration_ms=32125 serving=6 desired=6 reason=CAPACITY_RESTORED
```

### 7.4 健康路径可能受到哪些连带影响

- **同一 Rail**　运行期退休线程在锁外执行销毁，期间标记 `lane.deleting`。[pollLane](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L792) 会跳过这条 Rail，选路和租用也会避开它。记录 `delete_inflight_us`、跳过轮询次数、同 Rail 健康在途数和最长完成等待。
- **其他 Rail**　创建和删除有独立线程，运行期相关原生调用释放 Device 锁。但 [每类工作线程](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/device.cpp#L756) 仍依次处理各 Lane。一次慢删除可能拖延其他 Lane 的删除，进一步占用共享预算。建议记录线程所在 Rail、阶段及其他 Lane 的最老等待时间。
- **共享锁**　首次进入 ERROR、排空检查、探测发包与回收、部分修复操作仍可能在 Device 锁内。优先测量持锁调用和扫描规模。不能把运行期锁外 create/delete 的结论推广到所有原生调用。
- **停机**　[关闭 Context](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/adapter.cpp#L427) 有引用、待完成请求和时间预算约束。[资源释放](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/src/resources.cpp#L100) 仍可能因标记、销毁或目标引用而重试。记录实际等待超过配置的部分，不能以预算已耗尽作为强制释放的依据。

## 8. 日志模块和低开销采集设计

### 8.1 哪些信息常开

| 类型 | 生产默认策略 | 临时诊断 |
| --- | --- | --- |
| 正常发包、借出归还、空轮询 | 只计数，正常完成无逐笔文本 | 按任务采样，保留同一分片的跨层映射 |
| 模式与配置 | 成功安装一次说明关键生效值，配置不生效时一次提示 | 限量展开端口、配对和设备组 |
| 验证、隔离与恢复 | 首次故障、关键状态变化、恢复摘要。多条边同时波动时合并到 Rail 或设备组 | 指定端口或对端查看每次有效探测的有限样例 |
| 高频失败、补池重试、反复 EBUSY | 首次样例、到期汇总、恢复终态 | 显示具体失败分支和原生状态，仍受总预算控制 |
| 资源安全异常 | 矛盾完成、重复结算、旧代被错误采纳、预算账实不符等单独预留证据 | 触发有限现场导出，不改变安全判断 |

**事故合并规则**　以 `context_id + 模块 + scope + 原因 + 资源代际` 维护有界状态。按故障性质选 scope，边故障按边，预算耗尽按组或 Device，创建失败按 Rail。每笔 WR 的 token 只作样例。记录首末时刻、累计次数、受影响请求数、受影响端口数、最长等待、首个原生错误和最近进展。代际改变后结束旧代观察并注明 `superseded`，不能写成原路径已恢复。

| 建议起始预算 | 初值 |
| --- | --- |
| 同一故障 | 首次立即输出，第 5 秒、第 30 秒汇总，持续期间每 60 秒一次。明确恢复时输出终态。短时间抖动合并并记录翻转次数 |
| 普通诊断 | 每进程每秒最多 50 条且不超过 128 KiB，单条不超过 2 KiB。同一类每秒最多 5 条样例 |
| 关键事件 | 独立预留容量，突发时先保留设备级首因、影响面和恢复。超限保留丢弃数，单个对象的首条也受进程总量保护 |
| 正常统计 | 无变化时不逐 Rail 输出。需要周期摘要时每 60 秒按 Context 汇总一次，只列最差 3 项 |
| 按需明细 | 初始采样 0.1%～1%，限定模块、Context、Rail 或对端，持续 1～5 分钟后自动恢复 |

首次异常采用分片状态表原子认领，同一窗口仅一个线程发出首条。定时汇总不依赖下一笔请求。表满后按模块聚合，标记对象数是精确值还是估计值。区分 `suppressed` 主动限频、`dropped` 队列溢出、`overwritten` 内存历史覆盖和 `sampled_out` 未采样。输出链路故障使用独立计数，不向同一满队列递归报警。

### 8.2 保留独立库边界，减少热路径开销

[可靠库](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/README.md#L3) 支持脱离 TENT 使用。建议保持这一层次，避免在可靠库直接引入 glog、HTTP 或上层监控框架。

```mermaid
flowchart LR
    A[业务与维护线程] --> B[分片计数与定长事件]
    B --> C[状态快照]
    B --> D[有界环形记录]
    B --> E[首发与恢复事件队列]
    C --> F[指标与按需查询]
    D --> G[受限现场导出]
    E --> H[锁外聚合和格式化]
    H --> I[现有日志输出]
```

1. **先解耦计数和文本开关。** 将现有 `if (options.fault_log)` 内影响统计的更新拆出。借用现有线程持有的状态，更新故障计数、最近进展和存量。稳定路径避免额外取时钟、堆分配及全局互斥锁。将池统计的全量扫边改为状态迁移时维护计数，低频快照核对。
2. **锁内只采标量。** 复用已有时钟结果，使用内部枚举表示事件和原因。昂贵的 EID 转换、字符串拼接和排序放到锁外。独立库可提供可选的定长记录读取接口，由 TENT 消费。不要在业务锁内调用未知外部回调或阻塞等待日志线程。
3. **保留兼容路径。** 先保留现有 `fault_log` 与两种显式调试开关。新机制默认只处理常驻摘要，显式旧回调与新回调避免重复输出。修改回调执行线程、顺序或生命周期前，先给同步回调的调用方提供明确迁移方式，测试关闭阶段的未消费记录。
4. **公共日志层。** 在 [mooncake_logging.h](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-common/include/mooncake_logging.h#L68) 的基础上增加惰性等级判断、时间窗口限流、独立关键记录容量和按级别的丢弃统计。先检查日志参数有无业务副作用。公共日志模块变更可以与 SubMaster 共用，URMA 事件和恢复条件由可靠设备定义。
5. **保护诊断数据。** 日志默认使用受控的 EID 别名和进程内数值 ID，原始 EID 只在授权排障窗口启用。去除任务地址，禁止记录内存地址、访问密钥、凭据、完整内存段描述符和用户数据。关联用的 WR token 与 URMA 访问凭据须严格区分。

### 8.3 故障前内存记录

建议每进程初始为记录体分配 4 MiB，按每条 64 字节可存 65,536 条。若实际每秒写入 2,000 条，约能回看 33 秒。索引、序列标记和导出缓存另计。用固定分片分别保留状态变化和采样请求，避免故障风暴覆盖全部控制事件。

| 记录内容 | 用途 |
| --- | --- |
| 时间、局部序号、Context、Rail、代际、事件、原因 | 建立进程内顺序并发现记录缺口 |
| 两个关联标识与若干定长参数 | 按事件字典表示 token 映射、状态前后值、额度或耗时。完整 EID 与版本映射单独保存在有界字典中 |
| 最近活动阶段、进入时间、最后进展 | 慢调用尚未返回时，也能看到它停在哪个阶段 |

写方按分片发布完成的只读块，读方取走后才允许复用。缓冲耗尽时丢弃普通样本并计数，禁止覆盖读取中的普通对象。导出不持有 Adapter 或 Device 锁，不调用 URMA，不阻塞退出。进程崩溃时未导出的内存记录可能丢失。

建议触发条件包括首次矛盾完成、所有可选路径持续不可用、存在在途请求但 Poll 长时间无进展、成员排空或池缺口持续超预算、同一端口频繁隔离。例行瞬时故障不自动导出。起始限额可设每进程 5 分钟一次、每次 16 MiB、最多 5 份、保留 24 小时。正常写满或磁盘故障时保留原因计数和部分导出标志。

### 8.4 指标和即时查询

下表为建议名称，不表示目前已有 Prometheus 端点。优先把统计接入宿主进程现有指标和运维通道。基础存量与失败数常开，阶段分布按需采样。

| 模块 | 建议指标 | 用于定界 |
| --- | --- | --- |
| 选路 | `ub_rm_route_reject_total{reason}`、`ub_rm_deferred_oldest_ms`、`ub_rm_selected_bytes_total` | 版本、可达性、配额压力、路径偏斜 |
| 可靠性 | `ub_rm_attempt_total{outcome}`、`ub_rm_retry_total{layer,reason}`、`ub_rm_unknown_total` | 业务请求、物理尝试和重试分开统计，避免失败率重复计算 |
| 探测 | `ub_rm_probe_total{outcome}`、`ub_rm_probe_schedule_wait_us`、`ub_rm_edges{state}`、`ub_rm_isolation_ms` | 区分调度、在途、软件过期及原生失败 |
| 池化 | `ub_rm_pool_members{state}`、`ub_rm_retired_oldest_ms`、`ub_rm_refill_blocked_total{reason}`、`ub_rm_capacity_deficit_ms` | 观测缺口、隔离存量和替换预算 |
| 调度 | `ub_rm_poll_gap_us`、`ub_rm_lock_wait_us{lock}`、`ub_rm_provider_call_us{op}`、`ub_rm_quiesce_us` | 区分硬件调用、软件串行、调度停顿 |
| 采集 | `ub_rm_diag_loss_total{reason}`、`ub_rm_diag_snapshot_age_ms` | 判断统计是否新鲜和完整 |

指标标签只采用有限枚举，必要时使用安装期有固定上限的 Rail 编号。EID、token、Jetty ID、Trace ID、动态错误字符串均不作时序标签。`serving` 与 `idle` 存在包含关系，展示时禁止直接相加。最近没有任务时停滞指标标记为空闲，未采到数据标为未知。

建议先提供内部只读 `snapshot(summary / rail / edge / pool / inflight / logging)`，返回有限条目和采集时间。宿主如需开放远程查询，使用已有管理面鉴权，限制并发和返回字节，采集或调试操作单独审计。以下示例表示 Rail 可用、边探测已恢复，但本地资源暂不可借用。

```json
{
  "context_id": 3,
  "rail": 2,
  "generation": 8,
  "rail_eligible": true,
  "edge_isolated": false,
  "param_invalid": false,
  "desired": 6,
  "serving": 5,
  "idle": 3,
  "retired": 1,
  "deleting": true,
  "leaseable": false,
  "blocked_by": "DELETE_IN_PROGRESS",
  "stage_age_ms": 82,
  "snapshot_age_ms": 4
}
```

## 9. 现场排障手册

### 9.1 使用现有版本采集

先保存进程版本、安装日志、拓扑、有效配置、时间范围和业务错误样例。在可控复现环境中，按目的选用下列开关。应在进程启动前设置，结束后恢复原配置。高负载生产节点不宜长期开启全量明细。

| 需要回答的问题 | 当前可用操作 | 解释边界 |
| --- | --- | --- |
| 是否发生业务故障、成员退休或探测隔离 | 短时设置 `MC_UB_RM_FAULT_DIAG=1`，确认 INFO 可见及是否已有自定义回调 | 故障前没有开时，无法事后补出历史。开关不受任务采样率保护 |
| 成功请求走了哪些物理 EID | 池化模式设置 `MC_UB_RM_PATH_DIAG=1` 并正常关闭 Context | 样本在关闭后输出。只有前 2048 个成功样本，不能统计故障占比 |
| 延迟主要在哪个阶段 | 例如设置 `MC_TRANSFER_TRACE_MIN_BYTES=1048576` 和 `MC_HIFREQ_LOG_SAMPLE_RATE=0.001`，查看大请求样本 | 门槛只覆盖至少 1 MiB 的任务。采样率影响同进程其他高频诊断，低流量时可能没有样本 |
| 是否同一分片或逻辑绑定 | 必要时短期开启 `MC_UB_SLICE_CHIP_DIAG=1` 并保留任务采样 | 按进程、任务时间、slice 和 token 交叉核对，整理日志前脱敏 |

已有日志可先按下面的方式筛选。先看时间窗口与首个故障，再回看窗口前的准备阶段，不要只截取最后一条超时。

```sh
rg 'UB reliable_dev|UB endpoint bind failed|ub_pre_post|ub_task_trace|ub_poller_stats' run.log
rg 'ub_rm_(fault|probe|retire|drain|refill|pool_stats|path)' run.log
rg 'async log ring overran|ub_task_trace dropped|Cannot establish UB timeout drain fence' run.log
```

### 9.2 故障与性能速查

| 现场表现 | 第一检查点 | 进一步缩小范围 |
| --- | --- | --- |
| 安装后端口数比预期少 | 实际模式、设备过滤、拓扑匹配、能力校验 | 检查被禁用端口及预创建失败步骤，核对节点目标额度 |
| 大量写超时但没有物理 post | `ub_pre_post`、排队年龄、剩余预算 | 查绑定、内存段导入、逻辑深度、JFC 保留量和发送池空闲数 |
| 业务失败却没有隔离 | 故障源、是否允许验证、验证是否发出 | 区分禁用、缺探测区、预算等待、无有效证据、有效成功和原生故障 |
| 已隔离后一直不能恢复 | 最近有效探测结果、下一次允许时间、调度等待 | 查持续原生错误、通道重新创建、旧代完成、软件截止及调度饥饿 |
| 显示 HEALTHY 但没有业务流量 | 发布版本、邻接失效、Rail 重绑定和可借额度 | 检查是否还有可匹配的内存段、其他路径是否优先、是否有新的业务验证 |
| 池满但吞吐不恢复 | 区分 serving 和 idle、检查 deleting | 检查共享退休预算、可用边数、业务 JFC 额度及 Adapter 排队 |
| 大量 retired 且删除数不增 | outstanding、ERROR、marker、flush、RESET、DELETE | 查最老阶段和原生返回值，先区分安全证明缺失与销毁失败 |
| 补池无动作且没有 create_failed | 是否进入 create，Rail 与设备组额度 | 检查退避、预算、线程当时所在的 Rail 和其他成员的删除进度 |
| 单条故障后健康请求 P99 升高 | 同 Rail 与跨 Rail 分开看，比较 Poll 空窗和等锁时间 | 同 Rail 查删除窗口，跨 Rail 查超时扫描、共享锁、维护阻塞和共享额度 |
| 打开诊断后吞吐下降 | 对比两种开关、日志入队等待与 CPU | 查 Device 锁内格式化、逐边遍历、异步队列竞争及关停集中输出 |
| 进程关闭反复返回忙 | 最后一个未结束阶段 | 区分引用未释放、业务未结算、在途探测、创建删除未返回与原生释放失败 |

### 9.3 一个故障如何形成完整证据链

以下时间为模拟值。一次 WRITE 的原生 ACK 超时触发两条并行流程。假设没有证明写入未执行，且后续有新的独立业务请求。

| 相对时间 | 观测 | 可以得出的结论 |
| --- | --- | --- |
| 0 ms | 业务 CQE 为 ACK 超时，成员 41 退休，提交验证 | 此次尝试失败，尚无该边被探测隔离的证据。不能盲目重发该 WRITE |
| 2 ms | 利用备用额度创建成员 53，容量已满 | 池容量恢复，成员 41 可能还未销毁 |
| 4 ms | 对当前目标的有效探测返回 LOC_ACCESS_ERR | 该边进入隔离。同端口其他边要分别判断 |
| 8 ms | 成员 41 收到有效证明，RESET 和 DELETE 成功 | 旧资源已经释放，边仍在隔离 |
| 1010 ms | 旧通道的成功完成被标为 token 不匹配 | 旧成功不能恢复新通道 |
| 1012 ms | 当前通道发出的验证收到有效成功 | 解除该边的探测隔离，继续检查其他选路条件 |
| 1020 ms | 新请求选中该边且业务成功 | 有端到端恢复证据。首次超时 WRITE 的执行结果仍然未知 |

如果仅保留“池已满”和“探测成功”，无法回答原请求是否执行、隔离期间损失多少容量、旧成员有无泄漏。建议事故结束摘要分别列出受影响逻辑请求数、物理失败尝试数、重试成功数、执行未知数、隔离时长、最大容量缺口、最长 Poll 空窗和最后恢复依据。

## 10. 实施计划与验证

### 10.1 建议分两期实施

| 编号 | 改造落点 | 交付内容 | 优先级 | 估算人天 |
| --- | --- | --- | --- | ---: |
| U01 | `tent/selection.cpp`、`tent/install.cpp`、`tent/adapter.cpp` | 安装生效值、历史参数提示、拓扑与发布版本、绑定失败分类 | P1 | 1～2 |
| U02 | `src/fault_diag.h`、`src/internal.h` | 计数与文本开关解耦、统一标识和事件字典、故障合并与预算 | P1 | 3～5 |
| U03 | `workers.cpp`、`tent/adapter.cpp`、`src/device.cpp` | 关联逻辑 token 和原生尝试、准入原因、重试决策与执行确定性 | P1 | 3～5 |
| U04 | `src/probe.cpp`、`src/resources.cpp` | 探测调度、证据采纳、代际、Rail 修复和重新绑定 | P1 | 2～4 |
| U05 | `src/probe.cpp`、`src/resources.cpp`、`src/device.cpp` | 排空各阶段、退休和补池阻塞原因、预算与关停快照 | P1 | 3～5 |
| U06 | `workers.cpp`、Adapter 和 Device | 轮询间隔、锁等待、维护和原生调用耗时、常驻基础指标 | P1 | 2～4 |
| U07 | 可靠库诊断模块与 TENT 消费端 | 定长记录、锁外格式化、现场导出与降级 | P2 | 4～7 |
| U08 | 公共日志层和宿主管理面 | 关键事件预留、按需过滤、受控查询及审计 | P2 | 3～5 |
| U09 | Fake URMA 与硬件测试 | 故障注入、并发验证、日志量和开销对比 | 贯穿两期 | 4～6 |

一期 U01～U06 约 **14～25 人天**，优先解决不开全量日志无法定界的问题。二期 U07～U08 约 **7～12 人天**，重点降低格式化开销和保留故障前历史。含 U09 总计 **25～43 人天**。估算假设复用现有测试框架和宿主监控能力，不含底层功能缺陷修复、硬件环境准备及外部监控平台建设。若公共日志能力先由其他模块完成，可减少重复投入。

### 10.2 可复用的测试与新增断言

下表依据已有测试源码制定，未在本次文档工作中运行。先保留已有字符串匹配和行为断言，再补充默认关闭详细日志时的计数及关联验证。

| 现有测试依据 | 建议新增验证 |
| --- | --- |
| [探测与业务故障日志](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/adapter_test.cpp#L671) | 保留 `source=cqe code=9`、`event=post probe_jetty=`、`from=ISOLATED to=HEALTHY` 等连续文本。验证旧 token 不会关闭新事故 |
| [原生探测](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tests/device_test.cpp#L535)、[恢复节奏](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tests/device_test.cpp#L602) | 注入 ACK 超时、本地访问错误、软件截止、通道不足和迟到完成。核对隔离次数、退避和合并次数 |
| [未知提交与重复完成](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tests/pooled_host_api_test.cpp#L200) | 同一逻辑请求只结算一次，保留接收和执行证据，未知 WRITE 不因诊断改变重试决策 |
| [独立维护线程](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tests/device_test.cpp#L217)、[排空期间替换](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tests/device_test.cpp#L721) | 挂起 create 或 delete，读取现场不需等原生调用返回。区分本 Rail 停顿和跨 Rail 的共享预算影响 |
| [Rail 修复](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tests/device_test.cpp#L747)、[探测停机](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tests/device_test.cpp#L795) | 等待新绑定时不可误报恢复。多次 close 标明阻塞阶段，不能为了导出而释放仍在使用的资源 |
| [冷目标导入](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/adapter_test.cpp#L554)、[部分绑定](https://github.com/HangCong126/Mooncake/blob/4a6fe66d4406984dfe7356e40dc2c15d153a1946/mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tent/adapter_test.cpp#L160) | 部分成功时输出有效与失败候选数，区分导入复用、重新导入和发布过期 |

额外注入持续日志风暴、同一 EID 多代复用、大量对端同时失联、慢日志消费者、磁盘满、诊断开关切换与停机并发。用屏障控制原生调用停留位置，用可控时钟验证聚合周期和退避。使用线程检测工具检查快照发布、槽位复用和销毁竞争。

### 10.3 建议验收线

| 项目 | 初始目标与测量办法 |
| --- | --- |
| 业务正确性 | 同一输入下比较关闭诊断、默认诊断、详细采样三组。WR 接收、重试、隔离、结算、释放条件保持一致，诊断不能新增 provider 操作 |
| 健康运行 | 稳态新增文本平均每进程每秒不超过 1 条，高频收发与空轮询无逐条输出。统计应用日志总字节和单独新增字节 |
| 性能 | 同硬件、端口数、池大小、并发、报文分布及输出端下多轮比较。默认诊断吞吐降幅目标小于 1%，P99 增幅小于 3%，同时报告 CPU、P99.9、锁等待与误差范围 |
| 故障定界 | 输出端健康时，检测到异常后 1 秒内可见首条证据，1 分钟内能区分准入、探测、路径、池化、轮询和关停阶段。尚不能证明的原因保留未知 |
| 故障风暴 | 持续故障下输出速率和内存有界，主动抑制、队列覆盖可核对。验证受影响 Rail 与健康 Rail 的成功率及尾延迟，记录恢复时长 |
| 恢复与安全 | 旧代成功不得被计为新代恢复，空闲期不会凭无报错误判恢复。导出失败和日志关闭不影响关停与安全证明 |

建议先验收三个场景。第一，业务超时与有效探测隔离可以清晰区分。第二，Jetty 缺口能定位到具体排空步骤或哪项额度。第三，单条路径异常拖慢其他请求时，可以按时间线区分设备等待、锁竞争和轮询停顿。三者通过后，再扩展远程查询和更细粒度采样。
