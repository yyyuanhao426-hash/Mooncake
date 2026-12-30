# Store UB 全口故障隔离设计（心跳上报端口状态 + 主 CVM 集中判定）

- 状态：设计稿 v1.0（2026-12-26），待评审
- 代码基线：`Mooncake` `reliable/store_event` @ `105e4e37`（store 隔离机制已实现）
- 哨兵基线：`reliable_dev_p1` @ `abdecb7e`（`UbPortWatcher` 已实现并真机验证，
  不在当前分支，需移植，见 §11 S1）
- 前置文档：`store-ub-link-watch-design.md`（哨兵设计）、`log.md`（真机验证，
  2026-12-24，固件 6.0.23.17）、`submaster高可用方案_v3.md` §9.1
- 范围：store client（上报）+ 主 CVM（判定）+ 各 submaster（执行，零改动复用）

## 0. 需求与目标

**需求**：store 上报 UB 口状态，CVM 分析；某 store 的 UB 口全挂时不再使用它
（隔离对应 vsegment、后续分配避开），恢复后重新启用。**隔离与恢复复用现有
逻辑，UB 口状态只是给现有查岗逻辑多一个判断依据。**

**最终画面（三行）**：

1. store：每 3 秒把全部 UB 口状态写进 etcd（搭现有心跳班车）；
2. 主 CVM：现有 5 秒查岗加一个判断——"租约活着 **且 UB 口没全挂**"才算健康，
   否则隔离；恢复走现有逻辑；
3. submaster：零改动。

**关键决策**：

| # | 决策点 | 结论 |
|---|---|---|
| D1 | 管理网与 UB 数据网 | 独立。UB 全断不影响 lease 续约，必须主动上报 |
| D2 | 上报内容与判定位置 | 每口原始状态（entity/port/state），store 不算结论；聚合与判定全在主 CVM |
| D3 | 上报节奏 | 每心跳周期（~3s）覆盖写；稳态少量持续写换全链路自愈（论证见评审材料 §4） |
| D4 | "全挂"判据 | `up == 0`（真机稳态本就 down=8，不能按 down 数判）；无防抖/冷却 |
| D5 | 恢复语义 | 复用现有恢复逻辑：清 isolated，旧缓存原样回来，与现网租约恢复同语义（§4.4） |

**非目标**：
- 不碰 TENT UB 数据路径。**单根链路故障**（两节点各掉一个口、仍有可用口）
  不触发隔离，流量切换由 TENT 既有探测/故障链处理；本功能只治"单 store 全口
  瘫痪"，不治"两节点之间路断"（后者由 client 报错上报 + TENT 探测兜底，
  v3 §9.1）；
- 不做部分口 down 的隔离（degraded 仅计数观测）；
- 不做恢复时的数据作废/重挂（恢复语义与现网一致，D5）；
- 不改 submaster 侧隔离执行逻辑（已实现，零改动）。

## 1. 事实基线（逐行核实，勿重复考证）

### 1.1 现有隔离机制（当前分支已实现）

| 事实 | 证据 |
|---|---|
| store 注册 lease：`/cvm/<ns>/stores/<te_endpoint>`，value=client UUID，TTL 10s | `client_service.cpp:1527`（`GrantLease(10)` :1540）；`cvm_keys.h:107-115` |
| 租约线程 ~3s 循环 keepalive；失败自动重建 lease + 重注册 | `client_service.cpp:1582-1630` `StoreLeaseThreadMain` |
| 主 CVM 每 5s 查岗：`LeaderTick`（仅 IsLeader）→ `ReconcileStoreLeases`：lease 活且 instance 匹配=live；`isolated != !live` 时写隔离/恢复 | `cvm_controller.cpp:3311-3331`、`:3280-3309` |
| 隔离/恢复事务：任期 CAS + 段 ModRevision CAS；**隔离分支要求注册已消失或换 incarnation（:452-453 注册仍匹配则拒绝）**；恢复分支要求注册存活且 instance 匹配 | `etcd_view_store.cpp:423-480` `SetSegmentIsolation` |
| 各 submaster watch `segments/`：重建排除集 → 分配避开 + 读排除（→miss）+ NoF 卸载；600s 兜底重读 | `master_service.cpp:15704-15783`、`:2226-2237`、`:9376-9386`、`:8852-8891` |
| `SegmentDescriptor.isolated / store_lease_managed / store_instance_id`；旧 JSON 兼容 | `cvm_types.h:97-103` |
| 主 CVM 门控：IsLeader / WriteFence / IsSelfFenced / etcd_unavailable_ | `cvm_controller.cpp:3290-3292`、`:3313` |

### 1.2 etcd 协议事实

| 事实 | 说明 |
|---|---|
| LeaseKeepAlive 不能携带 payload | 协议只含租约编号 → "心跳带状态"实现为同一循环内 keepalive + PutWithLease 两个 RPC（§3.1） |
| PutWithLease 不刷新租约 TTL | 续命只有 keepalive 能干，两个 RPC 缺一不可 |
| 相同 value 的重复 Put 仍产生新 revision | 周期写即使状态不变也累计版本 → 需要 etcd 自动压缩（§6） |
| key 挂 lease 后，lease 过期自动删 key | 健康 key 挂 store lease → 进程死自动清理，无僵尸证据 |

### 1.3 哨兵现状（`reliable_dev_p1` @ `abdecb7e`）

| 事实 | 证据 |
|---|---|
| `UbPortWatcher`：启动快照 + xalarm 1016 订阅 + 3s 对账；down 立即生效、up 需 sysfs 确认；RealClient setup 启动/teardown 停止 | commit `abdecb7e`；`log.md` |
| 接口 `SnapshotRecords()` 返回全端口记录（state ∈ up/down/degraded/unknown + 内部 state_seq），正好是上报需要的原始数据 | `ub_port_watcher.h`（git show） |
| 实测：down 事件 ~0.5s；up 确认 ≤3s；**稳态 16 口 up=8 down=8**；链路两端同步感知（一端 down 对端同 down） | `log.md` §5.1-5.4 |
| 移植：两分支共同祖先 `7166976d`，real_client.cpp ~100 行差异，cherry-pick 冲突可控 | `git merge-base` / `diff --stat` |
| 部署依赖：固件 ≥6.0.23.17 + sysSentry 全链路；缺失降级纯 sysfs，无 UB bus 则 no-op | `log.md` §1/§7 |

### 1.4 关键约束

1. 健康 key 不能放 `stores/<endpoint>/` 子路径：`LoadActiveStoreRegistrations`
   把 `stores/` 下所有 key 当注册解析，会被污染 → 用平级前缀 `store_ub_health/`。
2. 现有隔离事务假设"store 死了"（§1.1 :452-453）：UB 场景 store 活着，
   **必须加一个分支**——这是唯一必须动的旧代码（§4.3）。

## 2. 架构

```
store
├── UbPortWatcher（已实现，移植，不改）→ 端口表（事件 + 3s 对账）
│         │ SnapshotRecords()
│         ▼
├── UbPortReporter（新增①，纯上报，无判定）
│     寄生 StoreLeaseThreadMain（~3s）：keepalive → 快照 → PutWithLease
│         ▼
etcd  store_ub_health/<endpoint>   ← 每口状态，周期覆盖写，挂 store lease
      segments/<id>.isolated       ← 现有判决落点
          │
          ├── 主 CVM（新增②）：ReconcileStoreLeases 加一个判断依据
          └── 各 submaster（零改动）：现有 watch/排除/卸载
```

职责分层：**store 报原始事实，主 CVM 做全部判定，submaster 做执行。**
store 不计算结论、不直接改隔离状态；控制面单写者原则（v3 §3.1）原样保留。

## 3. Store 侧：UbPortReporter（纯上报器）

### 3.1 行为

- 寄生既有 `StoreLeaseThreadMain`（~3s 循环），每轮 keepalive 之后：
  `SnapshotRecords()` → 序列化 → `PutWithLease(健康key, store_lease_id_)`。
  **无新线程、无判定、无重试状态机**（写失败下一周期自愈）。
- 首次注册成功后立即补报一次；lease 重建后下一周期自动用新 lease 重写。
- 上报与 keepalive 同线程 ⇒ 上报器卡死 = lease 过期，存活判定天然统一。
- 无 UB bus / watcher no-op / `MC_UB_HEALTH_REPORT=false` → 不写 key。
- 多 endpoint：一份快照对每个已注册 endpoint 各写一份。
- 任何失败只打日志，不影响 setup / keepalive / 业务。

### 3.2 key 契约

```
key:   /cvm/<ns>/store_ub_health/<te_endpoint>（挂 store 注册 lease）
value: {
  "store_instance_id": "<client uuid>",   // 与 stores/ 注册同源，防张冠李戴
  "report_ts_ms": 1766726400000,
  "ports_generation": 7,                  // 端口变化代际：任一口 state 变化 +1
  "ports_total": 16,
  "ports": [
    {"entity":"00001","port":1,"state":"up"},
    {"entity":"00001","port":4,"state":"down"}, ...
  ]
}
```

**每口仅 3 字段**：`entity+port` 是口的身份证（跨设备口号会重复），`state`
是 CVM 唯一消费的结论。phy/dl 原始位与每口变化次数不上报：state 已含
phy/dl 的全部信息（up=(1,1)、down=(0,*)、degraded=(1,0)），硬件细节与每口
边沿日志留在 store 本地；哨兵端口表内部仍保留这些字段。原则：**etcd 只放
判决与定位所需，诊断细节留在 store 本地**。

**ports_generation 语义**：
- 实现 = 端口状态**总变化次数**（各口内部 `state_seq` 求和——不上报，或哨兵
  内全局计数器，任一口 state 变化即 +1，热插拔新增/删除口也计入）。
  **不得用 `seq_max`**：低 seq 口变化时最大值不动，会漏计。
- 用途：CVM 见代际未变可跳过重复判定；识别乱序/陈旧报告。
- 进程重启归零无碍：`store_instance_id` 已换，CVM 只在同一 instance 内比较。

16 口 ≈ 0.6KB；每周期覆盖写（状态不变也写，自愈的来源，代价见 §6）。

### 3.3 配置

| 环境变量 | 默认 | 说明 |
|---|---|---|
| `MC_UB_HEALTH_REPORT` | `true` | 总开关；依赖 watcher 启用 + etcd ns 非空 |

上报周期 = 既有租约循环（~3s），不单独配置。

## 4. 主 CVM 侧：多一个判断依据

### 4.1 ReconcileStoreLeases 扩展（5s 节奏与全部门控不变）

```
每 5s：descriptors / active（既有）+ health = LoadStoreUbHealth(ns)（新增 1 次 range）
for desc where store_lease_managed:
    lease_live = active[endpoint] == desc.store_instance_id
    按 §4.2 真值表得 ub_state
    want_isolated = !lease_live || ub_state == all_down
    if desc.isolated != want_isolated:
        SetSegmentIsolation(...)   // 现有函数，加 UB 分支（§4.3）
```

### 4.2 判定真值表（全部在 CVM）

| 健康报告输入 | ub_state | 说明 |
|---|---|---|
| `up >= 1` | healthy | 有可用口即健康（degraded 不影响） |
| `up == 0 && down > 0`（degraded 计入 down） | all_down | 全挂，隔离（无防抖） |
| `up == 0 && down == 0`（全 unknown） | ambiguous | **维持现状**：不隔离也不恢复（观测失败≠故障） |
| key 缺失 / instance 不匹配 / 解析失败 | healthy | 缺省安全，退化纯 lease 路径（老版本兼容） |

### 4.3 SetSegmentIsolation：唯一必须动的旧代码

现有隔离分支假设"注册已消失或换 incarnation"（:452-453），UB 场景注册活着
会被拒绝。加一个分支：

- **UB 证据隔离**：注册存活且 instance 匹配 + 健康 key ModRevision CAS
  （读到的报告判为 all_down；防止与下一班心跳竞态）。其余事务条件原样。
- **恢复**：现有条件不动（注册存活 + instance 匹配）。live 的定义已含 UB
  健康，恢复自然要求"口没全挂"。
- descriptor 结构**零改动**；隔离原因（lease_expired / ub_down）只进日志。
- 事务失败 = 证据已变，下轮对账重判（现有纪律）。

### 4.4 恢复语义

**复用现有恢复逻辑 = 旧缓存原样回来。** store 进程没死、段没换，清掉 isolated
后旧数据重新可读。隔离期间对象可能在别的 store 重写过，恢复后理论上可能读到
旧版本——**这与现网租约恢复（活 store 租约闪断后恢复）完全同语义**，系统已经
接受它，本功能不引入新风险。恢复不需要 store 做任何动作，继续上报即可。

恢复判定链：口物理恢复 → 哨兵 sysfs 确认（≤3s，防误复活，哨兵既有纪律）→
下一班心跳报 up≥1（≤3s）→ CVM 查岗判健康（≤5s）→ 现有恢复事务清 isolated →
submaster watch 放出排除集。**活一个口即恢复**，不要求全口修复，无冷却期。

## 5. Submaster 侧：零改动

watch `segments/` → 排除集 → 分配避开 + 读排除 + NoF 卸载 + 600s 兜底，
全部现有逻辑（证据见 §1.1）。判决落点没变，执行侧一行不改。

## 6. etcd 压力与时延

| 项 | 数值 |
|---|---|
| 写 | 每 store 每 3s 一次 ~0.6KB Put：100 store ≈ 33 QPS（etcd 能力上万，<1%；OpLog 才是大头） |
| revision | 状态不变也累计，~290 万/天/100 store → **上线确认 etcd 自动压缩已开**（OpLog 大量写，现网应已配置；真机 24h 验证） |
| 读 | 主 CVM 每 5s +1 次小 range（100 store ≈ 60KB） |
| watch | 不新增 |
| 规模护栏 | >500 store 重估：可改"代际未变跳过 + 每 30s 兜底写"（写压降 ~90%，自愈保留，几行代码）；判定在 CVM，切换不动 store |

**时延**（log.md 实测 + 默认节奏）：

| 阶段 | 耗时 |
|---|---|
| 物理全断 → 哨兵 up==0 | ~0.5s（丢事件 ≤3s 对账兜底） |
| 等下一班心跳 + 主 CVM 对账 + watch 生效 | ≤3s + ≤5s + ~1s |
| **故障 → 隔离** | **典型 ~4-9s，最坏 ~12s（含丢事件）** |
| **恢复**（up 确认 ≤3s + 心跳 ≤3s + 对账 ≤5s + watch ~1s） | **~6-12s** |

隔离/恢复只是翻标志位，闪断代价极低。隔离窗口内读写失败由 client 快速报错 +
业务重试兜底（cache 语义，v3 §9.2）。

## 7. 降级与边界

| 场景 | 行为 |
|---|---|
| 无 UB / TCP 节点 / 开关关闭 | 不写 key，纯 lease 路径 |
| 哨兵降级纯 sysfs | 照常，down 发现 ≤3s |
| 单根链路断（两端各掉一口，仍有 up 口） | 不隔离；流量切换归 TENT 数据路径（§0 非目标） |
| 全 unknown | 维持现状（不隔离不恢复） |
| 单次/连续写失败 | 下一周期自愈；真卡死 → keepalive 同停 → lease 过期走既有路径 |
| store 进程死 / store↔etcd 断 | lease + 健康 key 同过期 → 既有 lease 路径 |
| etcd 全挂 | 方案 A 冻结（既有门控）；恢复后周期上报 + 对账自动收敛 |
| 主 CVM 切换 | 新主首轮 5s 对账收敛（幂等） |
| 老版本 store / 老 descriptor | 缺省健康 / 现有字段，滚动升级兼容 |
| 链路闪断 | 标志位翻转，便宜；如未来成为问题再加限频（现在不做） |

## 8. 时序图

```mermaid
sequenceDiagram
    autonumber
    participant R as store 租约线程
    participant E as etcd
    participant L as 主 CVM
    participant SM as 各 submaster
    Note over R: 哨兵端口表 up==0（事件 ~0.5s）
    R->>E: KeepAliveOnce + Put 健康key（每口明细）
    L->>E: 5s 对账：lease 活 但 up==0 && down>0
    L->>E: Txn(任期CAS+段CAS+健康key CAS)：isolated=true
    E-->>SM: watch：分配避开 + 读排除 + NoF 卸载（现有逻辑）
    Note over R: 口恢复（up≥1，sysfs 确认 ≤3s）
    R->>E: 下一班心跳携带 up≥1
    L->>E: 对账：live → Txn 清 isolated（现有恢复逻辑）
    E-->>SM: watch：旧缓存原样回来，重新可分配/可读
```

## 9. 测试计划

**UT**：上报内容与周期覆盖写；写失败下周期自愈；lease 重建自动新 lease；
Put 失败不影响 keepalive；ports_generation 计数（任一口变化 +1，seq_max
不可用）；CVM 真值表（含全 unknown 维持现状、缺 key 缺省健康）；UB 隔离事务
分支（注册存活 + 健康 key CAS；竞态失败下轮重判）；no-op 降级；老 JSON 兼容。

**ST**（embedded etcd，复用 tests/st/submaster 框架）：端到端隔离（写 all_down
报告 → ≤5s+ε isolated → 分配排除/读排除）；端到端恢复（报告 up≥1 → 清隔离，
旧数据重新可读——现有语义断言）；双证据（lease 死 + 报告健康 → 仍隔离）；
丢一班心跳自愈；换主收敛；老 store 兼容；既有 failover/routing/store_lease 回归。

**真机**（复用 log.md 环境 + dcat_ub 注入）：
V1 全断隔离（~12s 内）；V2 半断不隔离（含单根链路两端各掉一口）；V3 恢复
（清隔离、旧缓存回来）；V4 闪断（标志翻转无异常）；V5 进程死（lease 路径）；
V6 etcd 断（冻结不抖动）；V7 哨兵降级（纯 sysfs 照常）；V8 周期上报 24h
etcd db size 稳定（压缩生效）。

## 10. 风险

| 项 | 对策 |
|---|---|
| 哨兵移植冲突 | S1 独立交付 + 19 UT + health_check 回归 |
| etcd revision 增长 | 上线检查自动压缩（V8）；>500 store 切"代际跳过+兜底写" |
| 恢复后旧缓存可读（可能过期） | 与现网租约恢复同语义（§4.4）；评审请专家追认 |
| 心跳班车 +≤3s 延迟 | 可接受；嫌慢可加"变化立即补写"（判定在 CVM，不动 store） |
| 闪断标志抖动 | 翻标志便宜，先不做限频；成为问题再加 |

## 11. 实施拆分

| 步骤 | 内容 | 粗估 |
|---|---|---|
| S1 | cherry-pick `abdecb7e`，解冲突，跑哨兵回归 | 0.5~1 人日 |
| S2 | store 上报器（寄生租约线程 + key + 开关） | 1~2 人日 |
| S3 | CVM：LoadStoreUbHealth + 真值表 + 事务 UB 分支 | 1~2 人日 |
| S4 | ST + 真机 V1-V8 + 运维手册（含压缩检查） | 2~3 人日 |

合计约 1~1.5 人周。S2+S3 完成即全功能闭环（隔离+恢复）。submaster 零改动。

## 附录：证据索引

- `client_service.cpp`：EnsureStoreRegistration :1527、StoreLeaseThreadMain :1582、
  mount 注册 :6466
- `etcd_helper.cpp`：KeepAliveOnce :464
- `cvm_controller.cpp`：LeaderTick :3311、ReconcileStoreLeases :3280、5s :3327
- `etcd_view_store.cpp`：SetSegmentIsolation :423（隔离拒绝分支 :452-453）、
  LoadActiveStoreRegistrations :400、RegisterStoreWithLease :390
- `cvm_keys.h`：StoreRegistrationPrefix :107；`cvm_types.h`：SegmentDescriptor :62-109
- `master_service.cpp`：StoreIsolationWatchLoop :15704、排除 :2226/:9376、
  读排除 :8852/:8888
- 哨兵：`reliable_dev_p1` @ `abdecb7e`（ub_port_watcher.{h,cpp} 等 14 文件）
- 实测：`log.md`（延迟 §5.4、稳态 §5.1、注入命令 §9）
