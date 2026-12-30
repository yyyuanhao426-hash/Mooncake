#pragma once

#include <cstdint>
#include <map>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "cvm/cvm_types.h"
#include "cvm/store_ub_health.h"
#include "etcd_helper.h"
#include "partition/vsegment_types.h"
#include "types.h"

namespace mooncake {
namespace cvm {

// Serialization + etcd persistence for CVM metadata, built on EtcdHelper.
//
// Master registration, ring metadata, segment neutral descriptors and
// per-master segment mounts are stored in etcd under the CVM key space (see
// cvm_keys.h). ViewVersionId is the etcd revision returned by reads, so
// consumers can watch from it without gaps.
class EtcdViewStore {
   public:
    // ---- JSON serialization ----
    static ErrorCode SerializeMasterRegistration(const MasterRegistration& reg,
                                                 std::string& out);
    static ErrorCode DeserializeMasterRegistration(const std::string& in,
                                                   MasterRegistration& out);

    static ErrorCode SerializePartitionLayout(const PartitionLayout& meta,
                                              std::string& out);
    static ErrorCode DeserializePartitionLayout(const std::string& in,
                                                PartitionLayout& out,
                                                bool allow_legacy = false);

    // ---- Segment neutral entity (segments/{segment_id}) ----
    static ErrorCode SerializeSegmentDescriptor(const SegmentDescriptor& desc,
                                                std::string& out);
    static ErrorCode DeserializeSegmentDescriptor(const std::string& in,
                                                  SegmentDescriptor& out);
    // Persists the neutral descriptor. `expected_store_mod` > 0 additionally
    // fences the write on stores/<te_endpoint> still being at that ModRevision
    // (C03): a registration that was replaced in place after the caller read it
    // rejects the descriptor transaction instead of binding the segment to a
    // Store incarnation that no longer owns the endpoint.
    static ErrorCode SaveSegmentDescriptor(const std::string& cluster_namespace,
                                           const SegmentDescriptor& desc,
                                           EtcdRevisionId expected_store_mod = 0);
    static ErrorCode DeleteSegmentDescriptor(
        const std::string& cluster_namespace, const std::string& segment_id);
    static ErrorCode LoadAllSegmentDescriptors(
        const std::string& cluster_namespace,
        std::vector<SegmentDescriptor>& out, ViewVersionId& version);
    // Paged variant of LoadAllSegmentDescriptors for the leader's bounded
    // reconcile loop (C50). Reads at most `limit` descriptors whose key sorts
    // at or after `start_key` (empty starts at the beginning of the range) and
    // reports where to resume: `next_key` is the direct successor of the last
    // key returned and `exhausted` is true once the range has no more entries.
    static ErrorCode LoadSegmentDescriptorsPage(
        const std::string& cluster_namespace, const std::string& start_key,
        size_t limit, std::vector<SegmentDescriptor>& out,
        std::string& next_key, bool& exhausted, ViewVersionId& version);
    static ErrorCode RegisterStoreWithLease(
        const std::string& cluster_namespace, const std::string& te_endpoint,
        const std::string& store_id, EtcdLeaseId lease_id);

    // ---- Conditional Store endpoint registration (C02) ----
    // The unconditional RegisterStoreWithLease above lets a late registration
    // from a previous incarnation overwrite the current holder of an endpoint.
    // These three primitives make every registration write conditional.
    //
    // Create-only: binds stores/<endpoint> = store_id to lease_id and fails
    // with ETCD_TRANSACTION_FAIL when the key already exists, so a holder is
    // never overwritten. `mod_revision` receives the revision the key was
    // created at, which seeds the local CAS generation.
    static ErrorCode CreateStoreRegistration(
        const std::string& cluster_namespace, const std::string& te_endpoint,
        const std::string& store_id, EtcdLeaseId lease_id,
        EtcdRevisionId* mod_revision = nullptr);
    // Same-incarnation lease swap: rebinds the key to new_lease_id only while
    // it still holds store_id at expected_mod. A lease replacement that raced
    // another writer of the same incarnation fails with
    // ETCD_TRANSACTION_FAIL instead of double-writing.
    static ErrorCode CasStoreRegistrationLease(
        const std::string& cluster_namespace, const std::string& te_endpoint,
        const std::string& store_id, EtcdRevisionId expected_mod,
        EtcdLeaseId new_lease_id, EtcdRevisionId* new_mod_revision = nullptr);
    // Reads back the registration value and the ModRevision it was read at.
    // ETCD_KEY_NOT_EXIST when the endpoint holds no registration.
    static ErrorCode GetStoreRegistration(const std::string& cluster_namespace,
                                          const std::string& te_endpoint,
                                          std::string& store_id_out,
                                          EtcdRevisionId& mod_revision_out);

    // ---- Exact-key deletion (C33) ----
    // Deletes exactly `key`. Never a prefix range: segment ids are variable
    // length decimal strings, so deleting `.../1-2` as a prefix would also
    // remove `.../1-20` and `.../1-21`.
    static ErrorCode DeleteExactKey(const std::string& key);
    // Deletes exactly `key` only while it is still at expected_mod, so a
    // concurrent recreate of the same key survives a late delete.
    static ErrorCode DeleteExactKeyIfMod(const std::string& key,
                                         EtcdRevisionId expected_mod);
    static ErrorCode LoadActiveStoreRegistrations(
        const std::string& cluster_namespace,
        std::map<std::string, std::string>& out);
    // One range read over store_ub_health/: endpoint -> parsed report plus the
    // etcd ModRevision it was read at. Reports that fail to parse are skipped
    // (the leader then treats that endpoint as unreported).
    static ErrorCode LoadStoreUbHealth(
        const std::string& cluster_namespace,
        std::map<std::string, StoreUbHealthEntry>& out);
    // Flips segments/<id>.isolated under the leader fence.
    //
    // Isolating normally requires the Store registration to be gone or to
    // belong to another incarnation. Pass ub_evidence (the health entry the
    // leader read) to act on a Store that is still registered:
    //   * isolate: the entry must be the all-down report the leader judged, and
    //     the transaction fences on that health key's ModRevision;
    //   * recover: the entry must not be all-down, and the transaction fences
    //     on it the same way.
    // Either way a heartbeat that arrived in the meantime fails the write and
    // the next reconcile round re-judges. See
    // store-ub-health-isolation-design.md §4.3.
    static ErrorCode SetSegmentIsolation(
        const std::string& cluster_namespace, const std::string& segment_id,
        bool isolated, const CvmWriteFence& fence,
        const StoreUbHealthEntry* ub_evidence = nullptr);

    // ---- Per-master segment mount (snapshot/{id}/segments/{seg}) ----
    static ErrorCode SerializeMountEntry(const MountEntry& entry,
                                         std::string& out);
    static ErrorCode DeserializeMountEntry(const std::string& in,
                                           MountEntry& out);
    static ErrorCode SaveMountEntryWithLease(const std::string& cluster_namespace,
                                             const std::string& master_id,
                                             const MountEntry& entry,
                                             EtcdLeaseId lease_id);
    static ErrorCode DeleteMountEntry(const std::string& cluster_namespace,
                                      const std::string& master_id,
                                      const std::string& segment_id);
    // Aggregates every mount record under snapshot/*/segments/, returning
    // (master_id, MountEntry) pairs so consumers can map each mount back to
    // its owning master.
    static ErrorCode LoadAllMountEntries(
        const std::string& cluster_namespace,
        std::vector<std::pair<std::string, MountEntry>>& out,
        ViewVersionId& version);

    // ---- Master registration ----
    static ErrorCode RegisterMaster(
        const std::string& cluster_namespace, const MasterRegistration& reg,
        EtcdLeaseId lease_id, EtcdRevisionId* registration_revision = nullptr);
    static ErrorCode UpdateMasterRole(const std::string& cluster_namespace,
                                      const std::string& master_id,
                                      MasterRole role,
                                      EtcdRevisionId registration_revision);
    static ErrorCode LoadAllMasters(const std::string& cluster_namespace,
                                    std::vector<MasterRegistration>& out,
                                    ViewVersionId& version);

    static std::vector<EtcdHelper::TxnCompare> LeaderCompares(
        const std::string& cluster_namespace, const CvmWriteFence& fence);

    // ---- Cluster ring metadata (cluster_meta) ----
    // Stores the fixed partition layout and decodes older partition-based layouts.
    // to derive the same primary ring locally.
    // Validate the fixed layout at a single etcd revision before joining it.
    static ErrorCode ValidateFixedNamespace(const std::string& cluster_namespace);

    static ErrorCode SaveClusterMeta(const std::string& cluster_namespace,
                                     const PartitionLayout& meta,
                                     const CvmWriteFence& fence);
    static ErrorCode EnsureCheckpointHistoryGeneration(
        const std::string& cluster_namespace, const CvmWriteFence& fence);
    static ErrorCode LoadClusterMeta(const std::string& cluster_namespace,
                                     PartitionLayout& out,
                                     ViewVersionId& version);

    // ---- Partition assignments（partitions，§16.14.4-5，P2）----
    // 无 lease 的持久归属状态；liveness 唯一权威在 masters/{id} 的 lease。
    static ErrorCode SerializePartitionAssign(const PartitionAssign& assign,
                                              std::string& out,
                                              bool fixed_partitions = true);
    static ErrorCode DeserializePartitionAssign(const std::string& in,
                                                PartitionAssign& out,
                                                bool fixed_partitions = true);

    // 初始声明（kKeyNotExists 事务，§16.14.5①）：并发声明同一 partition 仅一个
    // 成功；key 已存在返回 ETCD_TRANSACTION_FAIL，调用方读回校验即可。
    static ErrorCode CreatePartitionAssign(const std::string& cluster_namespace,
                                           const PartitionAssign& assign,
                                           const CvmWriteFence& fence);

    // Creates a bounded bootstrap batch before the first route publication.
    static ErrorCode CreatePartitionAssignments(
        const std::string& cluster_namespace,
        const std::vector<PartitionAssign>& assignments,
        const CvmWriteFence& fence);

    // Reads one assignment. version is the key's create revision and
    // out.mod_revision is its last modification revision.
    static ErrorCode LoadPartitionAssign(const std::string& cluster_namespace,
                                         uint32_t partition_id, PartitionAssign& out,
                                         ViewVersionId& version,
                                         bool fixed_partitions = true);

    // 扫描全部 partitions，按 key 排序返回（零填充 key 保证 == partition 升序）。
    // 新集群无任何记录时返回 OK + 空 vector（与 LoadAllMasters 语义一致）。
    static ErrorCode LoadAllPartitionAssigns(
        const std::string& cluster_namespace, std::vector<PartitionAssign>& out,
        ViewVersionId& version, bool fixed_partitions = true);

    // Compare the cached assignment's mod_revision inside the term-fenced
    // transaction. The owner epoch advances on owner changes and cold resets.
    static ErrorCode CASSwitchPartitionOwner(
        const std::string& cluster_namespace, const PartitionAssign& current,
        const std::string& new_primary_id, PartitionState new_state,
        const std::string& migrating_to_id, PartitionAssign& out,
        const std::vector<std::string>* new_standby_ids,
        const CvmWriteFence& fence, const std::string& recovery_source_id = {},
        bool clear_intent = false,
        const std::string* cold_start_cursor = nullptr,
        const std::vector<int64_t>* migration_failures_ms = nullptr,
        std::vector<EtcdHelper::TxnCompare> compares = {});

    struct PartitionRecoveryUpdate {
        // New assignment. mod_revision is the expected revision before the update.
        PartitionAssign assignment;
        std::vector<EtcdHelper::TxnCompare> compares;
    };

    // Four writes per partition plus one route-table write fit in a bounded txn.
    static constexpr size_t kPartitionRecoveryBatchSize = 28;
    // Changes recovery state, OpLog fences and the corresponding route entries
    // in one term-fenced transaction.
    static ErrorCode CASPartitionRecoveryBatch(
        const std::string& cluster_namespace,
        std::span<const PartitionRecoveryUpdate> updates,
        const CvmWriteFence& fence);

    // ---- Partition 路由（§5.2 vsegment 预留接口，仅存 owner + epoch）----
    // 注意：ETCD 只保存路由（owner + epoch），不保存 free extents / 完整 view。
    // 方法体由 vsegment 实现方落地，此处仅冻结方法签名。
    static ErrorCode SerializePartitionRoute(
        const partition::PartitionRoute& route, std::string& out);
    static ErrorCode DeserializePartitionRoute(const std::string& in,
                                               partition::PartitionRoute& out);

    static ErrorCode SavePartitionRoute(const std::string& cluster_namespace,
                                        const partition::PartitionRoute& route);
    static ErrorCode LoadPartitionRoute(const std::string& cluster_namespace,
                                        const std::string& partition_id,
                                        partition::PartitionRoute& out,
                                        ViewVersionId& version);

    // 原子切换 owner：仅当 etcd 中当前 epoch 与 expected 一致时成功，成功后
    // epoch = expected + 1，并把新路由写入 out。失配返回 STALE_ROUTE /
    // STALE_ALLOCATOR_EPOCH（对应 §5.2.9 的 fencing 语义）。
    static ErrorCode CASSwitchPartitionOwner(
        const std::string& cluster_namespace, const std::string& partition_id,
        uint64_t expected_route_epoch, const std::string& new_owner_submaster_id,
        partition::PartitionState new_state,
        const std::string& target_submaster_id, partition::PartitionRoute& out);

    struct RevisionedValue {
        std::string value;
        EtcdRevisionId revision;
    };
    static ErrorCode LoadExactValues(
        std::span<const std::string> keys,
        std::map<std::string, RevisionedValue>& values);

    // ---- Watch ----
    using WatchCallback = void (*)(void*, const char*, size_t, const char*,
                                   size_t, int, int64_t);

    // ---- Master membership watch ----
    // Watches the master registration prefix so member add/remove (e.g. lease
    // expiry) can drive immediate role re-evaluation.
    static ErrorCode WatchMasters(const std::string& cluster_namespace,
                                  ViewVersionId start_revision, void* ctx,
                                  WatchCallback cb);
    static ErrorCode StopWatchMasters(const std::string& cluster_namespace,
                                     int timeout_ms);

    // ---- Partition ownership watch（§16.19.4，P3）----
    // Watches the partitions prefix so owner switches (promotion CAS / reshard
    // state flips) drive immediate local bitmap invalidation (ghost-write
    // fencing, §16.14.6) and router hot refresh (§16.17). Callback keys are
    // "partitions"; use cvm::ParsePartitionAssignmentKey to map
    // back. 与 WatchMasters 同范式：持久 watch，普通事件不注销，仅 broken 时重
    // arm
    // （由 controller 的两层循环承担）。
    static ErrorCode WatchPartitionAssignments(
        const std::string& cluster_namespace, ViewVersionId start_revision,
        void* ctx, WatchCallback cb, bool fixed_partitions = true);
    static ErrorCode StopWatchPartitionAssignments(
        const std::string& cluster_namespace, int timeout_ms,
        bool fixed_partitions = true);

    static ErrorCode SerializeRouteTable(const RouteTable& table,
                                         std::string& out);
    static ErrorCode DeserializeRouteTable(const std::string& in,
                                           RouteTable& out,
                                           bool allow_legacy = false);
    static ErrorCode LoadRouteTable(const std::string& cluster_namespace,
                                    RouteTable& out, std::string& raw);
    static ErrorCode PublishRouteTable(const std::string& cluster_namespace,
                                       const RouteTable& table,
                                       const std::string& expected_raw,
                                       bool expect_absent,
                                       const CvmWriteFence& fence);
    static ErrorCode WatchRouteTable(const std::string& cluster_namespace,
                                     ViewVersionId start_revision, void* ctx,
                                     WatchCallback cb);
    static ErrorCode CancelWatchRouteTable(
        const std::string& cluster_namespace);
    static ErrorCode WaitWatchRouteTableStopped(
        const std::string& cluster_namespace, int timeout_ms);

    static ErrorCode LoadPartitionSnapshotTriggers(
        const std::string& cluster_namespace,
        std::map<uint32_t, PartitionSnapshotTrigger>& out);
    static ErrorCode LoadPartitionSnapshotJobs(
        const std::string& cluster_namespace,
        std::vector<std::pair<PartitionSnapshotJob, std::string>>& jobs,
        bool fixed_partitions = true);
    static ErrorCode UpdatePartitionSnapshotJob(
        const std::string& cluster_namespace, const PartitionSnapshotJob& job,
        const CvmWriteFence& fence, const std::string* remove_value = nullptr);

    static ErrorCode MarkPartitionSnapshotJobFailed(
        const std::string& cluster_namespace, const PartitionSnapshotJob& job,
        const std::string& expected_raw, EtcdRevisionId executor_term);

    static ErrorCode LoadRebalanceControl(const std::string& cluster_namespace,
                                          RebalanceControl& out,
                                          std::string& raw,
                                          bool fixed_partitions = true);
    static ErrorCode CASRebalanceControl(const std::string& cluster_namespace,
                                         const RebalanceControl& next,
                                         const std::string& expected_raw,
                                         bool expect_absent,
                                         const CvmWriteFence* fence = nullptr,
                                         bool fixed_partitions = true);

    // ---- reshard 意图（reshard_intent/{partition_id}，§16.19.1，P4）----
    // 显式迁移意图：kKeyNotExists 事务写入（已存在返回
    // ETCD_TRANSACTION_FAIL——同 partition 并发发起仅一个成立，幂等重试读回即可）。
    static ErrorCode CreateReshardIntent(const std::string& cluster_namespace,
                                         const ReshardIntent& intent,
                                         const CvmWriteFence& fence,
                                         EtcdRevisionId assignment_revision);

    // Delete the exact intent if the leader, assignment and intent still
    // match the observed revisions. Assignment revision zero requires absence.
    static ErrorCode DeleteReshardIntent(const std::string& cluster_namespace,
                                         const ReshardIntent& intent,
                                         EtcdRevisionId assignment_revision,
                                         const CvmWriteFence& fence);

    // 扫描全部 reshard 意图，按 key 排序返回（零填充 == partition 升序）。
    static ErrorCode LoadPartitionOpLogFences(
        const std::string& cluster_namespace,
        std::map<uint32_t, std::string>& out);
    static ErrorCode LoadPartitionReadiness(
        const std::string& cluster_namespace,
        std::map<uint32_t, std::string>& out, bool fixed_partitions = true);
    static ErrorCode LoadAllReshardIntents(const std::string& cluster_namespace,
                                           std::vector<ReshardIntent>& out,
                                           ViewVersionId& version,
                                           bool fixed_partitions = true);
};

}  // namespace cvm
}  // namespace mooncake
