#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <map>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <unistd.h>


#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "etcd_helper.h"
#include "ha/kv/etcd_ha_kv_backend.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_types.h"
#include "ha/oplog/partition_oplog_replica.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/backends/local/local_file_snapshot_object_store.h"
#include "partition/vsegment_types.h"

namespace mooncake::cvm {
namespace {

std::string EtcdEndpoints() {
    const char* value = std::getenv("MC_TEST_ETCD_ENDPOINTS");
    if (value != nullptr && *value != '\0') {
        return value;
    }
    value = std::getenv("MOONCAKE_TEST_ETCD_ENDPOINTS");
    return value && *value ? value : "127.0.0.1:2379";
}

bool PutRaw(const std::string& key, const std::string& value) {
    return EtcdHelper::Put(key.data(), key.size(), value.data(),
                           value.size()) == ErrorCode::OK;
}

void CountWatchEvent(void* ctx, const char*, size_t, const char*, size_t, int,
                     int64_t) {
    auto* counter = static_cast<std::atomic<int>*>(ctx);
    if (counter) counter->fetch_add(1);
}

class EtcdViewStoreWatchCasTest : public ::testing::Test {
   protected:
    void SetUp() override {
#ifdef STORE_USE_ETCD
        if (EtcdHelper::ConnectToEtcdStoreClient(EtcdEndpoints()) !=
            ErrorCode::OK) {
            GTEST_SKIP() << "etcd client init failed at " << EtcdEndpoints();
        }
        const std::string probe_key = "/cov-evs-watch-cas-probe";
        std::string probe;
        EtcdRevisionId revision = 0;
        if (EtcdHelper::Get(probe_key.data(), probe_key.size(), probe,
                            revision) == ErrorCode::ETCD_OPERATION_ERROR) {
            GTEST_SKIP() << "etcd not reachable at " << EtcdEndpoints();
        }
#else
        GTEST_SKIP() << "etcd backend is not enabled in this build";
#endif
        ns_ = "cov-evs-watch-cas-" + std::to_string(getpid());
        ASSERT_NO_FATAL_FAILURE(Seed());
    }

    void TearDown() override {
        if (!snapshot_dir_.empty()) {
            std::error_code error;
            std::filesystem::remove_all(snapshot_dir_, error);
            EXPECT_FALSE(error) << error.message();
        }
        if (ns_.empty()) return;
        EtcdViewStore::StopWatchMasters(ns_, 200);
        EtcdViewStore::StopWatchPartitionAssignments(ns_, 200, false);
        EtcdViewStore::StopWatchPartitionAssignments(ns_, 200, true);
        EtcdViewStore::CancelWatchRouteTable(ns_);
        EtcdViewStore::WaitWatchRouteTableStopped(ns_, 200);
        for (const auto& root : {CvmNamespaceRoot(ns_), "/oplog/" + ns_ + "/"}) {
            const std::string end = PrefixEnd(root);
            EXPECT_EQ(EtcdHelper::DeleteRange(root.data(), root.size(), end.data(),
                                             end.size()), ErrorCode::OK);
        }
    }

    void Seed() {
        PartitionLayout layout;
        std::string raw;
        ASSERT_EQ(EtcdViewStore::SerializePartitionLayout(layout, raw),
                  ErrorCode::OK);
        ASSERT_TRUE(PutRaw(ClusterMetaKey(ns_), raw));

        MasterRegistration reg;
        reg.master_id = "master-a";
        reg.address = "127.0.0.1:5001";
        reg.role = 0;
        reg.registered_at_ms = 1234;
        reg.host_id = "host-1";
        ASSERT_EQ(EtcdViewStore::SerializeMasterRegistration(reg, raw),
                  ErrorCode::OK);
        ASSERT_TRUE(PutRaw(MasterRegistrationKey(ns_, "master-a"), raw));

        const auto member_key = MasterRegistrationKey(ns_, reg.master_id);
        ASSERT_EQ(EtcdHelper::Get(member_key.data(), member_key.size(), raw,
                                  fence_.term), ErrorCode::OK);
        fence_.master_id = "master-a";
        fence_.fixed_partitions = true;
        ASSERT_TRUE(PutRaw(CvmLeaderKey(ns_),
                           CvmLeaderValue("master-a", fence_.term)));
    }

    PartitionAssign MakeAssign(uint32_t id, uint64_t epoch) {
        PartitionAssign assign;
        assign.partition_id = id;
        assign.primary_id = "master-a";
        assign.standby_ids = {"master-b"};
        assign.epoch = epoch;
        return assign;
    }

    ErrorCode SeedRouteTable(PartitionAssign assignment) {
        const auto create =
            EtcdViewStore::CreatePartitionAssign(ns_, assignment, fence_);
        if (create != ErrorCode::OK) return create;
        RouteTable table;
        table.version = 1;
        for (uint32_t id = 0; id < kPartitionCount; ++id) {
            table.entries.push_back(
                {id, assignment.primary_id, "127.0.0.1:5001",
                 assignment.epoch, assignment.state, {}});
        }
        return EtcdViewStore::PublishRouteTable(ns_, table, {}, true, fence_);
    }

    std::string ns_;
    std::filesystem::path snapshot_dir_;
    CvmWriteFence fence_;
    std::atomic<int> assignment_events_{0};
    std::atomic<int> route_events_{0};
};

TEST_F(EtcdViewStoreWatchCasTest, DeserializeHelpersRejectMalformedPayloads) {
    const std::vector<std::string> bad = {"", "not-json", "{", "[]"};
    MasterRegistration reg;
    PartitionLayout layout;
    SegmentDescriptor desc;
    MountEntry mount;
    PartitionAssign assign;
    partition::PartitionRoute route;
    RouteTable table;
    for (const auto& payload : bad) {
        EXPECT_NE(EtcdViewStore::DeserializeMasterRegistration(payload, reg),
                  ErrorCode::OK)
            << payload;
        EXPECT_NE(EtcdViewStore::DeserializePartitionLayout(payload, layout,
                                                            false),
                  ErrorCode::OK)
            << payload;
        EXPECT_NE(EtcdViewStore::DeserializeSegmentDescriptor(payload, desc),
                  ErrorCode::OK)
            << payload;
        EXPECT_NE(EtcdViewStore::DeserializeMountEntry(payload, mount),
                  ErrorCode::OK)
            << payload;
        EXPECT_NE(EtcdViewStore::DeserializePartitionAssign(payload, assign,
                                                            true),
                  ErrorCode::OK)
            << payload;
        EXPECT_NE(EtcdViewStore::DeserializePartitionRoute(payload, route),
                  ErrorCode::OK)
            << payload;
        EXPECT_NE(EtcdViewStore::DeserializeRouteTable(payload, table, false),
                  ErrorCode::OK)
            << payload;
    }
}

TEST_F(EtcdViewStoreWatchCasTest,
       SerializeHelpersValidateLayoutAndRoutePayloads) {
    std::string raw;
    RouteTable invalid;
    invalid.partition_count = 7;
    EXPECT_EQ(EtcdViewStore::SerializeRouteTable(invalid, raw),
              ErrorCode::INVALID_VERSION);

    RouteTable table;
    table.partition_count = kPartitionCount;
    table.entries.push_back({0, "master-a", "127.0.0.1:5001", 1, 0, ""});
    EXPECT_EQ(EtcdViewStore::SerializeRouteTable(table, raw), ErrorCode::OK);
    RouteTable decoded;
    EXPECT_EQ(EtcdViewStore::DeserializeRouteTable(raw, decoded, false),
              ErrorCode::OK);
    EXPECT_EQ(decoded.entries.size(), 1u);

    raw.clear();
    partition::PartitionRoute route;
    route.partition_id.partition_id = "7";
    route.owner_submaster_id = "master-a";
    route.route_epoch = 3;
    EXPECT_EQ(EtcdViewStore::SerializePartitionRoute(route, raw),
              ErrorCode::OK);
    partition::PartitionRoute restored;
    EXPECT_EQ(EtcdViewStore::DeserializePartitionRoute(raw, restored),
              ErrorCode::OK);
    EXPECT_EQ(restored.route_epoch, 3u);
    EXPECT_EQ(restored.partition_id.partition_id, "7");
    EXPECT_EQ(restored.owner_submaster_id, "master-a");
}

TEST_F(EtcdViewStoreWatchCasTest, LeaderComparesCoverOptionalLeaderRevision) {
    auto compares = EtcdViewStore::LeaderCompares(ns_, fence_);
    EXPECT_EQ(compares.size(), 2u);
    CvmWriteFence with_revision = fence_;
    with_revision.leader_revision = 42;
    EXPECT_EQ(EtcdViewStore::LeaderCompares(ns_, with_revision).size(), 3u);
    EXPECT_EQ(EtcdViewStore::LeaderCompares(ns_, with_revision)[2]
                  .expected_revision,
              42);
}

TEST_F(EtcdViewStoreWatchCasTest,
       RegisterMasterUpdateRoleAndLoadAllMastersReachEtcd) {
    EtcdLeaseId lease = 0;
    EXPECT_NO_THROW(EtcdHelper::GrantLease(10, lease));
    MasterRegistration reg;
    reg.master_id = "master-c";
    reg.address = "127.0.0.1:5003";
    reg.role = 1;
    EtcdRevisionId revision = 0;
    EXPECT_NO_THROW(EtcdViewStore::RegisterMaster(ns_, reg, lease, &revision));
    EXPECT_NO_THROW(EtcdViewStore::RegisterMaster(ns_, reg, lease, nullptr));

    std::vector<MasterRegistration> masters;
    ViewVersionId version = 0;
    EXPECT_NO_THROW(EtcdViewStore::LoadAllMasters(ns_, masters, version));
    EXPECT_NO_THROW(EtcdViewStore::UpdateMasterRole(
        ns_, "master-a", MasterRole::kStandby, revision));
    EXPECT_NO_THROW(EtcdViewStore::UpdateMasterRole(
        ns_, "master-a", MasterRole::kPrimary, 999999));
    if (lease != 0) {
        EXPECT_NO_THROW(EtcdHelper::RevokeLease(lease));
    }
}

TEST_F(EtcdViewStoreWatchCasTest,
       ClusterMetaRejectsMismatchedFenceAndAcceptsIdenticalLayout) {
    PartitionLayout layout;
    CvmWriteFence wrong = fence_;
    wrong.fixed_partitions = false;
    EXPECT_EQ(EtcdViewStore::SaveClusterMeta(ns_, layout, wrong),
              ErrorCode::INVALID_VERSION);
    EXPECT_NO_THROW(EtcdViewStore::SaveClusterMeta(ns_, layout, fence_));
    PartitionLayout loaded;
    ViewVersionId version = 0;
    EXPECT_NO_THROW(EtcdViewStore::LoadClusterMeta(ns_, loaded, version));
}

TEST_F(EtcdViewStoreWatchCasTest,
       CreatePartitionAssignCoversValidationAndFencedTxn) {
    PartitionAssign invalid = MakeAssign(1, 0);
    EXPECT_EQ(EtcdViewStore::CreatePartitionAssign(ns_, invalid, fence_),
              ErrorCode::INVALID_PARAMS);
    invalid = MakeAssign(1, 1);
    invalid.primary_id.clear();
    EXPECT_EQ(EtcdViewStore::CreatePartitionAssign(ns_, invalid, fence_),
              ErrorCode::INVALID_PARAMS);

    EXPECT_NO_THROW(EtcdViewStore::CreatePartitionAssign(
        ns_, MakeAssign(2, 1), fence_));
    EXPECT_NO_THROW(EtcdViewStore::CreatePartitionAssign(
        ns_, MakeAssign(2, 1), fence_));

    PartitionAssign loaded;
    ViewVersionId version = 0;
    EXPECT_NO_THROW(EtcdViewStore::LoadPartitionAssign(ns_, 2, loaded, version,
                                                        true));
    EXPECT_NO_THROW(EtcdViewStore::LoadPartitionAssign(
        ns_, kPartitionCount, loaded, version, true));
    std::vector<PartitionAssign> all;
    EXPECT_NO_THROW(EtcdViewStore::LoadAllPartitionAssigns(ns_, all, version,
                                                           true));
    EXPECT_NO_THROW(EtcdViewStore::LoadAllPartitionAssigns(ns_, all, version,
                                                           false));
}

TEST_F(EtcdViewStoreWatchCasTest,
       CreatePartitionAssignmentsCoversValidationAndBatch) {
    CvmWriteFence legacy = fence_;
    legacy.fixed_partitions = false;
    std::vector<PartitionAssign> batch{MakeAssign(3, 1), MakeAssign(4, 1)};
    EXPECT_EQ(EtcdViewStore::CreatePartitionAssignments(ns_, batch, legacy),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(EtcdViewStore::CreatePartitionAssignments(ns_, {}, fence_),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(EtcdViewStore::CreatePartitionAssignments(
                  ns_, std::vector<PartitionAssign>(33, MakeAssign(1, 1)),
                  fence_),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(EtcdViewStore::CreatePartitionAssignments(
                  ns_, {MakeAssign(1, 2)}, fence_),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(EtcdViewStore::CreatePartitionAssignments(
                  ns_, {MakeAssign(kPartitionCount, 1)}, fence_),
              ErrorCode::INVALID_PARAMS);
    EXPECT_NO_THROW(EtcdViewStore::CreatePartitionAssignments(ns_, batch,
                                                              fence_));
}

TEST_F(EtcdViewStoreWatchCasTest, ColdSwitchFencesOnDurableCursorAndClearsIntent) {
    ASSERT_EQ(SeedRouteTable(MakeAssign(5, 1)),
              ErrorCode::OK);
    PartitionAssign current;
    ViewVersionId version = 0;
    ASSERT_EQ(EtcdViewStore::LoadPartitionAssign(ns_, 5, current, version, true),
              ErrorCode::OK);

    PartitionAssign out;
    const std::vector<std::string> standbys{"master-c"};
    const std::vector<int64_t> failures{111, 222};
    const auto cursor = EncodeDurablePrefix({3, 9});
    const auto durable_key = BuildDurablePrefixKey(ns_, PartitionOpLogSourceId(5));
    const auto cold_key = BuildPartitionColdStartKey(ns_, 5);
    const auto intent_key = ReshardIntentKey(ns_, 5);
    const auto ready_key = PartitionReadyKey(ns_, 5, true);
    ASSERT_TRUE(PutRaw(durable_key, EncodeDurablePrefix({2, 8})));
    ASSERT_TRUE(PutRaw(intent_key, "intent"));
    ASSERT_TRUE(PutRaw(ready_key, "ready"));

    const auto switch_owner = [&] {
        return EtcdViewStore::CASSwitchPartitionOwner(
            ns_, current, "master-b", PartitionState::kMigrating, "master-c",
            out, &standbys, fence_, "master-a", true, &cursor, &failures);
    };
    EXPECT_EQ(switch_owner(), ErrorCode::STALE_ROUTE);
    const std::vector<std::string> keys{intent_key, ready_key, cold_key};
    std::map<std::string, EtcdViewStore::RevisionedValue> values;
    ASSERT_EQ(EtcdViewStore::LoadExactValues(keys, values), ErrorCode::OK);
    EXPECT_TRUE(values.contains(intent_key));
    EXPECT_TRUE(values.contains(ready_key));
    EXPECT_FALSE(values.contains(cold_key));

    ASSERT_TRUE(PutRaw(durable_key, cursor));
    ASSERT_EQ(switch_owner(), ErrorCode::OK);
    PartitionAssign loaded;
    ASSERT_EQ(EtcdViewStore::LoadPartitionAssign(ns_, 5, loaded, version, true),
              ErrorCode::OK);
    EXPECT_EQ(loaded.primary_id, "master-b");
    EXPECT_EQ(loaded.epoch, 2u);
    EXPECT_EQ(loaded.cold_epoch, loaded.epoch);
    EXPECT_EQ(loaded.standby_ids, standbys);
    EXPECT_EQ(loaded.migration_failures_ms, failures);
    ASSERT_EQ(EtcdViewStore::LoadExactValues(keys, values), ErrorCode::OK);
    ASSERT_EQ(values.size(), 1u);
    EXPECT_EQ(values.at(cold_key).value, cursor);

    EXPECT_EQ(switch_owner(), ErrorCode::STALE_ROUTE);
    current.mod_revision = 0;
    EXPECT_EQ(switch_owner(), ErrorCode::INVALID_PARAMS);
}

TEST_F(EtcdViewStoreWatchCasTest,
       CASPartitionRecoveryBatchCoversValidationAndTxn) {
    EtcdViewStore::PartitionRecoveryUpdate update;
    update.assignment = MakeAssign(6, 1);
    update.assignment.mod_revision = 1;
    std::vector<EtcdViewStore::PartitionRecoveryUpdate> updates{update};

    EXPECT_EQ(EtcdViewStore::CASPartitionRecoveryBatch(ns_, {}, fence_),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(EtcdViewStore::CASPartitionRecoveryBatch(
                  ns_,
                  std::vector<EtcdViewStore::PartitionRecoveryUpdate>(
                      EtcdViewStore::kPartitionRecoveryBatchSize + 1, update),
                  fence_),
              ErrorCode::INVALID_PARAMS);
    auto invalid = update;
    invalid.assignment.primary_id.clear();
    std::vector<EtcdViewStore::PartitionRecoveryUpdate> invalid_batch{invalid};
    EXPECT_EQ(EtcdViewStore::CASPartitionRecoveryBatch(ns_, invalid_batch,
                                                       fence_),
              ErrorCode::INVALID_PARAMS);
    EXPECT_NO_THROW(
        EtcdViewStore::CASPartitionRecoveryBatch(ns_, updates, fence_));
}

TEST_F(EtcdViewStoreWatchCasTest,
       PartitionRouteHelpersCoverSaveLoadCasAndExactValues) {
    partition::PartitionRoute route;
    route.partition_id.partition_id = "7";
    route.owner_submaster_id = "master-a";
    route.route_epoch = 3;
    EXPECT_NO_THROW(EtcdViewStore::SavePartitionRoute(ns_, route));

    partition::PartitionRoute loaded;
    ViewVersionId version = 0;
    EXPECT_NO_THROW(
        EtcdViewStore::LoadPartitionRoute(ns_, "7", loaded, version));
    EXPECT_NO_THROW(
        EtcdViewStore::LoadPartitionRoute(ns_, "missing", loaded, version));

    partition::PartitionRoute switched;
    EXPECT_NO_THROW(EtcdViewStore::CASSwitchPartitionOwner(
        ns_, "7", 3, "master-b", partition::PartitionState::kMigrating,
        "master-c", switched));
    EXPECT_NO_THROW(EtcdViewStore::CASSwitchPartitionOwner(
        ns_, "7", 999, "master-c", partition::PartitionState::kActive, "",
        switched));

    std::vector<std::string> keys{
        ClusterMetaKey(ns_), CvmLeaderKey(ns_),
        PartitionRouteKey(ns_, "7"), PartitionRouteKey(ns_, "missing")};
    std::map<std::string, EtcdViewStore::RevisionedValue> values;
    EXPECT_NO_THROW(EtcdViewStore::LoadExactValues(keys, values));
    EXPECT_NO_THROW(EtcdViewStore::LoadExactValues({}, values));
}

TEST_F(EtcdViewStoreWatchCasTest, WatchMastersCanBeStartedAndStopped) {
    std::atomic<int> events{0};
    EXPECT_NO_THROW(EtcdViewStore::WatchMasters(ns_, 1, &events,
                                                CountWatchEvent));
    MasterRegistration reg;
    reg.master_id = "master-watch";
    reg.address = "127.0.0.1:5099";
    std::string raw;
    if (EtcdViewStore::SerializeMasterRegistration(reg, raw) == ErrorCode::OK) {
        EXPECT_NO_THROW(PutRaw(MasterRegistrationKey(ns_, reg.master_id), raw));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_NO_THROW(EtcdViewStore::StopWatchMasters(ns_, 500));
}

TEST_F(EtcdViewStoreWatchCasTest, WatchesReceiveAssignmentAndRouteUpdates) {
    constexpr auto timeout = std::chrono::seconds(3);
    ASSERT_EQ(EtcdViewStore::WatchPartitionAssignments(
                  ns_, 0, &assignment_events_, CountWatchEvent, true),
              ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::WatchRouteTable(ns_, 0, &route_events_, CountWatchEvent),
              ErrorCode::OK);
    ASSERT_EQ(SeedRouteTable(MakeAssign(7, 1)),
              ErrorCode::OK);

    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while ((assignment_events_.load() == 0 || route_events_.load() == 0) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_GT(assignment_events_.load(), 0);
    EXPECT_GT(route_events_.load(), 0);
    EXPECT_EQ(EtcdViewStore::StopWatchPartitionAssignments(ns_, 1000, true),
              ErrorCode::OK);
    EXPECT_EQ(EtcdViewStore::CancelWatchRouteTable(ns_), ErrorCode::OK);
    EXPECT_EQ(EtcdViewStore::WaitWatchRouteTableStopped(ns_, 1000), ErrorCode::OK);
}

TEST_F(EtcdViewStoreWatchCasTest, SnapshotPublicationRequiresCurrentJobAndAssignment) {
    constexpr uint32_t partition = 9;
    const std::string executor = "master-a";
    ASSERT_EQ(SeedRouteTable(MakeAssign(partition, 1)), ErrorCode::OK);
    PartitionAssign assignment;
    ViewVersionId version = 0;
    ASSERT_EQ(EtcdViewStore::LoadPartitionAssign(ns_, partition, assignment,
                                                 version, true),
              ErrorCode::OK);
    const auto source = PartitionOpLogSourceId(partition);
    const auto cursor = EncodeDurablePrefix({1, 1});
    ASSERT_TRUE(PutRaw(BuildDurablePrefixKey(ns_, source), cursor));
    ASSERT_TRUE(PutRaw(BuildPartitionColdStartKey(ns_, partition), cursor));

    auto directory = (std::filesystem::temp_directory_path() /
                      "mooncake-watch-cas-snapshot-XXXXXX").string();
    ASSERT_NE(mkdtemp(directory.data()), nullptr);
    snapshot_dir_ = directory;
    LocalFileSnapshotObjectStore store(snapshot_dir_.string());
    EtcdHaKvBackend backend;
    PartitionOpLogReplica replica(ns_, partition, backend, &store);
    ASSERT_EQ(replica.Restore(executor), ErrorCode::OK);
    ASSERT_EQ(replica.CatchUp(), ErrorCode::OK);
    ASSERT_TRUE(replica.caught_up());

    PartitionSnapshotJob job;
    job.partition_id = partition;
    job.owner_epoch = assignment.epoch;
    job.executor_id = executor;
    job.leader_id = executor;
    job.leader_term = fence_.term;
    const auto job_key = PartitionSnapshotJobKey(ns_, partition);
    const auto latest_key = ha::BuildBatchOpLogSnapshotLatestKey(ns_, source);
    const auto floor_key =
        ha::BuildBatchOpLogSnapshotCompactionFloorKey(ns_, source);
    const std::string active_job = "assigned-job";
    ASSERT_TRUE(PutRaw(job_key, active_job));

    const auto publish = [&](const PartitionAssign& observed,
                             const std::string& job_value) {
        return replica.PublishSnapshot(observed, executor, job, job_value,
                                       fence_.term, 1, false, {});
    };
    auto stale = assignment;
    --stale.mod_revision;
    EXPECT_EQ(publish(stale, active_job), ErrorCode::ETCD_TRANSACTION_FAIL);
    EXPECT_EQ(publish(assignment, "superseded-job"), ErrorCode::ETCD_TRANSACTION_FAIL);

    const auto root = ha::BuildBatchOpLogSnapshotRoot(ns_, source);
    std::vector<std::string> artifacts;
    ASSERT_TRUE(store.ListObjectsWithPrefix(root + "/", artifacts));
    EXPECT_TRUE(artifacts.empty());
    std::string latest;
    EXPECT_EQ(backend.Get(latest_key, latest), ErrorCode::ETCD_KEY_NOT_EXIST);

    ASSERT_EQ(publish(assignment, active_job), ErrorCode::OK);
    ASSERT_EQ(backend.Get(latest_key, latest), ErrorCode::OK);
    const auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(latest);
    ASSERT_TRUE(descriptor);
    EXPECT_EQ(descriptor->last_included_batch_id, 1u);
    EXPECT_EQ(descriptor->last_included_seq, 1u);
    EXPECT_EQ(descriptor->producer_view_version, assignment.epoch);

    std::string floor;
    EXPECT_EQ(backend.Get(floor_key, floor), ErrorCode::ETCD_KEY_NOT_EXIST);
    ASSERT_TRUE(PutRaw(floor_key, "1"));
    EXPECT_EQ(publish(assignment, active_job), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    std::string unchanged;
    ASSERT_EQ(backend.Get(latest_key, unchanged), ErrorCode::OK);
    EXPECT_EQ(unchanged, latest);
}



TEST_F(EtcdViewStoreWatchCasTest, SnapshotPruningRequiresCurrentStandbyProgress) {
    constexpr uint32_t partition = 11;
    constexpr char executor[] = "master-b";
    constexpr char observer[] = "master-c";
    auto assignment = MakeAssign(partition, 1);
    assignment.standby_ids = {executor, observer, "offline"};
    ASSERT_EQ(SeedRouteTable(assignment), ErrorCode::OK);
    ViewVersionId version = 0;
    ASSERT_EQ(EtcdViewStore::LoadPartitionAssign(ns_, partition, assignment,
                                                version, true),
              ErrorCode::OK);

    const auto source = PartitionOpLogSourceId(partition);
    const auto progress = PartitionStandbyProgressKey(ns_, partition, observer);
    const auto durable = BuildDurablePrefixKey(ns_, source);
    const auto floor = ha::BuildBatchOpLogSnapshotCompactionFloorKey(ns_, source);
    const auto latest = ha::BuildBatchOpLogSnapshotLatestKey(ns_, source);
    const auto fallback = ha::BuildBatchOpLogSnapshotFallbackKey(ns_, source);

    // Publish a progress marker before the member registers. It must not
    // attest to the current member's ability to replay.
    ASSERT_TRUE(PutRaw(progress, "1"));
    for (const auto* id : {executor, observer}) {
        MasterRegistration member;
        member.master_id = id;
        member.address = "127.0.0.1:5002";
        std::string raw;
        ASSERT_EQ(EtcdViewStore::SerializeMasterRegistration(member, raw), ErrorCode::OK);
        ASSERT_TRUE(PutRaw(MasterRegistrationKey(ns_, id), raw));
    }

    const auto executor_key = MasterRegistrationKey(ns_, executor);
    EtcdRevisionId executor_term = 0;
    std::string raw;
    ASSERT_EQ(EtcdHelper::Get(executor_key.data(), executor_key.size(), raw,
                              executor_term), ErrorCode::OK);
    ASSERT_GT(executor_term, 0);

    const auto initial = EncodeDurablePrefix({1, 1});
    ASSERT_TRUE(PutRaw(durable, initial));
    ASSERT_TRUE(PutRaw(BuildPartitionColdStartKey(ns_, partition), initial));

    auto temp = (std::filesystem::temp_directory_path() /
                 "mooncake-prune-cas-XXXXXX").string();
    ASSERT_NE(mkdtemp(temp.data()), nullptr);
    snapshot_dir_ = temp;
    LocalFileSnapshotObjectStore store(snapshot_dir_.string());
    EtcdHaKvBackend backend;
    PartitionOpLogReplica replica(ns_, partition, backend, &store);
    ASSERT_EQ(replica.Restore(executor), ErrorCode::OK);
    ASSERT_EQ(replica.CatchUp(), ErrorCode::OK);

    const PartitionSnapshotJob job{.partition_id = partition,
                                   .owner_epoch = assignment.epoch,
                                   .executor_id = executor,
                                   .leader_id = fence_.master_id,
                                   .leader_term = fence_.term};
    const std::string job_value = "prune-test-job";
    ASSERT_TRUE(PutRaw(PartitionSnapshotJobKey(ns_, partition), job_value));
    const auto publish = [&] {
        return replica.PublishSnapshot(assignment, executor, job, job_value,
                                       executor_term, 1, true, {});
    };
    const auto replay = [&](uint64_t batch_id) {
        OpLogBatchRecord batch;
        batch.batch_id = batch_id;
        batch.first_seq = batch_id;
        batch.last_seq = batch_id;
        OpLogEntry entry;
        entry.op_type = OpType::REMOVE;
        entry.sequence_id = batch_id;
        entry.object_key = "deleted-key-" + std::to_string(batch_id);
        entry.checksum = ComputeOpLogChecksum(entry.payload);
        batch.entries.push_back(std::move(entry));
        ASSERT_TRUE(PutRaw(BuildBatchRecordKey(ns_, batch_id, source),
                           EncodeOpLogBatchRecord(batch)));
        ASSERT_TRUE(PutRaw(durable, EncodeDurablePrefix({batch_id, batch_id})));
        ASSERT_EQ(replica.CatchUp(), ErrorCode::OK);
        EXPECT_EQ(replica.cursor(), (DurablePrefix{batch_id, batch_id}));
    };

    // A valid snapshot can still be published when pruning is ineligible.
    ASSERT_EQ(publish(), ErrorCode::OK);
    EXPECT_EQ(backend.Get(floor, raw), ErrorCode::ETCD_KEY_NOT_EXIST);

    ASSERT_TRUE(PutRaw(progress, "1trailing"));
    ASSERT_NO_FATAL_FAILURE(replay(2));
    ASSERT_EQ(publish(), ErrorCode::OK);
    EXPECT_EQ(backend.Get(floor, raw), ErrorCode::ETCD_KEY_NOT_EXIST);

    ASSERT_TRUE(PutRaw(progress, "1"));
    ASSERT_NO_FATAL_FAILURE(replay(3));
    ASSERT_EQ(publish(), ErrorCode::OK);
    ASSERT_EQ(backend.Get(floor, raw), ErrorCode::OK);
    EXPECT_EQ(raw, "1");

    ASSERT_TRUE(PutRaw(progress, "9"));
    ASSERT_NO_FATAL_FAILURE(replay(4));
    ASSERT_EQ(publish(), ErrorCode::OK);
    ASSERT_EQ(backend.Get(floor, raw), ErrorCode::OK);
    EXPECT_EQ(raw, "3");
    ASSERT_EQ(backend.Get(fallback, raw), ErrorCode::OK);
    const auto previous = ha::DecodeBatchOpLogSnapshotDescriptor(raw);
    ASSERT_TRUE(previous);
    EXPECT_EQ(previous->last_included_batch_id, 3u);
    ASSERT_EQ(backend.Get(latest, raw), ErrorCode::OK);
    const auto current = ha::DecodeBatchOpLogSnapshotDescriptor(raw);
    ASSERT_TRUE(current);
    EXPECT_EQ(current->last_included_batch_id, 4u);
    std::string retained;
    EXPECT_EQ(backend.Get(BuildBatchRecordKey(ns_, 2, source), retained), ErrorCode::OK);
}

class SnapshotPublishAmbiguityBackend : public EtcdHaKvBackend {
   public:
    explicit SnapshotPublishAmbiguityBackend(std::string key)
        : latest_(std::move(key)) {}

    ErrorCode Txn(const KvTxn& txn) override {
        const auto result = EtcdHaKvBackend::Txn(txn);
        if (result == ErrorCode::OK &&
            std::any_of(txn.puts.begin(), txn.puts.end(), [&](const auto& put) {
                return put.key == latest_;
            })) {
            return ErrorCode::ETCD_OPERATION_ERROR;
        }
        return result;
    }

   private:
    std::string latest_;
};

TEST_F(EtcdViewStoreWatchCasTest,
       SnapshotPublicationPreservesArtifactsWhenCommitResultIsAmbiguous) {
    constexpr uint32_t partition = 12;
    const std::string executor = "master-a";
    ASSERT_EQ(SeedRouteTable(MakeAssign(partition, 1)),
              ErrorCode::OK);
    PartitionAssign assignment;
    ViewVersionId version = 0;
    ASSERT_EQ(EtcdViewStore::LoadPartitionAssign(ns_, partition, assignment,
                                                version, true),
              ErrorCode::OK);
    const auto source = PartitionOpLogSourceId(partition);
    const auto cursor = EncodeDurablePrefix({7, 19});
    ASSERT_TRUE(PutRaw(BuildDurablePrefixKey(ns_, source), cursor));
    ASSERT_TRUE(PutRaw(BuildPartitionColdStartKey(ns_, partition), cursor));

    auto temp = (std::filesystem::temp_directory_path() /
                 "mooncake-ambiguous-snapshot-XXXXXX").string();
    ASSERT_NE(mkdtemp(temp.data()), nullptr);
    snapshot_dir_ = temp;
    LocalFileSnapshotObjectStore store(snapshot_dir_.string());
    const auto latest = ha::BuildBatchOpLogSnapshotLatestKey(ns_, source);
    SnapshotPublishAmbiguityBackend backend(latest);
    PartitionOpLogReplica replica(ns_, partition, backend, &store);
    ASSERT_EQ(replica.Restore(executor), ErrorCode::OK);
    ASSERT_EQ(replica.CatchUp(), ErrorCode::OK);

    const PartitionSnapshotJob job{.partition_id = partition,
                                   .owner_epoch = assignment.epoch,
                                   .executor_id = executor,
                                   .leader_id = executor,
                                   .leader_term = fence_.term};
    const std::string job_value = "ambiguous-test-job";
    ASSERT_TRUE(PutRaw(PartitionSnapshotJobKey(ns_, partition), job_value));

    // An explicit zero floor participates in a value comparison.
    ASSERT_TRUE(PutRaw(ha::BuildBatchOpLogSnapshotCompactionFloorKey(ns_, source), "0"));
    EXPECT_EQ(replica.PublishSnapshot(assignment, executor, job, job_value,
                                      fence_.term, 1, false, {}),
              ErrorCode::ETCD_OPERATION_ERROR);
    std::string published;
    ASSERT_EQ(backend.Get(latest, published), ErrorCode::OK);
    const auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(published);
    ASSERT_TRUE(descriptor);
    EXPECT_EQ(descriptor->last_included_batch_id, 7u);
    std::vector<uint8_t> manifest;
    ASSERT_TRUE(store.DownloadBuffer(descriptor->manifest_key, manifest));
    EXPECT_EQ(manifest.size(), descriptor->manifest_size);
}

}  // namespace
}  // namespace mooncake::cvm
