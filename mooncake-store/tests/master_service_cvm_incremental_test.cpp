#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <unistd.h>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "cvm/cvm_controller.h"
#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "etcd_helper.h"
#include "ha/kv/etcd_ha_kv_backend.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/oplog/oplog_batch_types.h"
#include "master_service.h"
#include "master_service/master_service_test_peer.h"

namespace mooncake::test {
namespace {

MasterServiceConfig MakeConfig(bool enable_ha = false) {
    return MasterServiceConfig::builder()
        .set_default_kv_lease_ttl(60000)
        .set_enable_ha(enable_ha)
        .build();
}

cvm::CvmController::Config MakeControllerConfig() {
    cvm::CvmController::Config config;
    config.cluster_namespace = "cov-master-cvm";
    config.master_id = "master-cov";
    config.address = "127.0.0.1:5011";
    config.role = cvm::MasterRole::kStandby;
    return config;
}

}  // namespace

TEST(MasterServiceCvmIncrementalTest, CvmLeaseIdRoundTripsWithoutController) {
    MasterService service(MakeConfig());
    EXPECT_EQ(service.cvm_lease_id(), 0u);
    service.SetCvmLeaseId(4242);
    EXPECT_EQ(service.cvm_lease_id(), 4242u);
    service.SetCvmLeaseId(0);
    EXPECT_EQ(service.cvm_lease_id(), 0u);
}

TEST(MasterServiceCvmIncrementalTest, InjectedControllerSuppliesLeaseId) {
    cvm::CvmController controller(MakeControllerConfig());
    MasterService service(MakeConfig());
    service.SetCvmLeaseId(999);
    service.SetCvmController(&controller);
    EXPECT_EQ(service.cvm_lease_id(), controller.GetLeaseId());
    service.SetCvmController(nullptr);
    EXPECT_EQ(service.cvm_lease_id(), 999u);
}

TEST(MasterServiceCvmIncrementalTest, NullControllerUsesFixedPartitionLayout) {
    MasterService service(MakeConfig());
    MasterServiceTestPeer peer(service);
    EXPECT_TRUE(peer.UsesFixedPartitionLayoutForTesting());
    EXPECT_EQ(peer.RoutingPartitionCountForTesting(), cvm::kPartitionCount);
    for (uint16_t unit : {uint16_t(0), uint16_t(1), uint16_t(777),
                          uint16_t(cvm::kPartitionCount - 1)}) {
        EXPECT_EQ(peer.AssignmentIdForTesting(unit), uint32_t(unit));
        const auto units = peer.PartitionsForAssignmentForTesting(unit);
        ASSERT_EQ(units.size(), 1u);
        EXPECT_EQ(units.front(), unit);
    }
}

TEST(MasterServiceCvmIncrementalTest, ControllerWithDefaultLayoutKeepsFixedPaths) {
    cvm::CvmController controller(MakeControllerConfig());
    MasterService service(MakeConfig());
    MasterServiceTestPeer peer(service);
    service.SetCvmController(&controller);
    EXPECT_TRUE(peer.UsesFixedPartitionLayoutForTesting());
    EXPECT_EQ(peer.RoutingPartitionCountForTesting(), cvm::kPartitionCount);
    EXPECT_EQ(peer.AssignmentIdForTesting(13), 13u);
    service.SetCvmController(nullptr);
}

TEST(MasterServiceCvmIncrementalTest, KeyRoutingPartitionIsStableAndInRange) {
    MasterService service(MakeConfig());
    MasterServiceTestPeer peer(service);
    const TenantId tenant = TenantId::Default();
    const uint16_t first = peer.KeyRoutingPartitionForTesting(tenant, "cov-key");
    EXPECT_LT(first, cvm::kPartitionCount);
    EXPECT_EQ(peer.KeyRoutingPartitionForTesting(tenant, "cov-key"), first);
    EXPECT_LT(peer.KeyRoutingPartitionForTesting(tenant, "another-key"),
              cvm::kPartitionCount);
}

TEST(MasterServiceCvmIncrementalTest, OwnedPartitionCountIsZeroBeforeResolution) {
    MasterService service(MakeConfig());
    EXPECT_EQ(service.GetOwnedPartitionCount(), 0u);
    MasterServiceTestPeer peer(service);
    EXPECT_TRUE(peer.OwnsPartitionForTesting(0));  // not ready -> allow all
    EXPECT_TRUE(peer.OwnsPartitionForTesting(cvm::kPartitionCount - 1));
}

TEST(MasterServiceCvmIncrementalTest, ResolveOwnedPartitionsWithoutController) {
    MasterService service(MakeConfig());
    MasterServiceTestPeer peer(service);
    EXPECT_TRUE(peer.ResolveOwnedPartitionsForCvmForTesting().empty());
}

TEST(MasterServiceCvmIncrementalTest, ResolveOwnedPartitionsWithFreshController) {
    cvm::CvmController controller(MakeControllerConfig());
    MasterService service(MakeConfig());
    MasterServiceTestPeer peer(service);
    service.SetCvmController(&controller);
    const auto owned = peer.ResolveOwnedPartitionsForCvmForTesting();
    EXPECT_TRUE(owned.empty());  // no assignments cached yet
    service.SetCvmController(nullptr);
}

TEST(MasterServiceCvmIncrementalTest, ColdAllocationGraceTracksLeaseAndRelease) {
    MasterService service(MakeConfig());
    MasterServiceTestPeer peer(service);
    const auto grace = peer.ColdAllocationGraceForTesting();
    EXPECT_GE(grace.count(), 0);
    MasterService long_lease(MasterServiceConfig::builder()
                                 .set_default_kv_lease_ttl(600000)
                                 .build());
    EXPECT_GE(MasterServiceTestPeer(long_lease).ColdAllocationGraceForTesting(),
              grace);
}

TEST(MasterServiceCvmIncrementalTest, ReclaimColdAllocationsIsSafeWithoutController) {
    MasterService service(MakeConfig());
    MasterServiceTestPeer peer(service);
    peer.ReclaimColdAllocationsForTesting();
    peer.ReclaimColdAllocationsForTesting();
}

TEST(MasterServiceCvmIncrementalTest, ReclaimColdAllocationsIsSafeWithController) {
    cvm::CvmController controller(MakeControllerConfig());
    MasterService service(MakeConfig());
    MasterServiceTestPeer peer(service);
    service.SetCvmController(&controller);
    peer.ReclaimColdAllocationsForTesting();
    service.SetCvmController(nullptr);
}

TEST(MasterServiceCvmIncrementalTest, KickPartitionHeartbeatIsSafeWithoutHeartbeat) {
    MasterService service(MakeConfig());
    MasterServiceTestPeer peer(service);
    peer.KickPartitionHeartbeatForTesting();
    peer.KickPartitionHeartbeatForTesting();
}

TEST(MasterServiceCvmIncrementalTest, HeartbeatLifecycleIsIdempotentWithoutHa) {
    MasterService service(MakeConfig());
    EXPECT_EQ(service.StartPartitionOwnerHeartbeat(), ErrorCode::OK);
    EXPECT_EQ(service.StartPartitionOwnerHeartbeat(), ErrorCode::OK);
    service.StopPartitionOwnerHeartbeat();
    service.StopPartitionOwnerHeartbeat();
}

TEST(MasterServiceCvmIncrementalTest, InterMasterRpcLifecycleIsIdempotentWithoutHa) {
    MasterService service(MakeConfig());
    EXPECT_EQ(service.StartInterMasterRpc(), ErrorCode::OK);
    EXPECT_EQ(service.StartInterMasterRpc(), ErrorCode::OK);
    service.StopInterMasterRpc();
    service.StopInterMasterRpc();
}

TEST(MasterServiceCvmIncrementalTest, PartitionMetadataHelpersReachErrorBranches) {
    MasterService service(MakeConfig());
    MasterServiceTestPeer peer(service);
    // No etcd / no owned partitions: both helpers must return a deterministic
    // error rather than crashing. We only require that they run.
    (void)peer.ExportPartitionMetadataForTesting(0);
    (void)peer.ExportPartitionMetadataForTesting(cvm::kPartitionCount - 1);
    (void)peer.DropPartitionMetadataLocalForTesting(0);
    (void)peer.DropPartitionMetadataLocalForTesting(cvm::kPartitionCount - 1);
}

TEST(MasterServiceCvmIncrementalTest, DiagnosticsAccessorsAreSafeOnFreshService) {
    MasterService service(MakeConfig());
    EXPECT_FALSE(service.IsCvmEtcdUnavailable());
    EXPECT_EQ(service.inter_master_rpc(), nullptr);
    EXPECT_NO_THROW({ (void)service.master_id(); (void)service.cluster_id(); });
    EXPECT_NO_THROW(service.GetVSegmentStatusLogLine());
    EXPECT_NO_THROW(service.GetOwnedPartitionCount());
}

TEST(MasterServiceCvmIncrementalTest, HaEnabledServiceStillStartsSafely) {
    MasterService service(MakeConfig(true));
    // With HA enabled the heartbeat tries to connect etcd. Either outcome is
    // fine; the call must return and never hang or crash.
    (void)service.StartPartitionOwnerHeartbeat();
    (void)service.StartInterMasterRpc();
    service.StopInterMasterRpc();
    service.StopPartitionOwnerHeartbeat();
}

#ifdef STORE_USE_ETCD
namespace {

StandbyObjectEntry HandoffObject(const std::string& key, const UUID& owner) {
    StandbyObjectMetadata metadata;
    metadata.client_id = owner;
    metadata.size = 4096;
    metadata.group_id = "handoff-group";
    metadata.hard_pinned = true;
    metadata.session_id = "handoff-session";
    metadata.object_checksum = uint64_t{431};
    metadata.residency_affinity_id = "handoff-affinity";
    Replica::Descriptor disk;
    disk.id = 1;
    disk.status = ReplicaStatus::COMPLETE;
    disk.descriptor_variant = LocalDiskDescriptor{
        .client_id = owner,
        .object_size = metadata.size,
        .transport_endpoint = "127.0.0.1:5006",
    };
    metadata.replicas.push_back(std::move(disk));
    return {TenantId::Default().value(), key, std::move(metadata)};
}

partition::PartitionRoute HandoffRoute(uint16_t id, std::string owner) {
    partition::PartitionRoute route;
    route.partition_id.partition_id = std::to_string(id);
    route.owner_submaster_id = std::move(owner);
    route.route_epoch = 9;
    route.state = static_cast<int32_t>(partition::PartitionState::kActive);
    return route;
}

}  // namespace

TEST(MasterServiceCvmIncrementalTest, HandoffFencesAckAndDropsOnlyLostPartitions) {
    const TenantId tenant = TenantId::Default();
    const auto owner = generate_uuid();
    const std::string key = "staged-owner-object";
    std::string retained = "retained-owner-object";
    const auto moved = cvm::KeyToPartitionId(tenant, key);
    while (cvm::KeyToPartitionId(tenant, retained) == moved) retained += 'x';
    const auto kept = cvm::KeyToPartitionId(tenant, retained);

    auto source_config = MakeConfig();
    source_config.master_id = "source";
    MasterService source(source_config);
    auto target_config = MakeConfig();
    target_config.master_id = "target";
    MasterService target(target_config);
    MasterServiceTestPeer receiver(target);
    ASSERT_TRUE(MasterServiceTestPeer::MaterializeReplayedStateForTesting(
                    source, {HandoffObject(key, owner),
                             HandoffObject(retained, owner)})
                    .has_value());
    MasterServiceTestPeer::ExpectSlots(source, {moved, kept});
    MasterServiceTestPeer::MarkPartitionsReady(source, {moved, kept});
    MasterServiceTestPeer::ExpectSlots(target, {moved});
    EXPECT_EQ(MasterServiceTestPeer::PartitionStatus(target, moved),
              ErrorCode::PARTITION_MIGRATING);

    const auto gated =
        source.InterMasterExportPartitionBatchGated(moved, moved, "target");
    ASSERT_TRUE(gated.has_value());
    EXPECT_TRUE(gated->empty());
    const auto blocked =
        source.InterMasterAckPartitionRangeImported(moved, moved, "target");
    ASSERT_FALSE(blocked.has_value());
    EXPECT_EQ(blocked.error(), ErrorCode::PARTITION_MIGRATING);
    const auto invalid =
        source.InterMasterExportPartitionBatchGated(8, 7, "target");
    ASSERT_FALSE(invalid.has_value());
    EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);
    const auto invalid_ack =
        source.InterMasterAckPartitionRangeImported(8, 7, "target");
    ASSERT_FALSE(invalid_ack.has_value());
    EXPECT_EQ(invalid_ack.error(), ErrorCode::INVALID_PARAMS);

    MasterServiceTestPeer::ExpectSlots(source, {kept});
    const auto exported =
        source.InterMasterExportPartitionBatchGated(moved, moved, "target");
    ASSERT_TRUE(exported.has_value());
    ASSERT_EQ(exported->size(), 1u);
    const auto& payload = exported->front();
    EXPECT_EQ(payload.partition_id, moved);
    EXPECT_EQ(payload.source_master_id, "source");
    ASSERT_EQ(payload.objects.size(), 1u);
    EXPECT_EQ(payload.objects[0].key, key);
    EXPECT_EQ(payload.objects[0].metadata.object_checksum.value_or(0), 431u);

    const auto retry = source.InterMasterExportPartitionBatch(moved, moved, "target");
    ASSERT_TRUE(retry.has_value());
    ASSERT_EQ(retry->size(), 1u);
    ASSERT_EQ(retry->front().objects.size(), 1u);
    EXPECT_EQ(retry->front().objects[0].key, key);

    EXPECT_EQ(receiver.InstallPartitionExportForTesting(payload, HandoffRoute(moved, "source")),
              ErrorCode::STALE_ROUTE);
    const auto route = HandoffRoute(moved, "target");
    ASSERT_EQ(receiver.InstallPartitionExportForTesting(payload, route), ErrorCode::OK);
    ASSERT_EQ(receiver.InstallPartitionExportForTesting(payload, route), ErrorCode::OK);
    std::vector<ErrorCode> acquired;
    EXPECT_EQ(receiver.AcquirePartitionRangeForTesting(8, 7, acquired),
              ErrorCode::INVALID_PARAMS);
    ASSERT_EQ(receiver.AcquirePartitionRangeForTesting(moved, moved, acquired),
              ErrorCode::OK);
    EXPECT_EQ(acquired, std::vector<ErrorCode>{ErrorCode::OK});
    auto read = target.GetReplicaList(key, tenant);
    ASSERT_TRUE(read.has_value());
    ASSERT_EQ(read->replicas.size(), 1u);
    EXPECT_EQ(read->replicas.front().get_local_disk_descriptor().client_id, owner);
    EXPECT_EQ(read->object_checksum, 431u);

    const auto ack =
        source.InterMasterAckPartitionRangeImported(moved, moved, "target");
    ASSERT_TRUE(ack.has_value());
    EXPECT_TRUE(*ack);
    const auto repeated =
        source.InterMasterAckPartitionRangeImported(moved, moved, "target");
    ASSERT_TRUE(repeated.has_value());
    EXPECT_FALSE(*repeated);
    EXPECT_FALSE(MasterServiceTestPeer::ReadObject(source, {tenant, key}));
    EXPECT_TRUE(source.ProbeKey(retained, tenant).value_or(false));
}

TEST(MasterServiceCvmIncrementalTest, InstallCopiesReplicaKindsAndRejectsForeignKeys) {
    const TenantId tenant = TenantId::Default();
    const std::string key = "handoff-replicas";
    const auto partition_id = cvm::KeyToPartitionId(tenant, key);
    const auto owner = generate_uuid();
    auto config = MakeConfig();
    config.master_id = "target";
    MasterService target(config);
    MasterServiceTestPeer receiver(target);
    const auto route = HandoffRoute(partition_id, "target");

    PartitionMetadataExport payload;
    payload.partition_id = partition_id;
    payload.source_master_id = "source";
    payload.vsegment_partition = vsegment::PartitionVSegmentSnapshot{};
    EXPECT_EQ(receiver.InstallPartitionExportForTesting(payload, route),
              ErrorCode::INVALID_PARAMS);
    payload.vsegment_partition.reset();
    auto entry = HandoffObject(key, owner);
    auto wrong = entry;
    while (cvm::KeyToPartitionId(tenant, wrong.key) == partition_id) {
        wrong.key += 'x';
    }
    payload.objects = {wrong};
    EXPECT_EQ(receiver.InstallPartitionExportForTesting(payload, route),
              ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(MasterServiceTestPeer::ReadObject(target, {tenant, wrong.key}));

    wrong = entry;
    wrong.tenant_id = "invalid tenant";
    payload.objects = {wrong};
    EXPECT_EQ(receiver.InstallPartitionExportForTesting(payload, route),
              ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(MasterServiceTestPeer::ReadObject(target, {tenant, key}));

    const AllocatedBuffer::Descriptor buffer{4096, 0x40000000, "tcp",
                                             "127.0.0.1:5007"};
    const auto append = [&](auto kind, ReplicaStatus state) {
        Replica::Descriptor replica;
        replica.id = entry.metadata.replicas.size() + 1;
        replica.status = state;
        replica.descriptor_variant = std::move(kind);
        entry.metadata.replicas.push_back(std::move(replica));
    };
    append(MemoryDescriptor{.buffer_descriptor = buffer, .locality = {}}, ReplicaStatus::COMPLETE);
    append(NoFDescriptor{buffer}, ReplicaStatus::INITIALIZED);
    append(DiskDescriptor{"handoff/test.bin", 4096}, ReplicaStatus::COMPLETE);
    append(DistributedFSDescriptor{.file_path = "handoff/dfs", .object_size = 4096},
           ReplicaStatus::PROCESSING);
    append(VSegmentDescriptor{.partition_id = std::to_string(partition_id),
                              .vsegment_id = "handoff-vsegment", .length = 4096,
                              .operation_id = "handoff-write"},
           ReplicaStatus::COMPLETE);
    payload.objects = {entry};
    ASSERT_EQ(receiver.InstallPartitionExportForTesting(payload, route), ErrorCode::OK);
    const auto staged = target.InterMasterExportPartitionBatch(
        partition_id, partition_id, "receiver");
    ASSERT_TRUE(staged.has_value());
    ASSERT_EQ(staged->size(), 1u);
    ASSERT_EQ(staged->front().objects.size(), 1u);
    const auto& data = staged->front().objects[0].metadata;
    EXPECT_EQ(data.client_id, owner);
    EXPECT_EQ(data.size, 4096u);
    EXPECT_EQ(data.group_id, "handoff-group");
    EXPECT_EQ(data.session_id.value_or(""), "handoff-session");
    EXPECT_EQ(data.residency_affinity_id.value_or(""), "handoff-affinity");
    ASSERT_EQ(data.replicas.size(), 6u);
    EXPECT_TRUE(data.replicas[0].is_local_disk_replica());
    EXPECT_TRUE(data.replicas[1].is_memory_replica());
    EXPECT_TRUE(data.replicas[2].is_nof_replica());
    EXPECT_EQ(data.replicas[2].status, ReplicaStatus::INITIALIZED);
    EXPECT_TRUE(data.replicas[3].is_disk_replica());
    EXPECT_TRUE(data.replicas[4].is_dfs_replica());
    EXPECT_EQ(data.replicas[4].status, ReplicaStatus::PROCESSING);
    EXPECT_TRUE(data.replicas[5].is_vsegment_replica());
}

class MasterServiceCvmReplayTest : public ::testing::Test {
   protected:
    void SetUp() override {
        const auto* configured = std::getenv("MOONCAKE_TEST_ETCD_ENDPOINTS");
        const std::string endpoints = configured && *configured
                                          ? configured
                                          : "127.0.0.1:2379";
        if (EtcdHelper::ConnectToEtcdStoreClient(endpoints) != ErrorCode::OK) {
            GTEST_SKIP() << "Cannot initialize etcd at " << endpoints;
        }
        const std::string probe = "/mooncake-cvm-replay-coverage-probe";
        std::string raw;
        EtcdRevisionId revision = 0;
        if (EtcdHelper::Get(probe.data(), probe.size(), raw, revision) ==
            ErrorCode::ETCD_OPERATION_ERROR) {
            GTEST_SKIP() << "Cannot reach etcd at " << endpoints;
        }
        cluster_ = "cvm-replay-ut-" + std::to_string(getpid()) + "-" +
                   std::to_string(std::chrono::steady_clock::now()
                                      .time_since_epoch().count());
    }

    void TearDown() override {
        if (cluster_.empty()) return;
        for (const auto& root : {cvm::CvmNamespaceRoot(cluster_),
                                 "/oplog/" + cluster_ + "/"}) {
            const auto end = cvm::PrefixEnd(root);
            EXPECT_EQ(EtcdHelper::DeleteRange(root.data(), root.size(), end.data(),
                                             end.size()), ErrorCode::OK);
        }
    }

    void StoreRaw(const std::string& key, const std::string& value) {
        ASSERT_EQ(EtcdHelper::Put(key.data(), key.size(), value.data(), value.size()),
                  ErrorCode::OK);
    }

    std::string cluster_;
};

TEST_F(MasterServiceCvmReplayTest, StoreIsolationPreservesAHealthyReplacementEndpoint) {
    using namespace std::chrono_literals;
    auto config = MakeConfig(true);
    config.ha_mode = "submaster";
    config.ha_backend_type = "etcd";
    config.cluster_id = cluster_;
    config.master_id = "isolation-observer";
    MasterService service(config);
    MasterServiceTestPeer peer(service);
    const auto store_descriptor = [&](const cvm::SegmentDescriptor& descriptor) {
        std::string raw;
        ASSERT_EQ(cvm::EtcdViewStore::SerializeSegmentDescriptor(descriptor, raw),
                  ErrorCode::OK);
        ASSERT_NO_FATAL_FAILURE(StoreRaw(
            cvm::SegmentNeutralEntityKey(cluster_, descriptor.segment_id), raw));
    };
    const auto await = [](const auto& condition) {
        const auto deadline = std::chrono::steady_clock::now() + 10s;
        do {
            if (condition()) return true;
            std::this_thread::sleep_for(20ms);
        } while (std::chrono::steady_clock::now() < deadline);
        return false;
    };
    const std::string endpoint = "127.0.0.1:5006";
    auto entry = HandoffObject("lease-protected-object", generate_uuid());
    const auto tenant = TenantId::Default();
    ASSERT_TRUE(MasterServiceTestPeer::MaterializeReplayedStateForTesting(
                    service, {entry}).has_value());
    ASSERT_TRUE(service.ProbeKey(entry.key, tenant).value_or(false));

    cvm::SegmentDescriptor expired;
    expired.segment_id = "old-segment";
    expired.segment_name = "old-name";
    expired.te_endpoint = endpoint;
    expired.store_lease_managed = true;
    expired.store_instance_id = "old-store";
    expired.isolated = true;
    ASSERT_NO_FATAL_FAILURE(store_descriptor(expired));
    ASSERT_TRUE(await([&] {
        return peer.IsStoreEndpointIsolatedForTesting(endpoint) &&
               peer.IsStoreEndpointIsolatedForTesting(expired.segment_id) &&
               peer.IsStoreEndpointIsolatedForTesting(expired.segment_name);
    }));
    EXPECT_FALSE(service.ProbeKey(entry.key, tenant).value_or(true));

    auto replacement = expired;
    replacement.segment_id = "new-segment";
    replacement.segment_name = "new-name";
    replacement.store_lease_managed = false;
    replacement.store_instance_id.clear();
    replacement.isolated = false;
    ASSERT_NO_FATAL_FAILURE(store_descriptor(replacement));
    // A legacy descriptor without a confirmed Store lease cannot restore the
    // shared endpoint. Give this update an independently observable marker.
    expired.segment_name = "old-name-after-remount";
    ASSERT_NO_FATAL_FAILURE(store_descriptor(expired));
    ASSERT_TRUE(await([&] {
        return peer.IsStoreEndpointIsolatedForTesting(expired.segment_name);
    }));
    EXPECT_TRUE(peer.IsStoreEndpointIsolatedForTesting(endpoint));

    replacement.store_lease_managed = true;
    replacement.store_instance_id = "replacement-store";
    ASSERT_NO_FATAL_FAILURE(store_descriptor(replacement));
    ASSERT_TRUE(await([&] {
        return !peer.IsStoreEndpointIsolatedForTesting(endpoint) &&
               service.ProbeKey(entry.key, tenant).value_or(false);
    }));
    EXPECT_TRUE(peer.IsStoreEndpointIsolatedForTesting(expired.segment_id));
    EXPECT_FALSE(peer.IsStoreEndpointIsolatedForTesting(expired.segment_name));

    expired.isolated = false;
    ASSERT_NO_FATAL_FAILURE(store_descriptor(expired));
    ASSERT_TRUE(await([&] {
        return !peer.IsStoreEndpointIsolatedForTesting(expired.segment_id);
    }));
}

TEST_F(MasterServiceCvmReplayTest, RecoveryPublishesOnlyObjectsInItsCurrentEpoch) {
    const TenantId tenant = TenantId::Default();
    const std::string key = "recover-owned-key";
    std::string other_key = "recover-other-key";
    const auto partition = cvm::KeyToPartitionId(tenant, key);
    while (cvm::KeyToPartitionId(tenant, other_key) == partition) {
        other_key += 'x';
    }
    std::string raw;
    auto config = MakeControllerConfig();
    config.cluster_namespace = cluster_;
    config.sync_interval = std::chrono::milliseconds(50);
    cvm::PartitionAssign assignment;
    assignment.partition_id = partition;
    assignment.primary_id = config.master_id;
    assignment.epoch = 5;
    ASSERT_EQ(cvm::EtcdViewStore::SerializePartitionAssign(assignment, raw, true),
              ErrorCode::OK);
    ASSERT_NO_FATAL_FAILURE(StoreRaw(cvm::AssignmentKey(cluster_, partition), raw));
    ASSERT_NO_FATAL_FAILURE(StoreRaw(
        cvm::PartitionOpLogFenceKey(cluster_, partition),
        cvm::PartitionOpLogFenceValue(assignment.primary_id, assignment.epoch)));
    cvm::CvmController controller(config);
    ASSERT_EQ(controller.Start(), ErrorCode::OK);

    auto service_config = MakeConfig();
    service_config.master_id = config.master_id;
    service_config.cluster_id = cluster_;
    MasterService service(service_config);
    const std::vector<cvm::SegmentDescriptor> descriptors;
    EXPECT_EQ(service.MaterializeCvmPartition(partition, 5, {}, {}, &descriptors),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    service.SetCvmController(&controller);
    EXPECT_EQ(service.MaterializeCvmPartition(partition, 4, {}, {}, &descriptors),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(service.MaterializeCvmPartition(partition, 5, {},
                  {vsegment::PartitionVSegmentSnapshot{.partition_id = "wrong"}},
                  &descriptors), ErrorCode::DESERIALIZE_FAIL);

    const auto owner = generate_uuid();
    StandbyObjectMetadata metadata;
    metadata.client_id = owner;
    metadata.size = 1024;
    Replica::Descriptor replica;
    replica.id = 1;
    replica.status = ReplicaStatus::COMPLETE;
    LocalDiskDescriptor disk;
    disk.client_id = owner;
    disk.object_size = metadata.size;
    disk.transport_endpoint = "127.0.0.1:5006";
    replica.descriptor_variant = disk;
    metadata.replicas.push_back(replica);
    const auto recover = [&](const std::vector<StandbyObjectEntry>& objects) {
        return service.MaterializeCvmPartition(partition, 5, objects, {}, &descriptors);
    };
    ASSERT_EQ(recover({{tenant.value(), key, metadata},
                       {tenant.value(), other_key, metadata}}), ErrorCode::OK);
    ASSERT_EQ(recover({}), ErrorCode::OK);

    service.SetCvmController(nullptr);
    const auto owned = service.ExistKey(key, tenant);
    ASSERT_TRUE(owned);
    EXPECT_TRUE(*owned);
    const auto other = service.ExistKey(other_key, tenant);
    ASSERT_TRUE(other);
    EXPECT_FALSE(*other);
}

TEST_F(MasterServiceCvmReplayTest, BootstrapRefusesUnversionedOpLog) {
    const auto prefix = BuildDurablePrefixKey(cluster_, PartitionOpLogSourceId(1));
    ASSERT_NO_FATAL_FAILURE(StoreRaw(prefix, EncodeDurablePrefix({1, 1})));
    auto config = MakeControllerConfig();
    config.cluster_namespace = cluster_;
    cvm::CvmController controller(config);
    EXPECT_EQ(controller.Start(), ErrorCode::INVALID_VERSION);
    EXPECT_EQ(controller.GetLeaseId(), 0);
    EXPECT_FALSE(controller.CanServe());

    cvm::PartitionLayout layout;
    ViewVersionId revision = 0;
    EXPECT_EQ(cvm::EtcdViewStore::LoadClusterMeta(cluster_, layout, revision),
              ErrorCode::ETCD_KEY_NOT_EXIST);
}

class MasterServicePartitionOpLogTest : public MasterServiceCvmReplayTest {
   protected:
    void SetUp() override {
        MasterServiceCvmReplayTest::SetUp();
        if (HasFatalFailure() || IsSkipped()) return;
        auto config = MakeControllerConfig();
        config.cluster_namespace = cluster_;
        config.master_id = kOwner;
        config.registration_lease_ttl_sec = 10;
        config.sync_interval = std::chrono::milliseconds(100);

        ASSERT_NO_FATAL_FAILURE(Assign(kStable, kOwner, kEpoch));
        ASSERT_NO_FATAL_FAILURE(Assign(kSecond, kOwner, kEpoch));
        ASSERT_NO_FATAL_FAILURE(Assign(kForeign, "remote", kEpoch));
        ASSERT_NO_FATAL_FAILURE(Assign(kMigrating, kOwner, kEpoch,
                                       cvm::PartitionState::kMigrating,
                                       "remote"));
        controller_ = std::make_unique<cvm::CvmController>(std::move(config));
        ASSERT_EQ(controller_->Start(), ErrorCode::OK);
        ASSERT_TRUE(controller_->CanServe());

        auto service_config = MakeConfig();
        service_config.master_id = kOwner;
        service_config.cluster_id = cluster_;
        service_ = std::make_unique<MasterService>(service_config);
        service_->SetCvmController(controller_.get());
    }

    void TearDown() override {
        service_.reset();
        controller_.reset();
        MasterServiceCvmReplayTest::TearDown();
    }

    void Assign(uint32_t id, const std::string& owner, uint64_t epoch,
                cvm::PartitionState state = cvm::PartitionState::kStable,
                const std::string& target = {}) {
        cvm::PartitionAssign assignment;
        assignment.partition_id = id;
        assignment.primary_id = owner;
        assignment.epoch = epoch;
        assignment.state = static_cast<int32_t>(state);
        assignment.migrating_to_id = target;
        std::string raw;
        ASSERT_EQ(cvm::EtcdViewStore::SerializePartitionAssign(assignment, raw),
                  ErrorCode::OK);
        ASSERT_NO_FATAL_FAILURE(StoreRaw(cvm::AssignmentKey(cluster_, id), raw));
        ASSERT_NO_FATAL_FAILURE(StoreRaw(
            cvm::PartitionOpLogFenceKey(cluster_, id),
            cvm::PartitionOpLogFenceValue(owner, epoch)));
    }

    OpLogEntry Entry(uint32_t partition, uint64_t epoch = kEpoch,
                     OpType type = OpType::REMOVE) {
        OpLogEntry entry;
        entry.op_type = type;
        entry.object_key = "entry-" + std::to_string(partition);
        entry.cvm_partition_id = partition;
        entry.cvm_owner_epoch = epoch;
        return entry;
    }

    ErrorCode Write(uint64_t local_batch, std::vector<OpLogEntry> entries) {
        OpLogBatchRecord batch;
        batch.batch_id = local_batch;
        batch.entries = std::move(entries);
        return MasterServiceTestPeer(*service_).WritePartitionOpLogBatch(
            batch, backend_);
    }

    void ExpectDurable(const std::string& source, const DurablePrefix& expected) {
        DurablePrefix observed;
        OpLogBatchStorage storage(cluster_, backend_, source);
        ASSERT_EQ(storage.ReadDurablePrefix(observed), ErrorCode::OK);
        EXPECT_EQ(observed, expected);
    }

    uint16_t PartitionWithName(const std::string& key) {
        return cvm::KeyToPartitionId(TenantId::Default(), key);
    }

    static constexpr char kOwner[] = "master-cov";
    static constexpr uint64_t kEpoch = 5;
    static constexpr uint32_t kStable = 0;
    static constexpr uint32_t kSecond = 17;
    static constexpr uint32_t kForeign = 19;
    static constexpr uint32_t kMigrating = 23;
    EtcdHaKvBackend backend_;
    std::unique_ptr<cvm::CvmController> controller_;
    std::unique_ptr<MasterService> service_;
};

TEST_F(MasterServicePartitionOpLogTest,
       PreparationFencesByPartitionEpochAndOperationType) {
    MasterServiceTestPeer peer(*service_);
    auto prepare = [&](OpType type, const std::string& key) {
        OpLogEntry entry;
        entry.op_type = type;
        entry.object_key = key;
        return std::make_pair(peer.PreparePartitionOpLogEntry(entry), entry);
    };
    for (const auto type : {OpType::VSEGMENT_STATE, OpType::VSEGMENT_RESERVE,
                            OpType::VSEGMENT_RELEASE}) {
        SCOPED_TRACE(static_cast<int>(type));
        for (const auto* malformed : {"", "-1", "0x", "00", "1024"}) {
            EXPECT_EQ(prepare(type, malformed).first, ErrorCode::INVALID_PARAMS)
                << malformed;
        }
        auto [error, prepared] = prepare(type, std::to_string(kStable));
        EXPECT_EQ(error, ErrorCode::OK);
        EXPECT_EQ(prepared.cvm_partition_id, kStable);
        EXPECT_EQ(prepared.cvm_owner_epoch, kEpoch);
    }
    EXPECT_EQ(prepare(OpType::VSEGMENT_STATE, std::to_string(kForeign)).first,
              ErrorCode::PARTITION_NOT_OWNED);
    EXPECT_EQ(prepare(OpType::VSEGMENT_STATE, "999").first,
              ErrorCode::PARTITION_NOT_OWNED);
    EXPECT_EQ(prepare(OpType::VSEGMENT_STATE, std::to_string(kMigrating)).first,
              ErrorCode::PARTITION_MIGRATING);

    std::string key;
    for (uint64_t i = 0; i < 16384; ++i) {
        const auto candidate = "owned-oplog-key-" + std::to_string(i);
        if (PartitionWithName(candidate) == kStable) {
            key = candidate;
            break;
        }
    }
    ASSERT_FALSE(key.empty());
    for (const auto type : {OpType::PUT_END, OpType::PUT_REVOKE, OpType::REMOVE,
                            OpType::LEASE_RENEW, OpType::OBJECT_STORAGE_MUTATION}) {
        SCOPED_TRACE(static_cast<int>(type));
        auto [error, prepared] = prepare(type, key);
        EXPECT_EQ(error, ErrorCode::OK);
        EXPECT_EQ(prepared.cvm_partition_id, kStable);
        EXPECT_EQ(prepared.cvm_owner_epoch, kEpoch);
    }
    for (const auto type : {OpType::SEGMENT_MOUNT, OpType::SEGMENT_UNMOUNT,
                            OpType::SEGMENT_UPDATE}) {
        auto [error, prepared] = prepare(type, "allocator-a");
        EXPECT_EQ(error, ErrorCode::OK);
        EXPECT_EQ(prepared.cvm_partition_id, UINT32_MAX);
    }
    EXPECT_EQ(prepare(OpType::WEIGHT_METADATA_UPSERT, "weight").first,
              ErrorCode::NOT_SUPPORTED);

    service_->SetCvmController(nullptr);
    EXPECT_EQ(prepare(OpType::REMOVE, key).first,
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(MasterServicePartitionOpLogTest,
       MixedCommitResequencesEachPartitionAndGlobalAuditStream) {
    const auto stable = PartitionOpLogSourceId(kStable);
    const auto second = PartitionOpLogSourceId(kSecond);
    const std::string global = std::string("global/") + kOwner;
    ASSERT_NO_FATAL_FAILURE(StoreRaw(BuildDurablePrefixKey(cluster_, second),
                                    EncodeDurablePrefix({4, 16})));
    auto first = Entry(kStable);
    first.object_key = "first";
    auto last = Entry(kStable);
    last.object_key = "last";
    const auto audit = Entry(UINT32_MAX, 0, OpType::SEGMENT_UPDATE);
    ASSERT_EQ(Write(11, {first, Entry(kSecond), last, audit}), ErrorCode::OK);
    ExpectDurable(stable, {1, 2});
    ExpectDurable(second, {5, 17});
    ExpectDurable(global, {1, 1});

    std::string raw;
    ASSERT_EQ(backend_.Get(BuildBatchRecordKey(cluster_, 1, stable), raw),
              ErrorCode::OK);
    OpLogBatchRecord batch;
    ASSERT_TRUE(DecodeOpLogBatchRecord(raw, &batch));
    ASSERT_EQ(batch.entries.size(), 2u);
    EXPECT_EQ(batch.entries[0].object_key, "first");
    EXPECT_EQ(batch.entries[0].sequence_id, 1u);
    EXPECT_EQ(batch.entries[1].object_key, "last");
    EXPECT_EQ(batch.entries[1].sequence_id, 2u);

    ASSERT_EQ(Write(12, {Entry(kStable), Entry(kSecond)}), ErrorCode::OK);
    ExpectDurable(stable, {2, 3});
    ExpectDurable(second, {6, 18});
    ExpectDurable(global, {1, 1});
}

TEST_F(MasterServicePartitionOpLogTest,
       StaleFenceKeepsTheMixedBatchAtomicAndAllowsHealthyRetry) {
    const auto stable = PartitionOpLogSourceId(kStable);
    const auto second = PartitionOpLogSourceId(kSecond);
    const auto stale = Entry(kSecond, kEpoch - 1);
    EXPECT_EQ(Write(13, {Entry(kStable), stale}),
              ErrorCode::ETCD_TRANSACTION_FAIL);
    std::string raw;
    EXPECT_EQ(backend_.Get(BuildDurablePrefixKey(cluster_, stable), raw),
              ErrorCode::ETCD_KEY_NOT_EXIST);
    EXPECT_EQ(backend_.Get(BuildDurablePrefixKey(cluster_, second), raw),
              ErrorCode::ETCD_KEY_NOT_EXIST);

    OpLogBatchRecord batch;
    batch.batch_id = 13;
    batch.entries = {Entry(kStable), stale, Entry(UINT32_MAX, 0, OpType::SEGMENT_MOUNT)};
    auto rejected = MasterServiceTestPeer(*service_).FindRejectedOpLogEntries(batch);
    ASSERT_TRUE(rejected);
    ASSERT_EQ(rejected->size(), 1u);
    EXPECT_EQ(rejected->front().index, 1u);
    EXPECT_EQ(rejected->front().error, ErrorCode::STALE_ROUTE);

    EXPECT_EQ(Write(13, {Entry(kStable)}), ErrorCode::OK);
    ExpectDurable(stable, {1, 1});
    EXPECT_EQ(backend_.Get(BuildDurablePrefixKey(cluster_, second), raw),
              ErrorCode::ETCD_KEY_NOT_EXIST);
    EXPECT_EQ(Write(14, {Entry(kStable), Entry(kStable, kEpoch - 1)}),
              ErrorCode::ETCD_TRANSACTION_FAIL);
    ExpectDurable(stable, {1, 1});
}

TEST_F(MasterServicePartitionOpLogTest,
       CorruptDurablePrefixQuarantinesOnlyTheCurrentEpoch) {
    const auto source = PartitionOpLogSourceId(kStable);
    const auto durable = BuildDurablePrefixKey(cluster_, source);
    ASSERT_NO_FATAL_FAILURE(StoreRaw(durable, EncodeDurablePrefix({8, 2})));
    EXPECT_EQ(Write(15, {Entry(kStable)}), ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    ASSERT_NO_FATAL_FAILURE(StoreRaw(durable, EncodeDurablePrefix({2, 8})));
    EXPECT_EQ(Write(16, {Entry(kStable)}), ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);

    OpLogBatchRecord batch;
    batch.entries = {Entry(kSecond), Entry(kStable)};
    auto rejected = MasterServiceTestPeer(*service_).FindRejectedOpLogEntries(batch);
    ASSERT_TRUE(rejected);
    ASSERT_EQ(rejected->size(), 1u);
    EXPECT_EQ(rejected->front().index, 1u);
    EXPECT_EQ(rejected->front().error, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);

    ASSERT_NO_FATAL_FAILURE(Assign(kStable, kOwner, kEpoch + 1));
    ASSERT_EQ(Write(17, {Entry(kStable, kEpoch + 1), Entry(kSecond)}),
              ErrorCode::OK);
    ExpectDurable(source, {3, 9});
    ExpectDurable(PartitionOpLogSourceId(kSecond), {1, 1});
}

TEST_F(MasterServicePartitionOpLogTest,
       RetryRecognizesTheExactRecordAlreadyPersistedForItsOwnBatch) {
    const auto source = PartitionOpLogSourceId(kStable);
    const auto fence = cvm::PartitionOpLogFenceKey(cluster_, kStable);
    const auto durable = BuildDurablePrefixKey(cluster_, source);
    const auto batch_key = BuildBatchRecordKey(cluster_, 1, source);
    ASSERT_NO_FATAL_FAILURE(StoreRaw(
        fence, cvm::PartitionOpLogFenceValue("other", kEpoch)));
    const auto entry = Entry(kStable);
    EXPECT_EQ(Write(18, {entry}), ErrorCode::ETCD_TRANSACTION_FAIL);

    // An immutable record with different content cannot confirm an ambiguous
    // commit. Once the exact bytes are present, retry acknowledges it once.
    OpLogBatchRecord record;
    record.batch_id = 1;
    record.first_seq = 1;
    record.last_seq = 1;
    record.entries = {entry};
    record.entries[0].sequence_id = 1;
    record.entries[0].object_key = "different";
    ASSERT_NO_FATAL_FAILURE(StoreRaw(batch_key, EncodeOpLogBatchRecord(record)));
    EXPECT_EQ(Write(18, {entry}), ErrorCode::ETCD_TRANSACTION_FAIL);

    record.entries[0].object_key = entry.object_key;
    ASSERT_NO_FATAL_FAILURE(StoreRaw(batch_key, EncodeOpLogBatchRecord(record)));
    ASSERT_NO_FATAL_FAILURE(StoreRaw(durable, EncodeDurablePrefix({1, 1})));
    EXPECT_EQ(Write(18, {entry}), ErrorCode::OK);
    ExpectDurable(source, {1, 1});
}
#endif

}  // namespace mooncake::test
