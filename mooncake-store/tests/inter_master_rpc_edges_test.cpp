// Additional in-process coverage for InterMasterRpcClient: the manual member
// table, the derived snapshot endpoints, the background loops' start/stop
// paths and the bounded broadcast-free queue.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "common/network.h"
#include "cvm/inter_master_rpc.h"
#include "ha/oplog/oplog_batch_types.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/backends/local/local_file_snapshot_object_store.h"
#include "ha/snapshot/object/peer_snapshot_object_store.h"
#include "rpc_service.h"

namespace mooncake::cvm {
namespace {

MasterRegistration MakeMember(std::string id, std::string address,
                              uint32_t snapshot_rpc_port = 0,
                              int64_t create_revision = 1) {
    MasterRegistration reg;
    reg.master_id = std::move(id);
    reg.address = std::move(address);
    reg.snapshot_rpc_port = snapshot_rpc_port;
    reg.create_revision = create_revision;
    return reg;
}

TEST(InterMasterRpcEdgesTest, StartWithNamespaceStartsLoopsAndStopJoins) {
    InterMasterRpcClient client(false);
    EXPECT_EQ(client.Start("cov-rpc-ns", "self"), ErrorCode::OK);
    EXPECT_EQ(client.Start("cov-rpc-ns", "self"), ErrorCode::OK);
    // The refresh loop touches etcd once and then waits on the condition
    // variable; Stop wakes it up so this never waits for the 5s interval.
    client.Stop();
    client.Stop();
}

TEST(InterMasterRpcEdgesTest, StopWithoutStartIsSafe) {
    InterMasterRpcClient client(true);
    client.Stop();
}

TEST(InterMasterRpcEdgesTest, UpdateMembersReusesAndRebuildsSnapshotPeers) {
    InterMasterRpcClient client(false);
    const std::vector<MasterRegistration> kMembers = {
        MakeMember("master-a", "127.0.0.1:5001", 6001),
        MakeMember("master-b", "127.0.0.1:5002"),
    };
    // Same endpoints: reuse the existing SnapshotPeerConnection objects.
    for (int i = 0; i < 4; ++i) {
        client.UpdateMembers(kMembers);
        ASSERT_EQ(client.GetMembers().size(), 2u);
    }
    // A changed dedicated port rebuilds one endpoint; dropping the port
    // switches that member back to the business endpoint.
    client.UpdateMembers({MakeMember("master-a", "127.0.0.1:5001", 6002),
                          MakeMember("master-b", "127.0.0.1:5002")});
    client.UpdateMembers({MakeMember("master-a", "127.0.0.1:5001"),
                          MakeMember("master-b", "127.0.0.1:5002")});
    ASSERT_EQ(client.GetMembers().size(), 2u);
    EXPECT_EQ(client.ResolveAddress("master-a"),
              std::optional<std::string>("127.0.0.1:5001"));
}

TEST(InterMasterRpcEdgesTest, SnapshotPortBoundariesDoNotChangeTheMemberTable) {
    InterMasterRpcClient client(false);
    client.UpdateMembers({
        MakeMember("m0", "127.0.0.1:5000", 0),
        MakeMember("m1", "127.0.0.1:5001", 1),
        MakeMember("m65535", "127.0.0.1:5002", 65535),
        MakeMember("m65536", "127.0.0.1:5003", 65536),
        MakeMember("no-colon", "host-only", 1234),
        MakeMember("leading-colon", ":1234", 1234),
    });
    EXPECT_EQ(client.GetMembers().size(), 6u);
    EXPECT_EQ(client.ResolveAddress("no-colon"),
              std::optional<std::string>("host-only"));
    EXPECT_EQ(client.ResolveAddress("leading-colon"),
              std::optional<std::string>(":1234"));
}

TEST(InterMasterRpcEdgesTest, UpdateMembersWithDuplicateIdsKeepsTheLastAddress) {
    InterMasterRpcClient client(false);
    client.UpdateMembers({MakeMember("dup", "127.0.0.1:5001"),
                          MakeMember("dup", "127.0.0.1:5002")});
    const auto members = client.GetMembers();
    ASSERT_EQ(members.size(), 1u);
    EXPECT_EQ(members[0].address, "127.0.0.1:5002");
    EXPECT_EQ(client.ResolveAddress("dup"),
              std::optional<std::string>("127.0.0.1:5002"));
}

TEST(InterMasterRpcEdgesTest, ResolveAddressIsExactAndCaseSensitive) {
    InterMasterRpcClient client(false);
    client.UpdateMembers({MakeMember("Master-A", "127.0.0.1:5001")});
    EXPECT_TRUE(client.ResolveAddress("Master-A").has_value());
    EXPECT_FALSE(client.ResolveAddress("master-a").has_value());
    EXPECT_FALSE(client.ResolveAddress("Master-A ").has_value());
    EXPECT_FALSE(client.ResolveAddress("").has_value());
}

TEST(InterMasterRpcEdgesTest, EmptyUpdateClearsEveryMember) {
    InterMasterRpcClient client(false);
    client.UpdateMembers({MakeMember("a", "127.0.0.1:5001"),
                          MakeMember("b", "127.0.0.1:5002")});
    ASSERT_EQ(client.GetMembers().size(), 2u);
    client.UpdateMembers({});
    EXPECT_TRUE(client.GetMembers().empty());
    EXPECT_FALSE(client.ResolveAddress("a").has_value());
    client.UpdateMembers({MakeMember("a", "127.0.0.1:5011")});
    EXPECT_EQ(client.ResolveAddress("a"),
              std::optional<std::string>("127.0.0.1:5011"));
}

TEST(InterMasterRpcEdgesTest, HandshakeAllSkipsSelfAndReachesLivePeer) {
    const auto ports = getFreeTcpPorts(1);
    ASSERT_EQ(ports.size(), 1u);
    WrappedMasterServiceConfig config;
    config.default_kv_lease_ttl = DEFAULT_DEFAULT_KV_LEASE_TTL;
    config.enable_metric_reporting = false;
    config.cluster_id = "cluster";
    config.master_id = "peer";
    WrappedMasterService service(config);
    coro_rpc::coro_rpc_server server(1, ports.front(), "127.0.0.1",
                                     std::chrono::seconds(0), true);
    server.register_handler<&WrappedMasterService::InterMasterHandshake,
                            &WrappedMasterService::InterMasterEtcdOutage>(&service);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());

    InterMasterRpcClient client(true);
    const auto endpoint = "127.0.0.1:" + std::to_string(ports.front());
    client.UpdateMembers({MakeMember("self", endpoint),
                          MakeMember("peer", endpoint)});
    EXPECT_EQ(client.HandshakeAll("self"), 1u);
    const auto handshake = client.Handshake("peer");
    ASSERT_TRUE(handshake.has_value());
    EXPECT_EQ(handshake->master_id, config.master_id);
    const auto unknown = client.Handshake("unknown");
    ASSERT_FALSE(unknown);
    EXPECT_EQ(unknown.error(), ErrorCode::INVALID_PARAMS);

    const auto outage = client.ProbeEtcdOutage(endpoint, config.cluster_id,
                                              config.master_id);
    ASSERT_TRUE(outage);
    EXPECT_FALSE(*outage);
}

class PartitionSnapshotRpcTest : public ::testing::Test {
   protected:
    void SetUp() override {
        std::string path = (std::filesystem::temp_directory_path() /
                            "mooncake-snapshot-rpc-XXXXXX").string();
        const char* dir = mkdtemp(path.data());
        ASSERT_NE(dir, nullptr);
        directory_ = dir;
        store_ = std::make_unique<LocalFileSnapshotObjectStore>(directory_);
    }

    void TearDown() override {
        store_.reset();
        if (directory_.empty()) return;
        std::error_code error;
        std::filesystem::remove_all(directory_, error);
        EXPECT_FALSE(error) << error.message();
    }

    static std::string Endpoint(int port) {
        return "127.0.0.1:" + std::to_string(port);
    }

    template <typename T>
    static void ExpectError(const tl::expected<T, ErrorCode>& result,
                            ErrorCode expected) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), expected);
    }

    const std::string cluster_ = "snapshot-rpc-test";
    const uint32_t partition_ = 3;
    const std::string root_ = ha::BuildBatchOpLogSnapshotRoot(
        cluster_, PartitionOpLogSourceId(partition_));
    const std::string snapshot_id_ = "3-42";
    const std::string prefix_ =
        ha::BuildBatchOpLogSnapshotArtifactPrefix(root_, snapshot_id_);
    const std::string manifest_ =
        ha::BuildBatchOpLogSnapshotManifestKey(root_, snapshot_id_);
    const std::string object_ =
        ha::BuildBatchOpLogSnapshotObjectChunkKey(root_, snapshot_id_, 0);

    std::string directory_;
    std::unique_ptr<LocalFileSnapshotObjectStore> store_;
};

TEST_F(PartitionSnapshotRpcTest, DedicatedEndpointServesValidatedArtifacts) {
    ASSERT_FALSE(prefix_.empty());
    ASSERT_TRUE(store_->UploadString(manifest_, "manifest").has_value());
    std::vector<uint8_t> bytes(kSnapshotPeerReadBytes + 17, 21);
    bytes.back() = 97;
    ASSERT_TRUE(store_->UploadBuffer(object_, bytes).has_value());

    const auto ports = getFreeTcpPorts(2);
    ASSERT_EQ(ports.size(), 2u);
    PartitionSnapshotRpcService service(cluster_, store_.get());
    coro_rpc::coro_rpc_server server(1, ports[0], "127.0.0.1",
                                     std::chrono::seconds(0), true);
    server.register_handler<&PartitionSnapshotRpcService::Read>(&service);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());

    InterMasterRpcClient rpc(false);
    rpc.UpdateMembers({MakeMember("peer", Endpoint(ports[1]), ports[0])});
    PeerSnapshotObjectStore peer(rpc, "peer", cluster_, partition_, {});
    EXPECT_EQ(peer.GetConnectionInfo(), "peer");
    const auto inspected = peer.InspectObject(object_);
    ASSERT_TRUE(inspected.has_value());
    EXPECT_EQ(inspected->stored_size, bytes.size());
    EXPECT_FALSE(inspected->crc32c.has_value());
    std::vector<uint8_t> downloaded;
    ASSERT_TRUE(peer.DownloadBuffer(object_, downloaded).has_value());
    EXPECT_EQ(downloaded, bytes);
    std::string text;
    ASSERT_TRUE(peer.DownloadString(manifest_, text).has_value());
    EXPECT_EQ(text, "manifest");
    const auto missing = peer.InspectObject(prefix_ + "descriptor.json");
    ASSERT_FALSE(missing.has_value());
    EXPECT_TRUE(peer.IsNotFoundError(missing.error()));
    EXPECT_FALSE(peer.IsNotFoundError("RPC_FAIL"));

    const auto read = [&](const std::string& key, uint64_t offset, uint64_t size) {
        return rpc.ReadPartitionSnapshot("peer", cluster_, partition_, key,
                                         offset, size);
    };
    ExpectError(read(object_, bytes.size() + 1, 1), ErrorCode::INTERNAL_ERROR);
    ExpectError(read(object_, 0, kSnapshotPeerReadBytes + 1),
                ErrorCode::INVALID_PARAMS);
    for (const auto& key : {root_, root_ + "/no-artifact",
                            prefix_ + "unsupported.bin",
                            prefix_ + "objects/00001.bin",
                            prefix_ + "objects/one.bin",
                            root_ + "/../manifest.json",
                            prefix_ + std::string(513, 'x')}) {
        SCOPED_TRACE(key);
        ExpectError(read(key, 0, 0), ErrorCode::INVALID_PARAMS);
    }
    ExpectError(rpc.ReadPartitionSnapshot("peer", "other", partition_, object_, 0, 0),
                ErrorCode::INVALID_PARAMS);
    ExpectError(rpc.ReadPartitionSnapshot("peer", cluster_, kPartitionCount, object_, 0, 0),
                ErrorCode::INVALID_PARAMS);
    ExpectError(rpc.ReadPartitionSnapshot("unknown", cluster_, partition_, object_, 0, 0),
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    EXPECT_FALSE(peer.UploadBuffer(object_, bytes).has_value());
    EXPECT_FALSE(peer.UploadString(manifest_, text).has_value());
    EXPECT_FALSE(peer.DeleteObjectsWithPrefix(prefix_).has_value());
    std::vector<std::string> listed;
    EXPECT_FALSE(peer.ListObjectsWithPrefix(prefix_, listed).has_value());
    PeerSnapshotObjectStore cancelled(rpc, "peer", cluster_, partition_,
                                      [] { return true; });
    const auto stopped = cancelled.DownloadString(manifest_, text);
    ASSERT_FALSE(stopped.has_value());
    EXPECT_EQ(stopped.error(), "Peer snapshot read cancelled");
    EXPECT_EQ(text, "manifest");
}

TEST_F(PartitionSnapshotRpcTest, UnreachableDedicatedPortFallsBackToBusinessRpc) {
    const auto ports = getFreeTcpPorts(3);
    ASSERT_EQ(ports.size(), 3u);
    WrappedMasterServiceConfig config;
    config.default_kv_lease_ttl = DEFAULT_DEFAULT_KV_LEASE_TTL;
    config.enable_metric_reporting = false;
    config.cluster_id = cluster_;
    WrappedMasterService service(config);
    coro_rpc::coro_rpc_server server(1, ports[0], "127.0.0.1",
                                     std::chrono::seconds(0), true);
    server.register_handler<&WrappedMasterService::InterMasterReadPartitionSnapshot>(
        &service);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());

    InterMasterRpcClient rpc(false);
    rpc.UpdateMembers({MakeMember("legacy", Endpoint(ports[0])),
                       MakeMember("fallback", Endpoint(ports[0]), ports[1]),
                       MakeMember("offline", Endpoint(ports[2]), ports[1]),
                       MakeMember("legacy-offline", Endpoint(ports[2]))});
    const auto read = [&](const std::string& id) {
        return rpc.ReadPartitionSnapshot(id, cluster_, partition_, object_, 0, 0);
    };
    ExpectError(read("fallback"), ErrorCode::OBJECT_NOT_FOUND);
    ExpectError(read("legacy"), ErrorCode::OBJECT_NOT_FOUND);
    ExpectError(read("legacy"), ErrorCode::OBJECT_NOT_FOUND);
    ExpectError(read("offline"), ErrorCode::RPC_FAIL);
    ExpectError(read("legacy-offline"), ErrorCode::RPC_FAIL);
}

class ChangingSnapshotPeer {
   public:
    enum class Mode { kSizeChanged, kMissing, kInvalidResponse };

    tl::expected<SnapshotObjectSlice, ErrorCode> Read(
        const std::string&, uint32_t, const std::string&, uint64_t offset,
        uint64_t size) {
        const auto current = mode.load();
        const auto total = kSnapshotPeerReadBytes + 17;
        if (offset == 0) {
            if (current == Mode::kInvalidResponse) {
                return SnapshotObjectSlice{total, {}};
            }
            return SnapshotObjectSlice{total, std::vector<uint8_t>(size, 42)};
        }
        if (current == Mode::kMissing) {
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        return SnapshotObjectSlice{total + 1, std::vector<uint8_t>(18, 42)};
    }

    std::atomic<Mode> mode{Mode::kSizeChanged};
};

TEST_F(PartitionSnapshotRpcTest, DiscardsPartialReadsWhenThePeerChangesSnapshot) {
    const auto ports = getFreeTcpPorts(1);
    ASSERT_EQ(ports.size(), 1u);
    ChangingSnapshotPeer service;
    coro_rpc::coro_rpc_server server(1, ports[0], "127.0.0.1",
                                     std::chrono::seconds(0), true);
    server.register_handler<&ChangingSnapshotPeer::Read>(
        &service, coro_rpc::func_id<&PartitionSnapshotRpcService::Read>());
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());

    InterMasterRpcClient rpc(false);
    rpc.UpdateMembers({MakeMember("peer", Endpoint(ports[0]), ports[0])});
    PeerSnapshotObjectStore peer(rpc, "peer", cluster_, partition_, {});
    std::vector<uint8_t> bytes{1, 2, 3};
    auto changed = peer.DownloadBuffer(object_, bytes);
    ASSERT_FALSE(changed.has_value());
    EXPECT_EQ(changed.error(), "Snapshot changed during transfer");
    EXPECT_TRUE(bytes.empty());

    service.mode = ChangingSnapshotPeer::Mode::kMissing;
    const auto missing = peer.DownloadBuffer(object_, bytes);
    ASSERT_FALSE(missing.has_value());
    EXPECT_TRUE(peer.IsNotFoundError(missing.error()));
    EXPECT_TRUE(bytes.empty());

    service.mode = ChangingSnapshotPeer::Mode::kInvalidResponse;
    const auto invalid = peer.DownloadBuffer(object_, bytes);
    ASSERT_FALSE(invalid.has_value());
    EXPECT_EQ(invalid.error(), "Invalid snapshot slice from peer");
    EXPECT_TRUE(bytes.empty());
}

TEST(InterMasterRpcEdgesTest, BroadcastFreeQueueIsSafeBeforeStart) {
    InterMasterRpcClient client(false);
    for (int i = 0; i < 200; ++i) {
        client.EnqueueBroadcastFree("tenant", "key-" + std::to_string(i),
                                    static_cast<uint64_t>(i));
    }
    client.Stop();
}

TEST(InterMasterRpcEdgesTest, ConcurrentUpdatesKeepTheTableConsistent) {
    InterMasterRpcClient client(false);
    std::vector<std::thread> workers;
    for (int t = 0; t < 4; ++t) {
        workers.emplace_back([&client, t] {
            for (int i = 0; i < 50; ++i) {
                client.UpdateMembers(
                    {MakeMember("m" + std::to_string(t), "127.0.0.1:500" +
                                                            std::to_string(t))});
                (void)client.GetMembers();
                (void)client.ResolveAddress("m0");
            }
        });
    }
    for (auto& worker : workers) worker.join();
    EXPECT_LE(client.GetMembers().size(), 4u);
}

}  // namespace
}  // namespace mooncake::cvm
