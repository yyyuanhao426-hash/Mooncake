#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <string>
#include <thread>

#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "common/network.h"
#include "master_client.h"
#include "rpc_service.h"
#include "rpc_worker_pool.h"

namespace mooncake {
namespace {

using async_simple::coro::syncAwait;

class TestService {
   public:
    std::string Echo(int number, std::string text) {
        return text + ":" + std::to_string(number);
    }

    int Answer() { return 42; }

    // Holds its thread until Release is called.
    int Block() {
        blocked_.store(true);
        release_.wait();
        return 1;
    }

    int Ping() { return 0; }

    bool blocked() const { return blocked_.load(); }
    void Release() { release_promise_.set_value(); }

   private:
    std::atomic<bool> blocked_{false};
    std::promise<void> release_promise_;
    std::shared_future<void> release_ = release_promise_.get_future().share();
};

class RpcWorkerPoolTest : public ::testing::Test {
   protected:
    void Start(coro_rpc::coro_rpc_server& server) {
        auto start_result = server.async_start();
        ASSERT_FALSE(start_result.hasResult());
    }

    void Connect(coro_rpc::coro_rpc_client& client) {
        auto ec = syncAwait(client.connect("127.0.0.1", std::to_string(port_)));
        ASSERT_FALSE(ec) << ec.message();
    }

    void SetUp() override {
        const auto ports = getFreeTcpPorts(1);
        ASSERT_EQ(ports.size(), 1u);
        port_ = ports.front();
    }

    int port_ = 0;
};

TEST_F(RpcWorkerPoolTest, ClientsCallPooledHandlersByMethodName) {
    TestService service;
    RpcWorkerPool pool(2);
    coro_rpc::coro_rpc_server server(/*thread_num=*/1, port_, "127.0.0.1",
                                     std::chrono::seconds(0),
                                     /*tcp_no_delay=*/true);
    pool.Register<&TestService::Echo>(server, service);
    pool.Register<&TestService::Answer>(server, service);
    ASSERT_NO_FATAL_FAILURE(Start(server));

    coro_rpc::coro_rpc_client client;
    ASSERT_NO_FATAL_FAILURE(Connect(client));

    auto echo = syncAwait(client.call<&TestService::Echo>(7, "seven"));
    ASSERT_TRUE(echo.has_value()) << echo.error().msg;
    EXPECT_EQ(echo.value(), "seven:7");

    auto answer = syncAwait(client.call<&TestService::Answer>());
    ASSERT_TRUE(answer.has_value()) << answer.error().msg;
    EXPECT_EQ(answer.value(), 42);
}

// The master sizes the pool from a config value that is 0 when unset. A pool
// asked for 0 threads must still run its handlers instead of queueing them on
// a pool with no threads.
TEST_F(RpcWorkerPoolTest, ZeroThreadCountStillRunsHandlers) {
    TestService service;
    RpcWorkerPool pool(0);
    coro_rpc::coro_rpc_server server(/*thread_num=*/1, port_, "127.0.0.1",
                                     std::chrono::seconds(0),
                                     /*tcp_no_delay=*/true);
    pool.Register<&TestService::Answer>(server, service);
    ASSERT_NO_FATAL_FAILURE(Start(server));

    coro_rpc::coro_rpc_client client;
    ASSERT_NO_FATAL_FAILURE(Connect(client));

    auto answer = syncAwait(
        client.call_for<&TestService::Answer>(std::chrono::seconds(5)));
    ASSERT_TRUE(answer.has_value()) << answer.error().msg;
    EXPECT_EQ(answer.value(), 42);
}

// With one io thread, both connections are read by the same thread. A
// pooled handler that never returns must still leave it free for the
// inline Ping of the other connection.
TEST_F(RpcWorkerPoolTest, BlockedPooledHandlerLeavesIoThreadFree) {
    TestService service;
    RpcWorkerPool pool(1);
    coro_rpc::coro_rpc_server server(/*thread_num=*/1, port_, "127.0.0.1",
                                     std::chrono::seconds(0),
                                     /*tcp_no_delay=*/true);
    server.register_handler<&TestService::Ping>(&service);
    pool.Register<&TestService::Block>(server, service);
    ASSERT_NO_FATAL_FAILURE(Start(server));

    coro_rpc::coro_rpc_client slow_client;
    ASSERT_NO_FATAL_FAILURE(Connect(slow_client));
    std::thread slow_caller([&] {
        auto blocked = syncAwait(slow_client.call<&TestService::Block>());
        EXPECT_TRUE(blocked.has_value()) << blocked.error().msg;
    });

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!service.blocked() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_TRUE(service.blocked());

    coro_rpc::coro_rpc_client ping_client;
    Connect(ping_client);
    auto ping = syncAwait(
        ping_client.call_for<&TestService::Ping>(std::chrono::seconds(2)));
    EXPECT_TRUE(ping.has_value()) << ping.error().msg;

    service.Release();
    slow_caller.join();
}

class PooledMasterRpcTest : public RpcWorkerPoolTest {
   protected:
    void SetUp() override {
        ASSERT_NO_FATAL_FAILURE(RpcWorkerPoolTest::SetUp());
        address_ = "127.0.0.1:" + std::to_string(port_);
        WrappedMasterServiceConfig config;
        config.default_kv_lease_ttl = DEFAULT_DEFAULT_KV_LEASE_TTL;
        config.enable_metric_reporting = false;
        config.enable_offload = true;
        service_ = std::make_unique<WrappedMasterService>(config);
        pool_ = std::make_unique<RpcWorkerPool>(2, true);
        server_ = std::make_unique<coro_rpc::coro_rpc_server>(
            1, port_, "127.0.0.1", std::chrono::seconds(0), true);
        RegisterRpcService(*server_, *service_, pool_.get());
        ASSERT_NO_FATAL_FAILURE(Start(*server_));
        client_ = std::make_unique<MasterClient>(client_id_);
        ASSERT_EQ(client_->Connect(address_), ErrorCode::OK);
    }

    template <typename T>
    static void ExpectError(const tl::expected<T, ErrorCode>& result,
                            ErrorCode error) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), error);
    }

    template <typename T>
    static void ExpectErrorAt(const std::vector<tl::expected<T, ErrorCode>>& result,
                              size_t index, ErrorCode error) {
        ASSERT_LT(index, result.size());
        ExpectError(result[index], error);
    }

    Segment MemorySegment(std::string name, uintptr_t base) {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = std::move(name);
        segment.base = base;
        segment.size = 4 * 1024 * 1024;
        segment.te_endpoint = address_;
        segment.protocol = "tcp";
        return segment;
    }

    const UUID client_id_ = generate_uuid();
    std::string address_;
    std::unique_ptr<WrappedMasterService> service_;
    std::unique_ptr<RpcWorkerPool> pool_;
    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
    std::unique_ptr<MasterClient> client_;
};

TEST_F(PooledMasterRpcTest, ObjectBatchesPreserveOrderAndPerKeyErrors) {
    const auto segment = MemorySegment("pooled-object-segment", 0x10000000);
    ASSERT_TRUE(client_->MountSegment(segment).has_value());
    const ReplicateConfig config;
    const std::string present = "pooled-present";
    const std::string absent = "pooled-absent";
    const ObjectMeta existing{present, std::nullopt};
    const ObjectMeta missing{absent, std::nullopt};

    auto starts = client_->BatchPutStart({present, absent}, {{4096}, {0}}, config);
    ASSERT_EQ(starts.size(), 2u);
    ASSERT_TRUE(starts[0].has_value());
    ExpectErrorAt(starts, 1, ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(client_->ProbeKey(present).value_or(true));
    const auto ends = client_->BatchPutEnd({existing, missing});
    ASSERT_EQ(ends.size(), 2u);
    EXPECT_TRUE(ends[0].has_value());
    ExpectErrorAt(ends, 1, ErrorCode::OBJECT_NOT_FOUND);

    EXPECT_TRUE(client_->ExistKey(present).value_or(false));
    EXPECT_FALSE(client_->ExistKey(absent).value_or(true));
    EXPECT_TRUE(client_->ProbeKey(present).value_or(false));
    EXPECT_FALSE(client_->ProbeKey(absent).value_or(true));
    const auto existence = client_->BatchExistKey({absent, present, absent});
    ASSERT_EQ(existence.size(), 3u);
    EXPECT_FALSE(existence[0].value_or(true));
    EXPECT_TRUE(existence[1].value_or(false));
    EXPECT_FALSE(existence[2].value_or(true));
    const auto probes = client_->BatchProbeKey({present, absent});
    ASSERT_EQ(probes.size(), 2u);
    EXPECT_TRUE(probes[0].value_or(false));
    EXPECT_FALSE(probes[1].value_or(true));

    EXPECT_TRUE(client_->GetReplicaList(present).has_value());
    ExpectError(client_->GetReplicaList(absent), ErrorCode::OBJECT_NOT_FOUND);
    const auto replicas = client_->BatchGetReplicaList({absent, present});
    ASSERT_EQ(replicas.size(), 2u);
    ExpectErrorAt(replicas, 0, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(replicas[1].has_value());
    const auto by_regex = client_->GetReplicaListByRegex("^pooled-present$");
    ASSERT_TRUE(by_regex.has_value());
    EXPECT_EQ(by_regex->size(), 1u);
    EXPECT_EQ(by_regex->count(present), 1u);
    ExpectError(client_->GetReplicaListByRegex("["), ErrorCode::INVALID_PARAMS);
    ExpectError(client_->RemoveByRegex("[", true), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(client_->RemoveByRegex("^unmatched$", true).value_or(-1), 0);

    const auto removed = client_->BatchRemove({absent, present}, true);
    ASSERT_EQ(removed.size(), 2u);
    ExpectErrorAt(removed, 0, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(removed[1].has_value());
    ExpectError(client_->Remove(present, true), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(client_->RemoveAll(true).value_or(-1), 0);
}

TEST_F(PooledMasterRpcTest, RevokeDiscardsPendingWritesAndUpsertEndPublishes) {
    const auto segment = MemorySegment("pooled-upsert-segment", 0x20000000);
    ASSERT_TRUE(client_->ReMountSegment({segment}).has_value());
    const ReplicateConfig config;
    const std::string key = "pooled-upsert";
    const std::string discarded = "pooled-discarded";
    const ObjectMeta object{key, std::nullopt};

    ASSERT_TRUE(client_->PutStart(discarded, {4096}, config).has_value());
    EXPECT_TRUE(client_->PutRevoke(discarded, ReplicaType::ALL).has_value());
    EXPECT_FALSE(client_->ProbeKey(discarded).value_or(true));
    ASSERT_TRUE(client_->PutStart(discarded, {4096}, config).has_value());
    const auto revoked = client_->BatchPutRevoke({discarded, key});
    ASSERT_EQ(revoked.size(), 2u);
    EXPECT_TRUE(revoked[0].has_value());
    ExpectErrorAt(revoked, 1, ErrorCode::OBJECT_NOT_FOUND);

    ASSERT_TRUE(client_->PutStart(key, {4096}, config).has_value());
    ASSERT_TRUE(client_->PutEnd(object, ReplicaType::ALL).has_value());
    ASSERT_TRUE(client_->UpsertStart(key, {8192}, config).has_value());
    ASSERT_TRUE(client_->UpsertRevoke(key, ReplicaType::ALL).has_value());
    EXPECT_FALSE(client_->ProbeKey(key).value_or(true));
    ASSERT_TRUE(client_->UpsertStart(key, {4096}, config).has_value());
    ASSERT_TRUE(client_->UpsertEnd(object, ReplicaType::ALL).has_value());

    const auto started = client_->BatchUpsertStart(
        {key, discarded}, {{8192}, {0}}, config);
    ASSERT_EQ(started.size(), 2u);
    ASSERT_TRUE(started[0].has_value());
    ExpectErrorAt(started, 1, ErrorCode::INVALID_PARAMS);
    const auto ended = client_->BatchUpsertEnd({object, {discarded, std::nullopt}});
    ASSERT_EQ(ended.size(), 2u);
    EXPECT_TRUE(ended[0].has_value());
    ExpectErrorAt(ended, 1, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(client_->ProbeKey(key).value_or(false));
    ASSERT_TRUE(client_->UpsertStart(key, {4096}, config).has_value());
    const auto aborted = client_->BatchUpsertRevoke({key, discarded});
    ASSERT_EQ(aborted.size(), 2u);
    EXPECT_TRUE(aborted[0].has_value());
    ExpectErrorAt(aborted, 1, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_FALSE(client_->ProbeKey(key).value_or(true));
    EXPECT_FALSE(client_->ProbeKey(discarded).value_or(true));
}

TEST_F(PooledMasterRpcTest, SegmentAdministrationUsesExplicitEndpoint) {
    const Segment segment = MemorySegment("pooled-target-segment", 0x30000000);
    const auto unknown = generate_uuid();
    ASSERT_TRUE(client_->PingTo(address_).has_value());
    ExpectError(client_->QuerySegmentStatusByIdTo(address_, unknown),
                ErrorCode::SEGMENT_NOT_FOUND);
    ASSERT_TRUE(client_->MountSegmentTo(address_, segment).has_value());
    const auto status = client_->QuerySegmentStatusById(segment.id);
    ASSERT_TRUE(status.has_value());
    EXPECT_EQ(*status, SegmentStatus::OK);
    const auto segments = client_->GetAllSegments();
    ASSERT_TRUE(segments.has_value());
    EXPECT_EQ(*segments, std::vector<std::string>{segment.name});
    ASSERT_TRUE(client_->GracefulUnmountSegmentTo(address_, segment.id, 30000)
                    .has_value());
    const auto draining = client_->QuerySegmentStatusByIdTo(address_, segment.id);
    ASSERT_TRUE(draining.has_value());
    EXPECT_EQ(*draining, SegmentStatus::GRACEFULLY_UNMOUNTING);
    ASSERT_TRUE(client_->UnmountSegmentTo(address_, segment.id).has_value());
    ExpectError(client_->QuerySegmentStatusByIdTo(address_, segment.id),
                ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_EQ(client_->GetCurrentAddress(), address_);

    const auto nof = client_->GetAllNoFSegments();
    ASSERT_TRUE(nof.has_value());
    EXPECT_TRUE(nof->empty());
    ExpectError(client_->GetNoFSegmentsByName(segment.name),
                ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_TRUE(client_->GetFsdir().has_value());
    EXPECT_TRUE(client_->GetStorageConfig().has_value());
}

TEST_F(PooledMasterRpcTest, CopyAndMovePublishOnlyCompletedReplicas) {
    const Segment source = MemorySegment("pooled-copy-source", 0x40000000);
    const Segment target = MemorySegment("pooled-copy-target", 0x50000000);
    ASSERT_TRUE(client_->MountSegment(source).has_value());
    ASSERT_TRUE(client_->MountSegment(target).has_value());
    const std::string key = "pooled-copy-key";
    const std::string absent = "pooled-copy-absent";
    ReplicateConfig config;
    config.preferred_segments = {source.name};
    ASSERT_TRUE(client_->PutStart(key, {4096}, config).has_value());
    ASSERT_TRUE(client_->PutEnd({key, std::nullopt}, ReplicaType::ALL).has_value());
    ExpectError(client_->CopyStart(absent, source.name, {target.name}),
                ErrorCode::OBJECT_NOT_FOUND);
    ExpectError(client_->MoveStart(key, source.name, source.name),
                ErrorCode::INVALID_PARAMS);
    ExpectError(client_->CopyStart(key, source.name, {"missing-target"}),
                ErrorCode::SEGMENT_NOT_FOUND);
    ExpectError(client_->CopyEnd(key), ErrorCode::OBJECT_NO_REPLICATION_TASK);
    ExpectError(client_->MoveRevoke(key), ErrorCode::OBJECT_NO_REPLICATION_TASK);

    ASSERT_TRUE(client_->CopyStart(key, source.name, {target.name}).has_value());
    ExpectError(client_->MoveStart(key, source.name, target.name),
                ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    EXPECT_TRUE(client_->CopyRevoke(key).has_value());
    auto info = client_->GetReplicaListReadOnly(key);
    ASSERT_TRUE(info.has_value());
    ASSERT_EQ(info->replicas.size(), 1u);
    ASSERT_TRUE(client_->CopyStart(key, source.name, {target.name}).has_value());
    EXPECT_TRUE(client_->CopyEnd(key).has_value());
    info = client_->GetReplicaListReadOnly(key);
    ASSERT_TRUE(info.has_value());
    EXPECT_EQ(info->replicas.size(), 2u);

    ASSERT_TRUE(client_->MoveStart(key, source.name, target.name).has_value());
    EXPECT_TRUE(client_->MoveRevoke(key).has_value());
    ASSERT_TRUE(client_->MoveStart(key, source.name, target.name).has_value());
    EXPECT_TRUE(client_->MoveEnd(key).has_value());
    info = client_->GetReplicaListReadOnly(key);
    ASSERT_TRUE(info.has_value());
    EXPECT_EQ(info->replicas.size(), 1u);

    const auto lease = generate_uuid();
    ExpectError(client_->DynamicReplicaCopyStart(
                    absent, "default", source.name, {target.name}, lease, 1),
                ErrorCode::OBJECT_NOT_FOUND);
    ExpectError(client_->DynamicReplicaCopyEnd(absent, "default", lease, 1),
                ErrorCode::OBJECT_NOT_FOUND);
    ExpectError(client_->DynamicReplicaCopyRevoke(absent, "default", lease, 1),
                ErrorCode::OBJECT_NOT_FOUND);
    ExpectError(client_->CreateCopyTask(absent, {target.name}),
                ErrorCode::OBJECT_NOT_FOUND);
    ExpectError(client_->CreateMoveTask(absent, source.name, target.name),
                ErrorCode::OBJECT_NOT_FOUND);
    ExpectError(client_->QueryTask(lease), ErrorCode::TASK_NOT_FOUND);
    const auto tasks = client_->FetchTasks(2);
    ASSERT_TRUE(tasks.has_value());
    EXPECT_TRUE(tasks->empty());
}

TEST_F(PooledMasterRpcTest, OffloadCallsRequireAMountedDestination) {
    const auto id = generate_uuid();
    const std::string absent = "pooled-offload-absent";
    ExpectError(client_->OffloadObjectHeartbeatTo(address_, id, true),
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    ExpectError(client_->ReportSsdCapacityTo(address_, id, -1),
                ErrorCode::INVALID_PARAMS);
    ASSERT_TRUE(client_->MountLocalDiskSegmentTo(address_, id, true).has_value());
    ASSERT_TRUE(client_->ReportSsdCapacityTo(address_, id, 4 * 1024 * 1024)
                    .has_value());
    ASSERT_TRUE(client_->ReportSsdCapacityTo(address_, id, 8 * 1024 * 1024)
                    .has_value());
    const auto pending = client_->OffloadObjectHeartbeatTo(address_, id, true);
    ASSERT_TRUE(pending.has_value());
    EXPECT_TRUE(pending->empty());
    const auto disabled = client_->OffloadObjectHeartbeat(id, false);
    ASSERT_TRUE(disabled.has_value());
    EXPECT_TRUE(disabled->empty());
    EXPECT_FALSE(client_->PollRemoveAllTo(address_, id).value_or(true));

    const std::vector<OffloadTaskItem> tasks(1);
    ExpectError(client_->NotifyOffloadSuccessTo(address_, id, tasks, {}),
                ErrorCode::INVALID_PARAMS);
    const auto removals = client_->RemoveObjectHeartbeatTo(address_, id);
    ASSERT_TRUE(removals.has_value());
    EXPECT_TRUE(removals->empty());
    EXPECT_TRUE(client_->AckRemoveObjectHeartbeatTo(address_, id, {}).has_value());
    const auto promotions = client_->PromotionObjectHeartbeatTo(address_, id);
    ASSERT_TRUE(promotions.has_value());
    EXPECT_TRUE(promotions->empty());
    ExpectError(client_->PromotionAllocStartTo(address_, id, absent, "default", 4096, {}),
                ErrorCode::OBJECT_NOT_FOUND);
    ExpectError(client_->NotifyPromotionFailureTo(address_, id, absent, "default"),
                ErrorCode::OBJECT_NOT_FOUND);
    ExpectError(client_->NotifyPromotionSuccessTo(address_, id, absent, "default"),
                ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(client_->ReportInvalidReplicaEndpointsTo(address_, {}).has_value());
    ASSERT_TRUE(client_->UnmountLocalDiskSegmentTo(address_, id).has_value());
    ASSERT_TRUE(client_->UnmountLocalDiskSegmentTo(address_, id).has_value());
    ExpectError(client_->OffloadObjectHeartbeatTo(address_, id, true),
                ErrorCode::SEGMENT_NOT_FOUND);
    ExpectError(client_->ReportSsdCapacityTo(address_, id, 4096),
                ErrorCode::SEGMENT_NOT_FOUND);
}

}  // namespace
}  // namespace mooncake
