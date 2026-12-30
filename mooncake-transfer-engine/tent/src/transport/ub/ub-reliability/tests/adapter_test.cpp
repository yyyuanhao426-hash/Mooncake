// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "adapter.h"
#include "fake_urma.h"

#include <gtest/gtest.h>
#include <array>
#include <condition_variable>
#include <chrono>
#include <cstddef>
#include <cstring>
#include <future>
#include <mutex>
#include <thread>

#include "tent/runtime/segment_manager.h"
#include "tent/runtime/segment_registry.h"
#include "tent/transport/ub/slice.h"
#include "tent/transport/ub/topology_attrs.h"
#include "tent/transport/ub/ub_transport.h"

namespace mooncake::tent::ub {
namespace {

DeviceInfo logicalNic() {
    DeviceInfo info;
    info.topology_name = "ub:reliable_dev:eid0";
    info.native_device_name = "reliable_dev";
    info.native_device_path = "/fake/reliable_dev";
    info.eid = "0001:0000:0000:0000:0000:0000:0000:0000";
    info.active = true;
    info.capabilities.max_jfc = 4;
    info.capabilities.max_jetty = 64;
    return info;
}

std::shared_ptr<UrmaAdapter> reliableAdapter(
    ub_reliability::Options options = {},
    const std::vector<uint16_t>& scopes = {}, bool probe = true,
    std::vector<InstallPlan::PeerGraph> graphs = {}) {
    options.native_probe = probe;
    std::vector<ub_reliability::Rail> rails(scopes.empty() ? 2 : scopes.size());
    uint32_t id = 0;
    for (auto& r : rails) {
        r.id = ++id;
        r.context = std::make_shared<urma_context_t>();
        r.context->eid_index = id;
        if (!scopes.empty()) {
            auto& eid = r.context->eid;
            eid.raw[0] = 0xfe;
            eid.raw[1] = 0x80;
            eid.raw[4] = scopes[id - 1] >> 8;
            eid.raw[5] = scopes[id - 1] & 0xff;
            eid.raw[15] = id;
        }
        r.jfc.depth = r.jfr.depth = r.jetty.jfs_cfg.depth = 64;
        r.jfr.max_sge = r.jetty.jfs_cfg.max_sge = 1;
        r.jfr.trans_mode = r.jetty.jfs_cfg.trans_mode = URMA_TM_RM;
    }
    return ub_reliability::makeTentAdapter(logicalNic(), std::move(rails),
                                           std::move(options), {},
                                           std::move(graphs));
}

struct PeerSide {
    std::shared_ptr<UrmaAdapter> adapter;
    ContextPtr ctx;
    JfcPtr queue;
    JettyPtr jetty;
    LocalSegmentPtr local;
    RemoteSegmentPtr remote;
    RemoteJettyInfo info;
    bool bound{};

    void open(const std::vector<uint16_t>& scopes, bool require_scope = true,
              bool probe = true, ub_reliability::Options options = {},
              std::vector<InstallPlan::PeerGraph> graphs = {}) {
        options.require_same_eid_scope = require_scope;
        adapter = reliableAdapter(options, scopes, probe, std::move(graphs));
        BondingOptions opts;
        opts.transport_mode = TransportMode::kRm;
        ASSERT_TRUE(adapter->initialize().ok());
        ASSERT_TRUE(adapter->openContext(logicalNic(), opts, ctx).ok());
        ASSERT_TRUE(adapter->createJfc(ctx, {}, queue).ok());
        ASSERT_TRUE(adapter->createJetty(ctx, queue, {}, jetty).ok());
        info.transport_mode = TransportMode::kRm;
        ASSERT_TRUE(adapter->exportJettyContext(jetty, info.context).ok());
        ASSERT_TRUE(
            adapter->registerLocalSegment(ctx, 4096, 128, {}, local).ok());
    }
    ~PeerSide() {
        if (!adapter) return;
        if (remote) {
            EXPECT_TRUE(adapter->unimportRemoteSegment(remote).ok());
        }
        if (local) {
            EXPECT_TRUE(adapter->unregisterLocalSegment(local).ok());
        }
        if (bound) {
            EXPECT_TRUE(adapter->unbindJetty(jetty).ok());
        }
        if (jetty) {
            EXPECT_TRUE(adapter->deleteJetty(jetty).ok());
        }
        if (queue) {
            EXPECT_TRUE(adapter->deleteJfc(queue).ok());
        }
        if (ctx) {
            EXPECT_TRUE(adapter->closeContext(ctx).ok());
        }
        EXPECT_TRUE(adapter->shutdown().ok());
    }
};

class ConnectedPeers : public ::testing::Test {
   protected:
    PeerSide sender, receiver;
    WorkRequest wr;
    size_t posted{};
    std::vector<Completion> out;

    void SetUp() override {
        ASSERT_EQ(fake::state.live, 0);
        fake::state = {};
        ASSERT_NO_FATAL_FAILURE(sender.open({1}, true, false));
        ASSERT_NO_FATAL_FAILURE(receiver.open({1}, true, false));
        auto& api = *sender.adapter;
        sender.bound = api.bindJetty(sender.jetty, receiver.info).ok();
        ASSERT_TRUE(sender.bound);
        ASSERT_TRUE(api.importRemoteSegment(sender.ctx,
                                            receiver.local->descriptor(), {},
                                            sender.remote)
                        .ok());
        wr.local_segment = sender.local;
        wr.remote_segment = sender.remote;
        wr.local_address = wr.remote_address = 4096;
        wr.length = 32;
        wr.token = 17;
    }
};

TEST_F(ConnectedPeers, ContextOwnsItsQueuesAndSegments) {
    auto& api = *sender.adapter;
    ASSERT_TRUE(sender.ctx->valid());
    EXPECT_EQ(sender.ctx->deviceInfo().topology_name,
              logicalNic().topology_name);
    EXPECT_EQ(sender.ctx->asyncFd(), -1);
    EXPECT_EQ(sender.queue->eventFd(), -1);
    EXPECT_TRUE(sender.local->valid() && sender.remote->valid());
    EXPECT_EQ(sender.local->address(), 4096u);
    EXPECT_EQ(sender.local->length(), 128u);
    EXPECT_EQ(sender.remote->address(), receiver.local->address());
    EXPECT_EQ(sender.remote->length(), receiver.local->length());
    EXPECT_EQ(sender.remote->descriptor().hex,
              receiver.local->descriptor().hex);

    JettyPtr foreign;
    EXPECT_TRUE(api.createJetty(sender.ctx, receiver.queue, {}, foreign)
                    .IsInvalidArgument());
    EXPECT_TRUE(api.poll(receiver.queue, 1, out).IsInvalidArgument());
    EXPECT_TRUE(api.poll(sender.queue, 0, out).IsInvalidArgument());
    EXPECT_TRUE(api.unregisterLocalSegment(receiver.local).IsInvalidArgument());
    EXPECT_TRUE(receiver.adapter->unimportRemoteSegment(sender.remote)
                    .IsInvalidArgument());
    EXPECT_TRUE(api.deleteJetty(sender.jetty).IsRdmaError());
    EXPECT_TRUE(api.deleteJfc(sender.queue).IsRdmaError());
    EXPECT_TRUE(api.closeContext(sender.ctx).IsRdmaError());
    EXPECT_TRUE(api.shutdown().IsRdmaError());
    ASSERT_TRUE(api.unimportRemoteSegment(sender.remote).ok());
    ASSERT_TRUE(api.unregisterLocalSegment(sender.local).ok());
    EXPECT_FALSE(wr.local_segment->valid());
    EXPECT_FALSE(wr.remote_segment->valid());
    EXPECT_TRUE(api.post(sender.jetty, {wr}, posted).IsInvalidArgument());
    EXPECT_TRUE(fake::state.calls.empty());
}

TEST_F(ConnectedPeers, RestrictsSegmentAccessAndAddressRanges) {
    auto& api = *sender.adapter;
    LocalSegmentPtr local;
    RemoteSegmentPtr remote;
    const auto& desc = receiver.local->descriptor();
    for (auto [addr, length] : std::vector<std::pair<uint64_t, size_t>>{
             {0, 1}, {4096, 0}, {UINT64_MAX - 15, 16}}) {
        EXPECT_TRUE(
            api.registerLocalSegment(sender.ctx, addr, length, {}, local)
                .IsInvalidArgument());
    }
    SegmentOptions options;
    options.access = SEGMENT_ACCESS_LOCAL_ONLY | SEGMENT_ACCESS_READ;
    EXPECT_TRUE(api.registerLocalSegment(sender.ctx, 8192, 64, options, local)
                    .IsInvalidArgument());
    EXPECT_TRUE(api.importRemoteSegment(sender.ctx, desc, options, remote)
                    .IsInvalidArgument());
    options.access = SEGMENT_ACCESS_LOCAL_ONLY;
    EXPECT_TRUE(api.importRemoteSegment(sender.ctx, desc, options, remote)
                    .IsInvalidArgument());
    EXPECT_FALSE(remote);
    ASSERT_TRUE(
        api.registerLocalSegment(sender.ctx, 8192, 64, options, local).ok());
    ASSERT_TRUE(api.unregisterLocalSegment(local).ok());
    options.access = SEGMENT_ACCESS_READ | SEGMENT_ACCESS_ATOMIC;
    options.cacheable = true;
    ASSERT_TRUE(
        api.importRemoteSegment(sender.ctx, desc, options, remote).ok());
    EXPECT_TRUE(api.unimportRemoteSegment(remote).ok());
}

TEST_F(ConnectedPeers, FullJettyDoesNotConsumeTokenOrAnotherJettysCompletion) {
    auto& api = *sender.adapter;
    JettyPtr small;
    JettyOptions options;
    options.depth = 1;
    ASSERT_TRUE(api.createJetty(sender.ctx, sender.queue, options, small).ok());
    auto alias = receiver.info;
    alias.same_target = receiver.jetty;
    EXPECT_TRUE(api.bindJetty(small, alias).IsInvalidArgument());
    alias.same_target = sender.jetty;
    ASSERT_TRUE(api.bindJetty(small, alias).ok());
    ASSERT_TRUE(api.post(small, {wr}, posted).ok());
    auto next = wr;
    ++next.token;
    EXPECT_TRUE(api.post(small, {next}, posted).IsRdmaError());
    EXPECT_EQ(posted, 0u);
    next.defer_on_pressure = true;
    EXPECT_TRUE(api.post(small, {next}, posted).IsTooManyRequests());
    EXPECT_EQ(posted, 0u);
    ASSERT_TRUE(api.post(sender.jetty, {next}, posted).ok());
    ASSERT_EQ(fake::state.calls.size(), 2u);
    fake::state.finish(1, 32);
    fake::state.finish(0, 32);
    ASSERT_TRUE(api.quiesceJetty(small, 0, out).ok());
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out.front().token, wr.token);
    ASSERT_TRUE(api.poll(sender.queue, 1, out).ok());
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out.front().token, next.token);
    EXPECT_EQ(out.front().local_jetty_id, sender.jetty->id());
    EXPECT_TRUE(api.unbindJetty(small).ok());
    EXPECT_TRUE(api.deleteJetty(small).ok());
}

TEST_F(ConnectedPeers, RejectsInvalidWorkAndPreservesAcceptedPrefix) {
    auto& api = *sender.adapter;
    auto reject = [&](WorkRequest invalid) {
        EXPECT_TRUE(
            api.post(sender.jetty, {invalid}, posted).IsInvalidArgument());
        EXPECT_EQ(posted, 0u);
    };
    for (size_t length : {size_t{0}, size_t{UINT32_MAX} + 1}) {
        auto invalid = wr;
        invalid.length = length;
        reject(invalid);
    }
    auto invalid = wr;
    invalid.token = 0;
    reject(invalid);
    invalid = wr;
    invalid.local_segment = receiver.local;
    reject(invalid);
    invalid = wr;
    invalid.remote_segment.reset();
    reject(invalid);
    invalid = wr;
    invalid.operation = static_cast<Operation>(255);
    reject(invalid);
    EXPECT_TRUE(fake::state.calls.empty());

    ASSERT_TRUE(api.post(sender.jetty, {wr, wr}, posted).IsInvalidArgument());
    EXPECT_EQ(posted, 1u);
    ASSERT_EQ(fake::state.calls.size(), 1u);
    EXPECT_TRUE(api.unbindJetty(sender.jetty).IsRdmaError());
    fake::state.finish(0, 32);
    ASSERT_TRUE(api.poll(sender.queue, 1, out).ok());
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out.front().token, wr.token);
    EXPECT_EQ(out.front().category, CompletionCategory::SUCCESS);
}

TEST_F(ConnectedPeers, RetriesOnlyUnacceptedWorkOncePerPoll) {
    auto& api = *sender.adapter;
    wr.defer_on_pressure = true;
    fake::state.reject = EAGAIN;
    EXPECT_TRUE(api.post(sender.jetty, {wr}, posted).IsTooManyRequests());
    EXPECT_EQ(posted, 0u);
    ASSERT_TRUE(api.poll(sender.queue, 1, out).ok());
    EXPECT_TRUE(out.empty());
    EXPECT_EQ(fake::state.calls.size(), 1u);

    wr.defer_on_pressure = false;
    fake::state.reject = EAGAIN;
    ASSERT_TRUE(api.post(sender.jetty, {wr}, posted).ok());
    EXPECT_EQ(posted, 1u);
    EXPECT_TRUE(api.unregisterLocalSegment(sender.local).IsRdmaError());
    EXPECT_TRUE(api.unimportRemoteSegment(sender.remote).IsRdmaError());
    fake::state.reject = EAGAIN;
    ASSERT_TRUE(api.poll(sender.queue, 1, out).ok());
    EXPECT_TRUE(out.empty());
    EXPECT_EQ(fake::state.calls.size(), 3u);
    ASSERT_TRUE(api.poll(sender.queue, 1, out).ok());
    ASSERT_EQ(fake::state.calls.size(), 4u);
    fake::state.finish(3, 32);
    ASSERT_TRUE(api.poll(sender.queue, 1, out).ok());
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out.front().category, CompletionCategory::SUCCESS);
    EXPECT_EQ(out.front().token, wr.token);
    ASSERT_TRUE(api.poll(sender.queue, 1, out).ok());
    EXPECT_TRUE(out.empty());
    EXPECT_EQ(fake::state.calls.size(), 4u);
}

TEST_F(ConnectedPeers, QuiesceCancelsQueuedWriteWithoutReposting) {
    auto& api = *sender.adapter;
    wr.operation = Operation::WRITE;
    fake::state.reject = EAGAIN;
    ASSERT_TRUE(api.post(sender.jetty, {wr}, posted).ok());
    ASSERT_EQ(posted, 1u);
    ASSERT_TRUE(api.quiesceJetty(sender.jetty, 0, out).ok());
    ASSERT_EQ(out.size(), 1u);
    EXPECT_TRUE(out.front().not_executed);
    EXPECT_EQ(out.front().native_status, ECANCELED);
    EXPECT_EQ(out.front().category, CompletionCategory::ENDPOINT_ERROR);
    EXPECT_EQ(out.front().token, wr.token);
    EXPECT_TRUE(api.post(sender.jetty, {wr}, posted).IsInvalidArgument());
    ASSERT_TRUE(api.poll(sender.queue, 1, out).ok());
    EXPECT_TRUE(out.empty());
    EXPECT_EQ(fake::state.calls.size(), 1u);
}

TEST_F(ConnectedPeers, PreservesNativeStatusAcrossCompletionCategories) {
    using Category = CompletionCategory;
    auto& api = *sender.adapter;
    for (auto [status, category] :
         std::vector<std::pair<urma_cr_status_t, Category>>{
             {URMA_CR_LOC_ACCESS_ERR, Category::REMOTE_PATH_ERROR},
             {URMA_CR_REM_ACCESS_ABORT_ERR, Category::REMOTE_PATH_ERROR},
             {URMA_CR_LOC_DATA_POISON, Category::MEMORY_ERROR},
             {URMA_CR_LOC_LEN_ERR, Category::MEMORY_ERROR},
             {URMA_CR_ACK_TIMEOUT_ERR, Category::TIMEOUT},
             {URMA_CR_WR_FLUSH_ERR, Category::ENDPOINT_ERROR},
             {URMA_CR_UNSUPPORTED_OPCODE_ERR, Category::UNKNOWN_ERROR}}) {
        SCOPED_TRACE(int(status));
        ++wr.token;
        ASSERT_TRUE(api.post(sender.jetty, {wr}, posted).ok());
        ASSERT_EQ(posted, 1u);
        fake::state.finish(fake::state.calls.size() - 1, 0, status);
        ASSERT_TRUE(api.poll(sender.queue, 1, out).ok());
        ASSERT_EQ(out.size(), 1u);
        EXPECT_EQ(out.front().native_status, int(status));
        EXPECT_EQ(out.front().category, category);
        EXPECT_EQ(out.front().token, wr.token);
    }
}

TEST(PhysicalRouting, InvalidPublicationsFailBeforeProviderImport) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    PeerSide a, b;
    ASSERT_NO_FATAL_FAILURE(a.open({1}));
    ASSERT_NO_FATAL_FAILURE(b.open({1}));
    auto& api = *a.adapter;
    const auto& descriptor = b.local->descriptor();
    auto reject = [&](const SegmentDescriptor& desc) {
        EXPECT_TRUE(api.importRemoteSegment(a.ctx, desc, {}, a.remote)
                        .IsInvalidArgument());
        EXPECT_FALSE(a.remote);
    };
    for (auto field : {&SegmentDescriptor::schema_version,
                       &SegmentDescriptor::urma_api_version,
                       &SegmentDescriptor::urma_abi_size}) {
        auto bad = descriptor;
        ++(bad.*field);
        reject(bad);
    }
    auto bad = descriptor;
    bad.hex = b.info.context;
    reject(bad);
    bad = descriptor;
    bad.hex += "00";
    reject(bad);
    auto peer = b.info;
    peer.context = descriptor.hex;
    EXPECT_TRUE(api.bindJetty(a.jetty, peer).IsInvalidArgument());
    for (size_t n = 0; n < b.info.context.size(); ++n) {
        peer.context = b.info.context.substr(0, n);
        ASSERT_TRUE(api.bindJetty(a.jetty, peer).IsInvalidArgument()) << n;
    }
    for (size_t n : {0u, 1u}) {
        peer = b.info;
        peer.context[n] = 'x';
        EXPECT_TRUE(api.bindJetty(a.jetty, peer).IsInvalidArgument());
    }
    EXPECT_EQ(fake::state.import_attempts, 0u);
    EXPECT_TRUE(fake::state.segment_attempts.empty());
    a.bound = api.bindJetty(a.jetty, b.info).ok();
    ASSERT_TRUE(a.bound);
    EXPECT_TRUE(api.importRemoteSegment(a.ctx, descriptor, {}, a.remote).ok());
}

TEST(PhysicalRouting, PairsJettyAndSegmentByEidNotOrdinal) {
    struct Case {
        std::vector<uint16_t> local, remote;
        bool require_scope, allowed;
        bool only_parallel{true};
    };
    for (const auto& c :
         std::vector<Case>{{{0x3f}, {0x3e}, true, false},
                           {{0x3f}, {0x3e}, false, true},
                           {{0x3f}, {0x4f}, true, false},
                           {{0x3f}, {0x4f}, true, true, false},
                           {{0x3f}, {0x4e}, true, false, false},
                           {{0x3f, 0x3e}, {0xab4e, 0xcd4f}, true, true, false},
                           {{0x3f, 0x3e}, {0xab3e, 0xcd3f}, true, true},
                           {{0x3f, 0x3e}, {0x3e}, true, true},
                           {{0x3e}, {0x3f, 0x3e}, true, true}}) {
        ASSERT_EQ(fake::state.live, 0);
        fake::state = {};
        PeerSide a, b;
        ub_reliability::Options options;
        options.only_parallel = c.only_parallel;
        ASSERT_NO_FATAL_FAILURE(
            a.open(c.local, c.require_scope, true, options));
        ASSERT_NO_FATAL_FAILURE(b.open(c.remote));
        auto& api = *a.adapter;
        a.bound = api.bindJetty(a.jetty, b.info).ok();
        EXPECT_EQ(a.bound, c.allowed);
        EXPECT_EQ(
            api.importRemoteSegment(a.ctx, b.local->descriptor(), {}, a.remote)
                .ok(),
            c.allowed);
        if (!a.bound || !a.remote) continue;
        WorkRequest wr;
        wr.operation = Operation::WRITE;
        wr.local_address = wr.remote_address = 4096;
        wr.length = 32;
        wr.local_segment = a.local;
        wr.remote_segment = a.remote;
        for (size_t n = 0; n < 2; ++n) {
            wr.token = n + 1;
            size_t posted{};
            ASSERT_TRUE(api.post(a.jetty, {wr}, posted).ok());
            ASSERT_EQ(posted, 1u);
            const auto& call = fake::state.calls.at(n);
            const auto& dst = call.tx.rw.dst.sge->tseg->seg.ubva.eid;
            EXPECT_EQ(call.tx.tjetty->id.eid.raw[15], dst.raw[15]);
            if (c.require_scope) {
                const auto mask = c.only_parallel ? 0xff : 0x0f;
                EXPECT_EQ(dst.raw[5] & mask, c.local.at(call.rail - 1) & mask);
            }
            fake::state.finish(n, 32);
            std::vector<Completion> out;
            ASSERT_TRUE(api.poll(a.queue, 1, out).ok());
            ASSERT_EQ(out.size(), 1u);
            EXPECT_EQ(out[0].category, CompletionCategory::SUCCESS);
        }
    }
    EXPECT_EQ(fake::state.live, 0);
}

TEST(PhysicalRouting, PartialBindRetriesOnlyTheFailedPair) {
    for (int error : {ENOENT, EACCES, 0}) {
        ASSERT_EQ(fake::state.live, 0);
        fake::state = {};
        PeerSide client, store;
        ASSERT_NO_FATAL_FAILURE(client.open({1, 1}, true, false));
        ASSERT_NO_FATAL_FAILURE(store.open({1, 1}, true, false));

        // Refuse just store rail 1 -> client rail 2. Successful imports
        // must survive the failure, including the pair visited after it.
        fake::state.import_errors[{1, 2}] = error;
        store.bound = store.adapter->bindJetty(store.jetty, client.info).ok();
        ASSERT_TRUE(store.bound);
        EXPECT_EQ(fake::state.import_attempts, 4u);
        fake::state.import_errors.clear();

        UbBootstrapDesc response;
        response.rm_paths = {store.jetty->boundRmPaths()};
        const auto decoded = nlohmann::json(response).get<UbBootstrapDesc>();
        store.info.rm_paths = decoded.rm_paths.at(0);
        ASSERT_EQ(store.info.rm_paths.size(), 3u);
        auto& api = *client.adapter;
        client.bound = api.bindJetty(client.jetty, store.info).ok();
        ASSERT_TRUE(client.bound);
        ASSERT_EQ(fake::state.import_attempts, 7u);
        // The reverse Segment import on this rejected pair would fail too.
        fake::state.segment_errors[{2, 1}] = error;
        ASSERT_TRUE(api.importRemoteSegment(client.ctx,
                                            store.local->descriptor(), {},
                                            client.remote)
                        .ok());
        WorkRequest wr;
        wr.operation = Operation::WRITE;
        wr.local_address = wr.remote_address = 4096;
        wr.length = 32;
        wr.local_segment = client.local;
        wr.remote_segment = client.remote;
        auto post = [&](size_t i) {
            wr.token = i + 1;
            size_t posted{};
            ASSERT_TRUE(api.post(client.jetty, {wr}, posted).ok());
            ASSERT_EQ(posted, 1u);
        };
        auto complete = [&](size_t i) {
            fake::state.finish(i, 32);
            std::vector<Completion> out;
            ASSERT_TRUE(api.poll(client.queue, 1, out).ok());
            ASSERT_EQ(out.size(), 1u);
            EXPECT_EQ(out[0].category, CompletionCategory::SUCCESS);
        };
        for (size_t i = 0; i < 6; ++i) {
            ASSERT_NO_FATAL_FAILURE(post(i));
            const auto& call = fake::state.calls.at(i);
            EXPECT_FALSE(call.rail == 2 && call.tx.tjetty->id.eid.raw[15] == 1);
            if (i < 5) {
                ASSERT_NO_FATAL_FAILURE(complete(i));
            }
        }

        EXPECT_EQ(fake::state.segment_attempts.count({2, 1}), 0u);
        EXPECT_FALSE(api.unimportRemoteSegment(client.remote).ok());
        fake::state.segment_errors.clear();
        // A WR still pins the old route when the peer recovers.
        ASSERT_TRUE(store.adapter->refreshJetty(store.jetty, client.info).ok());
        store.info.rm_paths = store.jetty->boundRmPaths();
        ASSERT_EQ(store.info.rm_paths.size(), 4u);
        ASSERT_TRUE(api.refreshJetty(client.jetty, store.info).ok());
        EXPECT_EQ(fake::state.import_attempts, 9u);
        ASSERT_NO_FATAL_FAILURE(complete(5));
        ASSERT_TRUE(api.refreshJetty(client.jetty, store.info).ok());
        EXPECT_EQ(fake::state.import_attempts, 9u);
        wr.operation = Operation::READ;
        // Keep the other paths busy so that the recovered path is used.
        for (size_t i = 6; i < 14; ++i) {
            ASSERT_NO_FATAL_FAILURE(post(i));
        }
        for (size_t i = 6; i < 14; ++i) {
            ASSERT_NO_FATAL_FAILURE(complete(i));
        }
        EXPECT_EQ(fake::state.segment_attempts.size(), 4u);
        for (auto& entry : fake::state.segment_attempts)
            EXPECT_EQ(entry.second, 1u);
    }
    EXPECT_EQ(fake::state.live, 0);
}

TEST(PhysicalRouting, SegmentFailureAndReregistrationKeepJetty) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    {
        PeerSide client, store;
        ASSERT_NO_FATAL_FAILURE(client.open({1}, true, false));
        ASSERT_NO_FATAL_FAILURE(store.open({1, 1}, true, false));
        auto& api = *client.adapter;
        client.bound = api.bindJetty(client.jetty, store.info).ok();
        ASSERT_TRUE(client.bound);
        auto prepare = [&] {
            ASSERT_TRUE(api.importRemoteSegment(client.ctx,
                                                store.local->descriptor(), {},
                                                client.remote)
                            .ok());
        };
        ASSERT_NO_FATAL_FAILURE(prepare());
        EXPECT_TRUE(fake::state.segment_attempts.empty());
        auto post = [&](size_t token) {
            WorkRequest wr;
            wr.operation = Operation::READ;
            wr.local_address = wr.remote_address = 4096;
            wr.length = 32;
            wr.local_segment = client.local;
            wr.remote_segment = client.remote;
            wr.token = token;
            size_t posted{};
            ASSERT_TRUE(api.post(client.jetty, {wr}, posted).ok());
            ASSERT_EQ(posted, 1u);
        };
        // A failure on the selected pair must not replay this WR against
        // a different peer, retire the endpoint or cache a null import.
        fake::state.segment_errors[{1, 1}] = ENOENT;
        fake::state.segment_errors[{1, 2}] = ENOENT;
        ASSERT_NO_FATAL_FAILURE(post(1));
        ASSERT_TRUE(fake::state.calls.empty());
        ASSERT_EQ(fake::state.segment_attempts.size(), 1u);
        std::vector<Completion> out;
        ASSERT_TRUE(api.poll(client.queue, 1, out).ok());
        ASSERT_EQ(out.size(), 1u);
        EXPECT_EQ(out[0].token, 1u);
        EXPECT_EQ(out[0].category, CompletionCategory::MEMORY_ERROR);
        EXPECT_TRUE(out[0].not_executed);
        fake::state.segment_errors.clear();
        ASSERT_NO_FATAL_FAILURE(post(2));
        ASSERT_EQ(fake::state.calls.size(), 1u);
        auto old = std::move(client.remote);
        EXPECT_FALSE(api.unimportRemoteSegment(old).ok());
        ASSERT_NO_FATAL_FAILURE(prepare());
        ASSERT_NO_FATAL_FAILURE(post(3));
        ASSERT_EQ(fake::state.calls.size(), 2u);
        EXPECT_NE(fake::state.calls[0].tx.rw.src.sge->tseg,
                  fake::state.calls[1].tx.rw.src.sge->tseg);
        for (size_t i = 0; i < 2; ++i) {
            fake::state.finish(i, 32);
            out.clear();
            ASSERT_TRUE(api.poll(client.queue, 1, out).ok());
            ASSERT_EQ(out.size(), 1u);
            EXPECT_EQ(out[0].category, CompletionCategory::SUCCESS);
            if (!i) EXPECT_TRUE(api.unimportRemoteSegment(old).ok());
        }
        EXPECT_EQ(fake::state.import_attempts, 2u);
    }
    EXPECT_EQ(fake::state.live, 0);
}

TEST(PhysicalRouting, ExpiredDuringSegmentImportDoesNotPostWrite) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    PeerSide client, store;
    ASSERT_NO_FATAL_FAILURE(client.open({1}, true, false));
    ASSERT_NO_FATAL_FAILURE(store.open({1}, true, false));
    auto& api = *client.adapter;
    client.bound = api.bindJetty(client.jetty, store.info).ok();
    ASSERT_TRUE(client.bound);
    ASSERT_TRUE(api.importRemoteSegment(client.ctx, store.local->descriptor(),
                                        {}, client.remote)
                    .ok());
    WorkRequest wr;
    wr.operation = Operation::WRITE;
    wr.token = 1;
    wr.local_address = wr.remote_address = 4096;
    wr.length = 32;
    wr.local_segment = client.local;
    wr.remote_segment = client.remote;
    fake::state.on_segment_import = [] {
        std::this_thread::sleep_for(std::chrono::milliseconds(60));
    };
    size_t posted{};
    wr.deadline_ns = steadyNowNs() + 50000000;
    ASSERT_TRUE(api.post(client.jetty, {wr}, posted).ok());
    fake::state.on_segment_import = nullptr;
    ASSERT_EQ(posted, 1u);
    EXPECT_EQ(fake::state.segment_attempts.size(), 1u);
    EXPECT_TRUE(fake::state.calls.empty());
    std::vector<Completion> out;
    ASSERT_TRUE(api.poll(client.queue, 1, out).ok());
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out[0].category, CompletionCategory::TIMEOUT);
    EXPECT_TRUE(out[0].not_executed);
}

TEST(PhysicalRouting, RegistryKeepsChargesAcrossPublishedVersions) {
    namespace rm = ub_reliability;
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    std::vector<rm::Rail> rails(2);
    for (size_t i = 0; i < rails.size(); ++i) {
        auto& rail = rails[i];
        rail.id = i + 1;
        rail.context = std::make_shared<urma_context_t>();
        rail.context->eid_index = rail.id;
        rail.jfc.depth = rail.jfr.depth = rail.jetty.jfs_cfg.depth = 16;
        rail.jfr.max_sge = rail.jetty.jfs_cfg.max_sge = 1;
        rail.jfr.trans_mode = rail.jetty.jfs_cfg.trans_mode = URMA_TM_RM;
    }
    rm::Options options;
    options.unordered_pool_completions = true;
    auto dev = rm::Device::create(std::move(rails), options);
    ASSERT_TRUE(dev);
    rm::Peer peer;
    peer.incarnation = 42;
    peer.jetty.type = URMA_JETTY;
    peer.jetty.tp_type = URMA_CTP;
    peer.jetty.trans_mode = URMA_TM_RM;
    peer.jetty.jetty_id.id = 7;
    peer.jetty.jetty_id.eid.raw[15] = 8;
    peer.version = {3, 5};
    urma_target_jetty_t *old{}, *alias{}, *other{}, *next{}, *rejected{};
    auto incomplete = peer;
    incomplete.version.topology_epoch = 0;
    EXPECT_EQ(dev->bindPath(rejected, 0, incomplete), EINVAL);
    incomplete = peer;
    incomplete.version.target_epoch = 0;
    EXPECT_EQ(dev->bindPath(rejected, 0, incomplete), EINVAL);
    EXPECT_EQ(dev->bindPath(rejected, 2, peer), EINVAL);
    EXPECT_EQ(rejected, nullptr);
    EXPECT_EQ(fake::state.import_attempts, 0u);
    ASSERT_EQ(dev->bindPath(old, 0, peer), 0);
    auto foreign = peer;
    ++foreign.incarnation;
    EXPECT_EQ(dev->bindPath(old, 0, foreign), ESTALE);
    urma_seg_cfg_t cfg{};
    cfg.va = 1024;
    cfg.len = 128;
    auto* local = dev->registerSegment({cfg, cfg});
    ASSERT_NE(local, nullptr);
    rm::RemoteSegment segment;
    segment.incarnation = peer.incarnation;
    segment.segment.ubva.eid = peer.jetty.jetty_id.eid;
    segment.segment.ubva.va = 4096;
    segment.segment.len = 128;
    segment.context.resize(sizeof(segment.segment));
    std::memcpy(segment.context.data(), &segment.segment,
                sizeof(segment.segment));
    auto mismatch = segment;
    ++mismatch.incarnation;
    EXPECT_FALSE(dev->preparePooledSegment({segment, mismatch}, {0, 1}));
    mismatch = segment;
    ++mismatch.segment.ubva.va;
    EXPECT_FALSE(dev->preparePooledSegment({segment, mismatch}, {0, 1}));
    mismatch.segment.ubva.va = UINT64_MAX;
    EXPECT_FALSE(dev->preparePooledSegment({mismatch}, {0}));
    EXPECT_FALSE(dev->preparePooledSegment({segment}, {}));
    EXPECT_TRUE(fake::state.segment_attempts.empty());
    auto* remote = dev->preparePooledSegment({segment, segment}, {0, 1});
    ASSERT_NE(remote, nullptr);
    urma_sge_t src{1024, 32, local, nullptr};
    urma_sge_t dst{4096, 32, remote, nullptr};
    auto post = [&](urma_target_jetty_t* target, uint64_t token) {
        urma_jfs_wr_t wr{}, *bad{};
        wr.opcode = URMA_OPC_WRITE;
        wr.tjetty = target;
        wr.user_ctx = token;
        wr.flag.bs.complete_enable = 1;
        wr.rw.src = {&src, 1};
        wr.rw.dst = {&dst, 1};
        return dev->postJettySendWr(&wr, &bad);
    };
    ASSERT_EQ(post(old, 1), 0);
    // Two separately bound endpoint views reference one path. A third
    // view uses another local pool and shares only the target pressure.
    // The second endpoint must survive a provider rejecting duplicate
    // imports. Its logical handle pins the existing native receive target.
    fake::state.import_errors[{1, 8}] = EEXIST;
    EXPECT_EQ(dev->bindPath(alias, 0, peer), 0);
    fake::state.import_errors.clear();
    EXPECT_EQ(fake::state.import_attempts, 1u);
    ASSERT_NE(alias, nullptr);
    ASSERT_EQ(dev->bindPath(other, 1, peer), 0);
    EXPECT_EQ(fake::state.import_attempts, 2u);
    auto rows = dev->pathRegistrySnapshot();
    ASSERT_EQ(rows.size(), 2u);
    EXPECT_EQ(rows[0].path_wrs, 1u);
    EXPECT_EQ(rows[0].path_bytes, 32u);
    EXPECT_EQ(rows[1].path_wrs, 0u);
    EXPECT_EQ(rows[1].target_wrs, 1u);
    EXPECT_EQ(rows[1].target_bytes, 32u);

    auto candidate = peer;
    ++candidate.jetty.jetty_id.id;
    const auto attempts = fake::state.import_attempts;
    EXPECT_EQ(dev->bindPath(rejected, 0, candidate), EEXIST);
    candidate.version = {2, 99};
    EXPECT_EQ(dev->bindPath(rejected, 0, candidate), ESTALE);
    // Advancing topology cannot resurrect an older target generation.
    candidate.version = {4, 4};
    EXPECT_EQ(dev->bindPath(rejected, 0, candidate), ESTALE);
    EXPECT_EQ(fake::state.import_attempts, attempts);
    EXPECT_EQ(rejected, nullptr);
    candidate.version = {3, 6};
    fake::state.import_errors[{1, 8}] = ENOENT;
    EXPECT_EQ(dev->bindPath(rejected, 0, candidate), ENOENT);
    EXPECT_EQ(dev->pathState(1, old), rm::PathState::kReady);
    fake::state.import_errors.clear();
    ASSERT_EQ(dev->bindPath(next, 0, candidate), 0);
    EXPECT_EQ(dev->pathState(1, alias), rm::PathState::kRetired);
    EXPECT_EQ(post(alias, 2), ESTALE);
    EXPECT_EQ(fake::state.calls.size(), 1u);
    ASSERT_EQ(post(next, 3), 0);
    EXPECT_EQ(dev->unimportJetty(old), EBUSY);
    EXPECT_EQ(fake::state.target_releases, 0u);
    rows = dev->pathRegistrySnapshot();
    ASSERT_EQ(rows.size(), 3u);
    EXPECT_EQ(rows[0].state, rm::PathState::kRetired);
    EXPECT_EQ(rows[0].path_wrs, 1u);
    EXPECT_EQ(rows[1].version.target_epoch, 6u);
    EXPECT_EQ(rows[1].target_wrs, 1u);
    EXPECT_EQ(rows[2].target_wrs, 1u);
    urma_cr_t cr{};
    fake::state.finish(0, 32);
    ASSERT_EQ(dev->pollJfc(1, &cr), 1);
    EXPECT_EQ(cr.user_ctx, 1u);
    rows = dev->pathRegistrySnapshot();
    ASSERT_EQ(rows.size(), 2u);
    EXPECT_EQ(rows[0].path_wrs, 1u);
    EXPECT_EQ(rows[0].target_bytes, 32u);
    EXPECT_EQ(rows[1].target_wrs, 0u);
    ASSERT_EQ(dev->unimportJetty(old), 0);
    EXPECT_EQ(fake::state.target_releases, 0u);
    ASSERT_EQ(dev->unimportJetty(alias), 0);
    EXPECT_EQ(fake::state.target_releases, 1u);
    const auto imported = fake::state.import_attempts;
    // A topology update alone retains the aggregate charge on the target.
    candidate.version = {4, 6};
    alias = nullptr;
    ASSERT_EQ(dev->bindPath(alias, 0, candidate), 0);
    EXPECT_EQ(fake::state.import_attempts, imported);
    rows = dev->pathRegistrySnapshot();
    ASSERT_EQ(rows.size(), 3u);
    EXPECT_EQ(rows[1].path_wrs, 0u);
    EXPECT_EQ(rows[1].target_wrs, 1u);
    fake::state.finish(1, 32);
    ASSERT_EQ(dev->pollJfc(1, &cr), 1);
    EXPECT_EQ(cr.user_ctx, 3u);
    EXPECT_EQ(dev->pathRegistrySnapshot().front().target_wrs, 0u);
    ASSERT_EQ(dev->reportFault(1), 0);
    EXPECT_EQ(dev->pathState(1, alias), rm::PathState::kFaulted);
    EXPECT_EQ(dev->pathState(2, other), rm::PathState::kReady);
    ASSERT_EQ(dev->reportRecovery(1), 0);
    EXPECT_EQ(dev->pathState(1, alias), rm::PathState::kReady);
    ASSERT_EQ(dev->unimportJetty(alias), 0);
    ASSERT_EQ(dev->unimportJetty(next), 0);
    ASSERT_EQ(dev->unimportJetty(other), 0);
    ASSERT_EQ(dev->pollJfc(1, &cr), 0);
    EXPECT_EQ(dev->bindPath(rejected, 0, peer), ESTALE);
    // A segment may cover a subset of the peer's receive ports. Joining
    // the publications must skip a missing port and retain its healthy peer.
    auto absent = candidate;
    absent.jetty.jetty_id.eid.raw[15] = 9;
    ASSERT_EQ(dev->bindPath(rejected, 0, absent), 0);
    EXPECT_EQ(post(rejected, 4), ESTALE);
    ASSERT_EQ(dev->bindPath(rejected, 0, candidate), 0);
    ASSERT_EQ(post(rejected, 5), 0);
    ASSERT_EQ(fake::state.calls.size(), 3u);
    EXPECT_EQ(fake::state.calls[2].tx.tjetty->id.eid.raw[15], 8);
    fake::state.finish(2, 32);
    ASSERT_EQ(dev->pollJfc(1, &cr), 1);
    EXPECT_EQ(cr.user_ctx, 5u);
    ASSERT_EQ(dev->unimportJetty(rejected), 0);
    EXPECT_EQ(dev->releaseSegment(remote), 0);
    EXPECT_EQ(dev->releaseSegment(local), 0);
    // Closing may be retried. A provider refusal must preserve the handle.
    fake::state.fail_unimport_target = EBUSY;
    EXPECT_EQ(dev->close(), EBUSY);
    EXPECT_GT(fake::state.live, 0);
    EXPECT_EQ(dev->close(), 0);
    EXPECT_EQ(fake::state.live, 0);
}

TEST(PhysicalRouting, ReopeningPeerContextSupersedesEarlierPublication) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    PeerSide client, store;
    ASSERT_NO_FATAL_FAILURE(client.open({1}, true, false));
    ASSERT_NO_FATAL_FAILURE(store.open({1}, true, false));
    auto& api = *client.adapter;
    auto& server = *store.adapter;
    auto first = store.info;
    client.bound = api.bindJetty(client.jetty, first).ok();
    ASSERT_TRUE(client.bound);
    ASSERT_TRUE(server.unregisterLocalSegment(store.local).ok());
    ASSERT_TRUE(server.deleteJetty(store.jetty).ok());
    ASSERT_TRUE(server.deleteJfc(store.queue).ok());
    ASSERT_TRUE(server.closeContext(store.ctx).ok());
    BondingOptions opts;
    opts.transport_mode = TransportMode::kRm;
    ASSERT_TRUE(server.openContext(logicalNic(), opts, store.ctx).ok());
    ASSERT_TRUE(server.createJfc(store.ctx, {}, store.queue).ok());
    ASSERT_TRUE(
        server.createJetty(store.ctx, store.queue, {}, store.jetty).ok());
    ASSERT_TRUE(
        server.exportJettyContext(store.jetty, store.info.context).ok());
    JettyPtr fresh, stale;
    ASSERT_TRUE(api.createJetty(client.ctx, client.queue, {}, fresh).ok());
    ASSERT_TRUE(api.bindJetty(fresh, store.info).ok());
    ASSERT_TRUE(api.createJetty(client.ctx, client.queue, {}, stale).ok());
    const auto imports = fake::state.import_attempts;
    EXPECT_EQ(imports, 2u);
    EXPECT_TRUE(api.refreshJetty(client.jetty, first).IsNeedsRefreshCache());
    EXPECT_FALSE(api.bindJetty(stale, first).ok());
    EXPECT_EQ(fake::state.import_attempts, imports);
    EXPECT_TRUE(api.deleteJetty(stale).ok());
    fake::state.fail_unimport_target = EBUSY;
    EXPECT_TRUE(api.unbindJetty(client.jetty).ok());
    client.bound = false;
    EXPECT_EQ(fake::state.target_releases, 1u);
    // The next unbind retries the failed release of the retired target.
    EXPECT_TRUE(api.unbindJetty(fresh).ok());
    EXPECT_EQ(fake::state.target_releases, 2u);
    EXPECT_TRUE(api.deleteJetty(fresh).ok());
}

TEST(PhysicalRouting, ColdTargetImportDoesNotStopOtherTransfers) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    PeerSide client, warm, cold;
    ASSERT_NO_FATAL_FAILURE(client.open({1}, true, false));
    ASSERT_NO_FATAL_FAILURE(warm.open({1}, true, false));
    ASSERT_NO_FATAL_FAILURE(cold.open({1}, true, false));
    auto& api = *client.adapter;
    client.bound = api.bindJetty(client.jetty, warm.info).ok();
    ASSERT_TRUE(client.bound);
    ASSERT_TRUE(api.importRemoteSegment(client.ctx, warm.local->descriptor(),
                                        {}, client.remote)
                    .ok());
    JettyPtr first, second;
    ASSERT_TRUE(api.createJetty(client.ctx, client.queue, {}, first).ok());
    ASSERT_TRUE(api.createJetty(client.ctx, client.queue, {}, second).ok());
    std::promise<void> started, resume;
    auto gate = resume.get_future().share();
    fake::state.on_target_import = [&] {
        if (fake::state.import_attempts == 2) started.set_value();
        gate.wait();
    };
    auto bind = [&](const JettyPtr& j) {
        return api.bindJetty(j, cold.info).ok();
    };
    auto creator = std::async(std::launch::async, bind, first);
    auto entered = started.get_future().wait_for(std::chrono::seconds(2));
    auto waiter = std::async(std::launch::async, bind, second);
    auto transfer = std::async(std::launch::async, [&] {
        WorkRequest wr;
        wr.operation = Operation::WRITE;
        wr.token = 71;
        wr.local_address = wr.remote_address = 4096;
        wr.length = 32;
        wr.local_segment = client.local;
        wr.remote_segment = client.remote;
        size_t posted{};
        if (!api.post(client.jetty, {wr}, posted).ok() || posted != 1)
            return false;
        fake::state.finish(0, 32);
        std::vector<Completion> completions;
        return api.poll(client.queue, 1, completions).ok() &&
               completions.size() == 1 && completions[0].token == wr.token &&
               completions[0].category == CompletionCategory::SUCCESS;
    });
    const auto completed = transfer.wait_for(std::chrono::seconds(2));
    resume.set_value();
    EXPECT_EQ(entered, std::future_status::ready);
    EXPECT_EQ(completed, std::future_status::ready);
    EXPECT_TRUE(transfer.get());
    EXPECT_TRUE(creator.get());
    EXPECT_TRUE(waiter.get());
    fake::state.on_target_import = {};
    EXPECT_EQ(fake::state.import_attempts, 2u);
    for (auto* j : {&first, &second}) {
        EXPECT_TRUE(api.unbindJetty(*j).ok());
        EXPECT_TRUE(api.deleteJetty(*j).ok());
    }
}

TEST(PhysicalRouting, PooledTargetsSurviveEndpointEvictionUntilContextClose) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    {
        PeerSide a, b;
        ASSERT_NO_FATAL_FAILURE(a.open({1}, true, false));
        ASSERT_NO_FATAL_FAILURE(b.open({1, 1}, true, false));
        auto& api = *a.adapter;
        a.bound = api.bindJetty(a.jetty, b.info).ok();
        ASSERT_TRUE(a.bound);
        auto live = fake::state.live;
        JettyPtr other;
        ASSERT_TRUE(api.createJetty(a.ctx, a.queue, {}, other).ok());
        b.info.same_target = a.jetty;
        ASSERT_TRUE(api.bindJetty(other, b.info).ok());
        ASSERT_EQ(fake::state.import_attempts, 2u);
        ASSERT_TRUE(api.unbindJetty(a.jetty).ok());
        a.bound = false;
        EXPECT_EQ(fake::state.live, live);
        EXPECT_EQ(other->boundRmPaths().size(), 2u);
        ASSERT_TRUE(api.unbindJetty(other).ok());
        EXPECT_EQ(fake::state.live, live);
        EXPECT_EQ(fake::state.target_releases, 0u);
        // Exercise a fresh binding after the path cache has been swept.
        std::vector<Completion> out;
        ASSERT_TRUE(api.poll(a.queue, 1, out).ok());
        b.info.same_target.reset();
        fake::state.import_errors[{1, 1}] = EEXIST;
        fake::state.import_errors[{1, 2}] = EEXIST;
        a.bound = api.bindJetty(a.jetty, b.info).ok();
        EXPECT_TRUE(a.bound);
        EXPECT_EQ(fake::state.import_attempts, 2u);
        fake::state.import_errors.clear();
        EXPECT_TRUE(api.deleteJetty(other).ok());
    }
    EXPECT_EQ(fake::state.target_releases, 2u);
    EXPECT_EQ(fake::state.live, 0);
}

TEST(PhysicalRouting, AllPairsFailedLeavesNoBinding) {
    fake::state = {};
    {
        PeerSide a, b;
        ASSERT_NO_FATAL_FAILURE(a.open({1}, true, false));
        ASSERT_NO_FATAL_FAILURE(b.open({1, 1}, true, false));
        fake::state.import_errors = {{{1, 1}, ENOENT}, {{1, 2}, EACCES}};
        EXPECT_FALSE(a.adapter->bindJetty(a.jetty, b.info).ok());
        EXPECT_TRUE(a.jetty->boundRmPaths().empty());
        EXPECT_EQ(fake::state.import_attempts, 2u);
        fake::state.import_errors.clear();
        a.bound = a.adapter->bindJetty(a.jetty, b.info).ok();
        EXPECT_TRUE(a.bound);
        EXPECT_EQ(fake::state.import_attempts, 4u);
    }
    EXPECT_EQ(fake::state.live, 0);
}

TEST(PhysicalRouting, PerSecondStatsCountCompletionsAcrossWindows) {
    static std::mutex lock;
    static std::condition_variable ready;
    static std::vector<std::string> rows;
    static std::string pool;
    pool.clear();
    rows.clear();
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    ub_reliability::Options options;
    options.background_maintenance = true;
    options.fault_log = [](const char* line) noexcept {
        if (std::strncmp(line, "ub_rm_pool_stats ", 17) == 0) pool = line;
    };
    options.path_stats_log = [](const char* line) noexcept {
        std::lock_guard guard(lock);
        rows.emplace_back(line);
        ready.notify_one();
    };
    {
        PeerSide a, b;
        ASSERT_NO_FATAL_FAILURE(a.open({1, 2}, true, false, options));
        ASSERT_NO_FATAL_FAILURE(b.open({1, 2}, true, false));
        auto& api = *a.adapter;
        a.bound = api.bindJetty(a.jetty, b.info).ok();
        ASSERT_TRUE(a.bound);
        ASSERT_TRUE(
            api.importRemoteSegment(a.ctx, b.local->descriptor(), {}, a.remote)
                .ok());
        WorkRequest wr;
        wr.operation = Operation::WRITE;
        wr.local_address = wr.remote_address = 4096;
        wr.length = 32;
        wr.local_segment = a.local;
        wr.remote_segment = a.remote;
        wr.token = 1;
        size_t posted{};
        ASSERT_TRUE(api.post(a.jetty, {wr}, posted).ok());
        wr.operation = Operation::READ;
        wr.token = 2;
        wr.length = 16;
        ASSERT_TRUE(api.post(a.jetty, {wr}, posted).ok());
        ASSERT_EQ(fake::state.calls.size(), 2u);
        ASSERT_NE(fake::state.calls[0].rail, fake::state.calls[1].rail);
        fake::state.finish(0, 32);
        std::vector<Completion> out;
        ASSERT_TRUE(api.poll(a.queue, 1, out).ok());
        ASSERT_EQ(out.size(), 1u);
        {
            std::unique_lock guard(lock);
            ASSERT_TRUE(ready.wait_for(guard, std::chrono::seconds(5),
                                       [] { return rows.size() >= 4; }));
            auto write = fake::state.calls[0].rail - 1;
            auto read = fake::state.calls[1].rail - 1;
            EXPECT_NE(rows[write].find("ub_rm_path_stats "), std::string::npos);
            auto field = [](const std::string& line, const std::string& name) {
                return std::stod(line.substr(line.find(name) + name.size()));
            };
            const auto ns = field(rows[write], "interval_ns=");
            EXPECT_GE(ns, 1e9);
            EXPECT_NEAR(field(rows[write], "bandwidth_GBps=") * ns, 32, 0.001);
            EXPECT_EQ(field(rows[write], "end_ns="),
                      field(rows[read], "end_ns="));
            EXPECT_NE(rows[write].find("read_bytes=0 write_bytes=32 "),
                      std::string::npos);
            EXPECT_NE(
                rows[write + 2].find("completed_bytes=0 completed_wrs=0 "),
                std::string::npos);
            for (auto i : {read, read + 2}) {
                EXPECT_NE(rows[i].find("completed_bytes=0 "),
                          std::string::npos);
                EXPECT_NE(rows[i].find("inflight_bytes=16 inflight_wrs=1 "),
                          std::string::npos);
            }
        }
        fake::state.finish(1, 16);
        ASSERT_TRUE(api.poll(a.queue, 1, out).ok());
    }
    // The maintenance worker has joined. Its pool snapshot must describe
    // both the desired and actual capacity of the healthy rail.
    EXPECT_NE(pool.find("probe_enabled=0 desired=6 serving=6 "),
              std::string::npos);
    EXPECT_NE(pool.find("faults_total=0 "), std::string::npos);
    EXPECT_NE(rows.back().find("final=1 "), std::string::npos);
    EXPECT_NE(rows.back().find("read_bytes=16 write_bytes=0 "),
              std::string::npos);
    EXPECT_EQ(fake::state.live, 0);
}

TEST(PhysicalRouting, FaultLogDistinguishesProbeEvidenceFromBusinessFailures) {
    static thread_local std::string events;
    for (const auto status :
         {URMA_CR_LOC_ACCESS_ERR, URMA_CR_ACK_TIMEOUT_ERR}) {
        ASSERT_EQ(fake::state.live, 0);
        fake::state = {};
        events.clear();
        ub_reliability::Options options;
        options.probe_interval = std::chrono::milliseconds(0);
        options.fault_log = [](const char* line) noexcept {
            events += line;
            events += '\n';
        };
        PeerSide a, b;
        ASSERT_NO_FATAL_FAILURE(a.open({1}, true, true, options));
        ASSERT_NO_FATAL_FAILURE(b.open({1}));
        auto& api = *a.adapter;
        a.bound = api.bindJetty(a.jetty, b.info).ok();
        ASSERT_TRUE(a.bound);
        ASSERT_TRUE(
            api.importRemoteSegment(a.ctx, b.local->descriptor(), {}, a.remote)
                .ok());
        WorkRequest wr;
        wr.operation = Operation::WRITE;
        wr.local_address = wr.remote_address = 4096;
        wr.length = 32;
        wr.local_segment = a.local;
        wr.remote_segment = a.remote;
        wr.token = 27;
        size_t posted{};
        std::vector<Completion> out;
        ASSERT_TRUE(api.post(a.jetty, {wr}, posted).ok());
        ASSERT_EQ(posted, 1u);
        fake::state.finish(0, 0, URMA_CR_ACK_TIMEOUT_ERR);
        ASSERT_TRUE(api.poll(a.queue, 1, out).ok());
        EXPECT_NE(events.find("source=cqe code=9"), std::string::npos);
        EXPECT_NE(events.find("ub_rm_retire "), std::string::npos);
        EXPECT_NE(events.find("event=post probe_jetty="), std::string::npos);
        EXPECT_EQ(events.find("event=state"), std::string::npos);

        ASSERT_EQ(fake::state.calls.size(), 2u);
        fake::state.finish(1, 1, status);
        ASSERT_TRUE(api.poll(a.queue, 1, out).ok());
        EXPECT_NE(events.find("from=HEALTHY to=ISOLATED"), std::string::npos);
        EXPECT_NE(events.find("event=deleted"), std::string::npos);
        EXPECT_NE(events.find("ub_rm_refill "), std::string::npos);
        ASSERT_EQ(fake::state.calls.size(), 3u);
        // A late success from the previous Jetty cannot prove recovery.
        urma_cr_t late{};
        late.user_ctx = fake::state.calls[1].token;
        late.status = URMA_CR_SUCCESS;
        fake::state.cq[fake::state.calls[2].jfc].push_back(late);
        ASSERT_TRUE(api.poll(a.queue, 1, out).ok());
        EXPECT_NE(events.find("reason=token_mismatch"), std::string::npos);
        EXPECT_EQ(events.find("to=HEALTHY"), std::string::npos);
        fake::state.finish(2, 1);
        ASSERT_TRUE(api.poll(a.queue, 1, out).ok());
        EXPECT_NE(events.find("from=ISOLATED to=HEALTHY status=0"),
                  std::string::npos);
        EXPECT_NE(events.find("isolated_us="), std::string::npos);
    }
}

TEST(PhysicalRouting, MissingProbeAreaDoesNotDisableBusinessTraffic) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    PeerSide a, b;
    ASSERT_NO_FATAL_FAILURE(a.open({0x3f}));
    ASSERT_NO_FATAL_FAILURE(b.open({0x3f}, true, false));
    auto& api = *a.adapter;
    a.bound = api.bindJetty(a.jetty, b.info).ok();
    ASSERT_TRUE(a.bound);
    ASSERT_TRUE(
        api.importRemoteSegment(a.ctx, b.local->descriptor(), {}, a.remote)
            .ok());
    WorkRequest wr;
    wr.operation = Operation::WRITE;
    wr.local_address = wr.remote_address = 4096;
    wr.length = 32;
    wr.local_segment = a.local;
    wr.remote_segment = a.remote;
    wr.token = 27;
    size_t posted = 0;
    ASSERT_TRUE(api.post(a.jetty, {wr}, posted).ok());
    ASSERT_EQ(posted, 1u);
    fake::state.finish(0, 0, URMA_CR_LOC_ACCESS_ERR);
    std::vector<Completion> out;
    ASSERT_TRUE(api.poll(a.queue, 1, out).ok());
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out.front().native_status, 4);
    EXPECT_EQ(fake::state.calls.size(), 1u);
}

class ReliableTransport : public ::testing::TestWithParam<bool> {};

TEST_P(ReliableTransport, TransportSplitsReadWriteAndAggregatesShortTail) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    fake::state.loopback = true;
    // Only a proven zero-acceptance error may be retried on the other rail.
    if (GetParam()) fake::state.reject = EIO;
    auto topology = std::make_shared<Topology>();
    Topology::NicEntry nic{.name = logicalNic().topology_name,
                           .pci_bus_id = "0000:00:00.0",
                           .type = Topology::NIC_UB,
                           .numa_node = 0};
    encodeTopologyDeviceAttributes(logicalNic(), 0, nic.device_attrs);
    topology->nic_list_.push_back(std::move(nic));
    Topology::MemEntry memory;
    memory.name = kWildcardLocation;
    memory.type = Topology::MEM_HOST;
    memory.numa_node = -1;
    memory.device_list[0].push_back(0);
    topology->mem_list_.push_back(std::move(memory));
    auto control = std::make_shared<ControlService>("p2p", "", nullptr);
    uint16_t port = 0;
    ASSERT_TRUE(control->start(port).ok());
    std::string name = "127.0.0.1:" + std::to_string(port);
    ASSERT_TRUE(control->segmentManager()
                    .updateLocal([&](SegmentDesc& seg) {
                        seg.name = seg.rpc_server_addr = name;
                        seg.machine_id = "local";
                        seg.type = SegmentType::Memory;
                        seg.detail = MemorySegmentDesc{};
                        std::get<MemorySegmentDesc>(seg.detail).topology =
                            *topology;
                        return Status::OK();
                    })
                    .ok());

    auto config = std::make_shared<Config>();
    config->set("transports/ub/enable", true);
    config->set("transports/ub/trans_mode", "RM");
    config->set("transports/ub/worker_count", 1);
    config->set("transports/ub/poller_count", 1);
    config->set("transports/ub/jfc_per_context", 2);
    config->set("transports/ub/jetty_per_endpoint", 2);
    config->set("transports/ub/max_endpoints", 16);
    config->set("transports/ub/slice_size", 16);
    config->set("transports/ub/max_slices_per_task", 3);
    std::array<char, 40> src{}, dst{};
    for (size_t i = 0; i < src.size(); ++i) src[i] = char(i + 1);
    const auto expected = src;
    UbTransport transport(reliableAdapter());
    auto status = transport.install(name, control, topology, config);
    ASSERT_TRUE(status.ok()) << status;
    std::vector<BufferDesc> buffers(2);
    buffers[0].addr = reinterpret_cast<uint64_t>(src.data());
    buffers[1].addr = reinterpret_cast<uint64_t>(dst.data());
    for (auto& buf : buffers) {
        buf.length = src.size();
        buf.location = kWildcardLocation;
    }
    MemoryOptions opts;
    opts.perm = kGlobalReadWrite;
    ASSERT_TRUE(transport.addMemoryBuffer(buffers, opts).ok());
    ASSERT_TRUE(control->segmentManager()
                    .updateLocal([&](SegmentDesc& seg) {
                        std::get<MemorySegmentDesc>(seg.detail).buffers =
                            buffers;
                        return Status::OK();
                    })
                    .ok());
    Transport::SubBatchRef batch = nullptr;
    ASSERT_TRUE(transport.allocateSubBatch(batch, 2).ok());
    Request req{Request::WRITE, src.data(), LOCAL_SEGMENT_ID, buffers[1].addr,
                src.size()};
    for (int i = 0; i < 2; ++i) {
        if (i) {
            src.fill(0);
            req.opcode = Request::READ;
        }
        ASSERT_TRUE(transport.submitTransferTasks(batch, {req}).ok());
        TransferStatus result{PENDING, 0};
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(3);
        while (result.s == PENDING &&
               std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(transport.getTransferStatus(batch, i, result).ok());
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_EQ(result.s, COMPLETED);
        EXPECT_EQ(result.transferred_bytes, src.size());
        EXPECT_EQ(dst, expected);
        EXPECT_EQ(src, expected);
    }
    EXPECT_EQ(batch->size(), 2u);
    EXPECT_TRUE(transport.freeSubBatch(batch).ok());
    EXPECT_TRUE(transport.uninstall().ok());
    control.reset();
    const size_t skipped = GetParam() ? 1 : 0;
    // The probe uses a dedicated one-byte WRITE. Count it separately from
    // the six application slices, which may use different physical rails.
    ASSERT_EQ(fake::state.calls.size(), 6u + 2 * skipped);
    ASSERT_EQ(fake::state.lengths.size(), 6u + skipped);
    EXPECT_EQ(fake::state.calls.front().rail, 1u);
    if (skipped) {
        EXPECT_EQ(fake::state.calls[1].rail, 2u);
    }
    size_t business = 0;
    for (size_t i = 0; i < fake::state.lengths.size(); ++i) {
        const auto& call = fake::state.calls[i + skipped];
        if (fake::state.lengths[i] == 1) {
            EXPECT_TRUE(GetParam());
            EXPECT_EQ(call.rail, 1u);
            EXPECT_EQ(call.tx.opcode, URMA_OPC_WRITE);
            EXPECT_NE(call.jfc, fake::state.calls.front().jfc);
            continue;
        }
        EXPECT_EQ(call.tx.opcode,
                  business < 3 ? URMA_OPC_WRITE : URMA_OPC_READ);
        EXPECT_EQ(fake::state.lengths[i], business % 3 == 2 ? 8 : 16);
        ++business;
    }
    EXPECT_EQ(business, 6u);
    EXPECT_EQ(fake::state.non_ctp, 0);
    EXPECT_EQ(fake::state.live, 0);
}

INSTANTIATE_TEST_SUITE_P(Rails, ReliableTransport, ::testing::Bool());

class ReliableDrain : public ::testing::TestWithParam<bool> {};

TEST_P(ReliableDrain, NoReplayOnDrainTimeoutAndOnlyAcceptedPrefixCompletes) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    bool fenced = false;
    ub_reliability::Options options;
    options.drained = [&](auto, auto*, auto*, auto*) { return fenced; };
    if (GetParam()) {
        fake::state.unknown = EIO;
        fake::state.hold_marker = true;
    }
    auto a = reliableAdapter(std::move(options));
    ASSERT_TRUE(a->initialize().ok());
    ContextPtr ctx;
    BondingOptions opts;
    EXPECT_FALSE(a->openContext(logicalNic(), opts, ctx).ok());
    opts.transport_mode = TransportMode::kRm;
    ASSERT_TRUE(a->openContext(logicalNic(), opts, ctx).ok());
    JfcPtr q, other;
    JettyPtr j;
    ASSERT_TRUE(a->createJfc(ctx, {}, q).ok());
    ASSERT_TRUE(a->createJfc(ctx, {}, other).ok());
    ASSERT_TRUE(a->createJetty(ctx, q, {}, j).ok());
    RemoteJettyInfo peer;
    peer.transport_mode = TransportMode::kRm;
    ASSERT_TRUE(a->exportJettyContext(j, peer.context).ok());
    auto bad = peer;
    bad.context.pop_back();
    EXPECT_FALSE(a->bindJetty(j, bad).ok());
    ASSERT_TRUE(a->bindJetty(j, peer).ok());
    WorkRequest wr;
    wr.operation = Operation::WRITE;
    wr.token = 81;
    wr.length = 32;
    wr.local_address = wr.remote_address = 4096;
    ASSERT_TRUE(
        a->registerLocalSegment(ctx, 4096, 128, {}, wr.local_segment).ok());
    auto desc = wr.local_segment->descriptor();
    auto wrong = desc;
    wrong.hex[0] = 'Z';
    EXPECT_FALSE(
        a->importRemoteSegment(ctx, wrong, {}, wr.remote_segment).ok());
    ASSERT_TRUE(a->importRemoteSegment(ctx, desc, {}, wr.remote_segment).ok());
    size_t accepted{};
    if (!GetParam()) {
        // Provider pressure is not evidence of a faulty link. A deferred
        // WR must remain pinned, resume on poll and be delivered once.
        auto deferred = wr;
        deferred.token = 80;
        fake::state.reject = EAGAIN;
        ASSERT_TRUE(a->post(j, {deferred}, accepted).ok());
        ASSERT_EQ(accepted, 1u);
        EXPECT_FALSE(a->unregisterLocalSegment(wr.local_segment).ok());
        std::vector<Completion> early;
        ASSERT_TRUE(a->poll(q, 1, early).ok());
        ASSERT_TRUE(early.empty());
        ASSERT_EQ(fake::state.calls.size(), 2u);
        fake::state.finish(1, 32);
        ASSERT_TRUE(a->poll(q, 1, early).ok());
        ASSERT_EQ(early.size(), 1u);
        EXPECT_EQ(early[0].token, deferred.token);
        EXPECT_EQ(early[0].category, CompletionCategory::SUCCESS);
        // CQE 4 is retryable in the 1113 worker. A successful probe
        // completes only on its private JFC.
        deferred.token = 79;
        const auto imports = fake::state.import_attempts;
        ASSERT_TRUE(a->post(j, {deferred}, accepted).ok());
        fake::state.finish(2, 0, URMA_CR_LOC_ACCESS_ERR);
        ASSERT_TRUE(a->poll(q, 1, early).ok());
        ASSERT_EQ(early.size(), 1u);
        EXPECT_EQ(early[0].native_status, 4);
        EXPECT_EQ(early[0].category, CompletionCategory::REMOTE_PATH_ERROR);
        ASSERT_EQ(fake::state.calls.size(), 4u);
        EXPECT_EQ(fake::state.import_attempts, imports);
        EXPECT_EQ(fake::state.calls[2].tx.tjetty,
                  fake::state.calls[3].tx.tjetty);
        fake::state.finish(3, 1);
        ASSERT_TRUE(a->poll(q, 1, early).ok());
        EXPECT_TRUE(early.empty());
        fake::state.calls.clear();

        // A missing completion on one rail must not block unrelated TENT
        // tokens or hold their physical credits and segment references.
        auto second = wr;
        second.token = 82;
        ASSERT_TRUE(a->post(j, {wr, second}, accepted).ok());
        ASSERT_EQ(accepted, 2u);
        ASSERT_NE(fake::state.calls[0].rail, fake::state.calls[1].rail);
        fake::state.finish(1, 32);
        ASSERT_TRUE(a->poll(q, 2, early).ok());
        EXPECT_EQ(early.size(), 1u);
        if (!early.empty()) {
            EXPECT_EQ(early.front().token, second.token);
        }
        fake::state.finish(0, 32);
        ASSERT_TRUE(a->poll(q, 2, early).ok());
        EXPECT_EQ(early.size(), 1u);
        if (!early.empty()) {
            EXPECT_EQ(early.front().token, wr.token);
        }
        fake::state.calls.clear();
    }
    // The second WR repeats a live TENT token.
    EXPECT_FALSE(a->post(j, {wr, wr}, accepted).ok());
    EXPECT_EQ(accepted, 1u);
    std::vector<Completion> out;
    EXPECT_FALSE(a->quiesceJetty(j, 1, out).ok());
    EXPECT_TRUE(out.empty());
    EXPECT_FALSE(a->unbindJetty(j).ok());
    EXPECT_FALSE(a->unregisterLocalSegment(wr.local_segment).ok());
    EXPECT_FALSE(a->post(j, {wr}, accepted).ok());
    EXPECT_EQ(accepted, 0u);
    const size_t expected_calls = GetParam() ? 2 : 1;
    ASSERT_EQ(fake::state.calls.size(), expected_calls);
    if (GetParam()) {
        EXPECT_EQ(fake::state.calls[1].tx.opcode, URMA_OPC_WRITE);
        EXPECT_NE(fake::state.calls[1].jfc, fake::state.calls[0].jfc);
        fake::state.finish(1, 1);
        fenced = true;
    } else {
        fake::state.finish(0, 32);
    }
    ASSERT_TRUE(a->poll(other, 1, out).ok());
    EXPECT_TRUE(out.empty());
    ASSERT_TRUE(a->quiesceJetty(j, 10, out).ok());
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out[0].token, wr.token);
    EXPECT_EQ(out[0].local_jetty_id, j->id());
    EXPECT_EQ(out[0].category, GetParam() ? CompletionCategory::ENDPOINT_ERROR
                                          : CompletionCategory::SUCCESS);
    EXPECT_EQ(fake::state.calls.size(), expected_calls);
    ASSERT_TRUE(a->poll(q, 1, out).ok());
    EXPECT_TRUE(out.empty());
    EXPECT_TRUE(a->unimportRemoteSegment(wr.remote_segment).ok());
    EXPECT_TRUE(a->unregisterLocalSegment(wr.local_segment).ok());
    EXPECT_TRUE(a->unbindJetty(j).ok());
    EXPECT_TRUE(a->deleteJetty(j).ok());
    EXPECT_TRUE(a->deleteJfc(q).ok());
    EXPECT_TRUE(a->deleteJfc(other).ok());
    EXPECT_TRUE(a->closeContext(ctx).ok());
    EXPECT_TRUE(a->shutdown().ok());
    EXPECT_EQ(fake::state.live, 0);
}

INSTANTIATE_TEST_SUITE_P(Evidence, ReliableDrain, ::testing::Bool());
TEST_F(ConnectedPeers, RejectsForeignAndMissingHandles) {
    auto& api = *sender.adapter;
    JfcPtr q;
    JettyPtr j;
    LocalSegmentPtr local;
    RemoteSegmentPtr remote;
    ContextPtr ctx;
    std::string hex;
    auto invalid = [](const Status& s) {
        EXPECT_TRUE(s.IsInvalidArgument()) << s.ToString();
    };
    invalid(api.closeContext(ctx));
    invalid(api.createJfc(receiver.ctx, {}, q));
    JfcOptions opts;
    opts.enable_completion_events = true;
    invalid(api.createJfc(sender.ctx, opts, q));
    invalid(api.deleteJfc(q));
    invalid(api.deleteJfc(receiver.queue));
    invalid(api.createJetty(receiver.ctx, sender.queue, {}, j));
    invalid(api.createJetty(sender.ctx, q, {}, j));
    invalid(api.exportJettyContext(j, hex));
    invalid(api.bindJetty(j, receiver.info));
    invalid(api.bindJetty(sender.jetty, receiver.info));
    invalid(api.unbindJetty(j));
    invalid(api.deleteJetty(j));
    invalid(api.quiesceJetty(j, 0, out));
    invalid(api.poll(q, 1, out));
    invalid(api.post(j, {wr}, posted));
    invalid(api.unregisterLocalSegment(local));
    invalid(api.unimportRemoteSegment(remote));
    invalid(api.registerLocalSegment(receiver.ctx, 8192, 128, {}, local));
    invalid(api.importRemoteSegment(receiver.ctx, receiver.local->descriptor(),
                                    {}, remote));
}
TEST_F(ConnectedPeers, RejectsRegistrationAndOffsetFailuresWithoutPosting) {
    auto& api = *sender.adapter;
    auto invalid = [](const Status& s) {
        EXPECT_TRUE(s.IsInvalidArgument()) << s.ToString();
    };
    LocalSegmentPtr local;
    JettyPtr j;
    SegmentOptions seg;
    seg.cacheable = true;
    seg.access = SEGMENT_ACCESS_WRITE;
    fake::state.fail_registration = 1;
    EXPECT_TRUE(api.registerLocalSegment(sender.ctx, 8192, 128, seg, local)
                    .IsRdmaError());
    fake::state.fail_registration = 0;
    wr.local_segment.reset();
    invalid(api.post(sender.jetty, {wr}, posted));
    wr.local_segment = sender.local;
    wr.remote_address = 4095;
    EXPECT_TRUE(api.post(sender.jetty, {wr}, posted).IsRdmaError());
    wr.remote_address = 4096 + 129;
    EXPECT_TRUE(api.post(sender.jetty, {wr}, posted).IsRdmaError());
    wr.remote_address = 4096 + 120;
    EXPECT_TRUE(api.post(sender.jetty, {wr}, posted).IsRdmaError());
    wr.remote_address = 4096;
    wr.deadline_ns = 1;
    ASSERT_TRUE(api.post(sender.jetty, {wr}, posted).ok());
    ASSERT_TRUE(api.poll(sender.queue, 1, out).ok());
    ASSERT_EQ(out.size(), 1u);
    EXPECT_TRUE(out[0].not_executed);
    EXPECT_TRUE(fake::state.calls.empty());
    ASSERT_TRUE(api.createJetty(sender.ctx, sender.queue, {}, j).ok());
    auto info = receiver.info;
    info.transport_mode = TransportMode::kRc;
    invalid(api.bindJetty(j, info));
    info = receiver.info;
    info.same_target = j;
    invalid(api.bindJetty(j, info));
    EXPECT_TRUE(api.deleteJetty(j).ok());
}
TEST(PhysicalRouting, RejectsIncompleteDevicesAndUnavailableContexts) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    ub_reliability::Options options;
    EXPECT_FALSE(ub_reliability::makeTentAdapter(logicalNic(), {}, options)
                     ->initialize()
                     .ok());
    for (int i = 0; i < 3; ++i) {
        auto nic = logicalNic();
        if (i == 0) nic.active = false;
        if (i == 1) nic.eid.clear();
        if (i == 2) nic.topology_name.clear();
        EXPECT_FALSE(ub_reliability::makeTentAdapter(
                         nic, {ub_reliability::Rail{}}, options)
                         ->available());
    }
    auto api = reliableAdapter(options, {1});
    JfcPtr q;
    JettyPtr j;
    LocalSegmentPtr l;
    RemoteSegmentPtr r;
    ContextPtr c;
    EXPECT_FALSE(api->closeContext(c).ok());
    EXPECT_FALSE(api->createJfc(c, {}, q).ok());
    EXPECT_FALSE(api->createJetty(c, q, {}, j).ok());
    EXPECT_FALSE(api->registerLocalSegment(c, 1, 1, {}, l).ok());
    EXPECT_FALSE(api->importRemoteSegment(c, {}, {}, r).ok());
    std::vector<Completion> out;
    EXPECT_FALSE(api->poll(q, 1, out).ok());
    BondingOptions opts;
    opts.transport_mode = TransportMode::kRc;
    EXPECT_FALSE(api->openContext(logicalNic(), opts, c).ok());
    opts.transport_mode = TransportMode::kRm;
    EXPECT_FALSE(api->openContext({}, opts, c).ok());
    fake::state.fail_create = 1;
    EXPECT_FALSE(api->openContext(logicalNic(), opts, c).ok());
    fake::state.fail_create = 0;
    EXPECT_EQ(fake::state.live, 0);
}

// The initial publication uses native byte order and two hex digits per byte.
template <typename T>
void overwriteHex(std::string& wire, size_t offset, const T& value) {
    constexpr char digits[] = "0123456789abcdef";
    auto bytes = reinterpret_cast<const unsigned char*>(&value);
    ASSERT_GE(wire.size(), 2 * (offset + sizeof(T)));
    for (size_t i = 0; i < sizeof(T); ++i) {
        wire[2 * (offset + i)] = digits[bytes[i] >> 4];
        wire[2 * (offset + i) + 1] = digits[bytes[i] & 15];
    }
}

TEST(PhysicalRouting, RejectsCorruptedNativeDescriptorsBeforeImport) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    PeerSide local, remote;
    ASSERT_NO_FATAL_FAILURE(local.open({1}));
    ASSERT_NO_FATAL_FAILURE(remote.open({1}));
    auto& api = *local.adapter;
    // Tag, API, incarnation, descriptor count, first descriptor length.
    constexpr size_t apiPos = sizeof(uint32_t),
                     incarnation = apiPos + sizeof(uint64_t),
                     count = incarnation + sizeof(uint64_t),
                     size = count + sizeof(uint32_t),
                     payload = size + sizeof(uint32_t);
    auto rejectJetty = [&](size_t offset, auto value) {
        auto peer = remote.info;
        overwriteHex(peer.context, offset, value);
        EXPECT_TRUE(api.bindJetty(local.jetty, peer).IsInvalidArgument())
            << offset;
    };
    rejectJetty(apiPos, uint64_t{URMA_API_VERSION} + 1);
    rejectJetty(incarnation, uint64_t{0});
    rejectJetty(count, uint32_t{0});
    rejectJetty(count, UINT32_MAX);
    rejectJetty(size, uint32_t{1});
    rejectJetty(size, UINT32_MAX);
    rejectJetty(payload + offsetof(urma_rjetty_t, jetty_id.id), uint32_t{0});
    rejectJetty(payload + offsetof(urma_rjetty_t, type), URMA_JFR);
    rejectJetty(payload + offsetof(urma_rjetty_t, trans_mode), URMA_TM_RC);
    auto area = payload + sizeof(urma_rjetty_t);
    rejectJetty(area, uint32_t{1});
    rejectJetty(area + sizeof(uint32_t) + offsetof(urma_seg_t, ubva.eid),
                uint8_t{0});
    auto rejectSegment = [&](size_t offset, auto value) {
        auto desc = remote.local->descriptor();
        overwriteHex(desc.hex, offset, value);
        EXPECT_TRUE(api.importRemoteSegment(local.ctx, desc, {}, local.remote)
                        .IsInvalidArgument())
            << offset;
        EXPECT_FALSE(local.remote);
    };
    rejectSegment(payload + offsetof(urma_seg_t, len), uint64_t{0});
    rejectSegment(payload + offsetof(urma_seg_t, ubva.va), UINT64_MAX);
    auto desc = remote.local->descriptor();
    overwriteHex(desc.hex, payload + sizeof(urma_seg_t), uint32_t{1});
    desc.hex += "00";
    EXPECT_TRUE(api.importRemoteSegment(local.ctx, desc, {}, local.remote)
                    .IsInvalidArgument());
    EXPECT_EQ(fake::state.import_attempts, 0u);
    EXPECT_TRUE(fake::state.segment_attempts.empty());
}

TEST(PhysicalRouting, JettyAndMemoryRequireTheSameUnambiguousPeerGraph) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    PeerSide remote;
    ASSERT_NO_FATAL_FAILURE(remote.open({1}));
    const std::string eid = "fe80:0000:0001:0000:0000:0000:0000:0001";
    const std::string absent = "fe80:0000:0001:0000:0000:0000:0000:0002";
    using Graph = InstallPlan::PeerGraph;
    const Graph match{{eid, absent}, {{eid}}}, other{{absent}, {{absent}}};
    auto check = [&](std::vector<Graph> graphs, bool allowed) {
        PeerSide side;
        ub_reliability::Options opts;
        opts.require_peer_ports = true;
        ASSERT_NO_FATAL_FAILURE(
            side.open({1}, true, true, opts, std::move(graphs)));
        auto& api = *side.adapter;
        auto status = api.bindJetty(side.jetty, remote.info);
        side.bound = status.ok();
        EXPECT_EQ(side.bound, allowed) << status.ToString();
        status = api.importRemoteSegment(side.ctx, remote.local->descriptor(),
                                         {}, side.remote);
        EXPECT_EQ(status.ok(), allowed) << status.ToString();
        if (!allowed) {
            EXPECT_FALSE(side.remote);
            EXPECT_EQ(fake::state.import_attempts, 0u);
            EXPECT_TRUE(fake::state.segment_attempts.empty());
        }
    };
    check({other}, false);
    check({match, match}, false);
    check({Graph{{eid}, {{eid}, {eid}}}}, false);
    check({Graph{{eid}, {{absent}}}}, false);
    // An omitted optional port does not invalidate the one published path.
    check({other, match}, true);
}

TEST_F(ConnectedPeers, FailedDescriptorExportLeavesReleasableHandles) {
    auto& api = *sender.adapter;
    std::string wire;
    fake::state.failure = fake::Failure::kExportFailed;
    EXPECT_TRUE(api.exportJettyContext(sender.jetty, wire).IsRdmaError());
    EXPECT_TRUE(wire.empty());
    EXPECT_TRUE(api.exportJettyContext(sender.jetty, wire).ok());
    LocalSegmentPtr local;
    fake::state.failure = fake::Failure::kExportNull;
    EXPECT_TRUE(api.registerLocalSegment(sender.ctx, 8192, 128, {}, local)
                    .IsRdmaError());
    ASSERT_TRUE(local);
    EXPECT_TRUE(local->descriptor().hex.empty());
    EXPECT_TRUE(api.unregisterLocalSegment(local).ok());
}

TEST_F(ConnectedPeers, RefreshRejectsReplacedAndWithdrawnPublications) {
    auto& api = *sender.adapter;
    auto different = receiver.info;
    different.context = sender.info.context;
    EXPECT_TRUE(
        api.refreshJetty(sender.jetty, different).IsNeedsRefreshCache());
    auto withdrawn = receiver.info;
    withdrawn.rm_paths = {{"other remote", "other local"}};
    EXPECT_TRUE(
        api.refreshJetty(sender.jetty, withdrawn).IsNeedsRefreshCache());
    EXPECT_TRUE(api.refreshJetty(sender.jetty, receiver.info).ok());
    EXPECT_EQ(fake::state.import_attempts, 1u);
}

TEST(PhysicalRouting, CloseRetriesPendingNativeCleanup) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    for (auto deadline : {0, 1000}) {
        ub_reliability::Options options;
        options.stop_timeout = std::chrono::milliseconds(deadline);
        auto api = reliableAdapter(options, {1}, false);
        ASSERT_TRUE(api->initialize().ok());
        BondingOptions opts;
        opts.transport_mode = TransportMode::kRm;
        ContextPtr ctx, duplicate;
        ASSERT_TRUE(api->openContext(logicalNic(), opts, ctx).ok());
        EXPECT_FALSE(api->openContext(logicalNic(), opts, duplicate).ok());
        fake::state.failure = fake::Failure::kDeleteJetty;
        if (!deadline) {
            EXPECT_TRUE(api->closeContext(ctx).IsRdmaError());
            ASSERT_TRUE(ctx);
            EXPECT_GT(fake::state.live, 0);
        }
        EXPECT_TRUE(api->closeContext(ctx).ok());
        EXPECT_FALSE(ctx);
        EXPECT_EQ(fake::state.failure, fake::Failure::kNone);
        EXPECT_TRUE(api->shutdown().ok());
        EXPECT_EQ(fake::state.live, 0);
    }
}

TEST_F(ConnectedPeers, RejectsForeignMemoryAndStoppedBindings) {
    auto& api = *sender.adapter;
    ASSERT_TRUE(receiver.adapter
                    ->importRemoteSegment(receiver.ctx,
                                          sender.local->descriptor(), {},
                                          receiver.remote)
                    .ok());
    wr.remote_segment = receiver.remote;
    EXPECT_TRUE(api.post(sender.jetty, {wr}, posted).IsInvalidArgument());
    EXPECT_EQ(posted, 0u);
    auto alias = receiver.remote;
    EXPECT_TRUE(api.unimportRemoteSegment(alias).IsInvalidArgument());
    EXPECT_EQ(alias, receiver.remote);
    JettyPtr other;
    ASSERT_TRUE(api.createJetty(sender.ctx, sender.queue, {}, other).ok());
    ASSERT_TRUE(api.bindJetty(other, receiver.info).ok());
    auto info = receiver.info;
    info.same_target = other;
    EXPECT_TRUE(api.refreshJetty(sender.jetty, info).IsInvalidArgument());
    ASSERT_TRUE(api.unbindJetty(other).ok());
    auto stale = other;
    ASSERT_TRUE(api.deleteJetty(other).ok());
    EXPECT_FALSE(stale->valid());
    EXPECT_TRUE(api.unbindJetty(stale).IsInvalidArgument());
    ASSERT_TRUE(api.quiesceJetty(sender.jetty, 0, out).ok());
    EXPECT_TRUE(
        api.refreshJetty(sender.jetty, receiver.info).IsInvalidArgument());
    EXPECT_TRUE(fake::state.calls.empty());
}

TEST_F(ConnectedPeers, RejectAndCompletionForSamePostCannotBeReplayed) {
    wr.operation = Operation::WRITE;
    auto& api = *sender.adapter;
    fake::state.complete_before_reject = true;
    fake::state.reject = EIO;
    ASSERT_TRUE(api.post(sender.jetty, {wr}, posted).ok());
    EXPECT_EQ(posted, 1u);
    for (int i = 0; i < 4 && out.empty(); ++i) {
        ASSERT_TRUE(api.poll(sender.queue, 1, out).ok());
    }
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out.front().token, wr.token);
    EXPECT_TRUE(out.front().execution_unknown);
    EXPECT_FALSE(out.front().not_executed);
    EXPECT_EQ(out.front().category, CompletionCategory::UNKNOWN_ERROR);
    EXPECT_EQ(fake::state.calls.size(), 1u);
}

TEST(PhysicalRouting, FailedOpenReturnsTheContextThatStillOwnsNativeQueues) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    fake::state.fail_create = 2;
    fake::state.failure = fake::Failure::kDeleteJetty;
    auto api = reliableAdapter({}, {1, 2}, false);
    ASSERT_TRUE(api->initialize().ok());
    ContextPtr ctx;
    BondingOptions options;
    options.transport_mode = TransportMode::kRm;
    EXPECT_TRUE(api->openContext(logicalNic(), options, ctx).IsRdmaError());
    ASSERT_TRUE(ctx);
    EXPECT_GT(fake::state.live, 0);
    EXPECT_TRUE(api->shutdown().IsRdmaError());
    EXPECT_TRUE(api->closeContext(ctx).ok());
    EXPECT_TRUE(api->shutdown().ok());
    EXPECT_EQ(fake::state.live, 0);
}

TEST(PhysicalRouting, DirectModeRollsBackPartialImportsAndRetriesUnbind) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    PeerSide local, remote;
    ub_reliability::Options opts;
    opts.pool_enabled = false;
    opts.probe = [](auto) { return URMA_CR_SUCCESS; };
    ASSERT_NO_FATAL_FAILURE(local.open({1, 2}, true, true, opts));
    ASSERT_NO_FATAL_FAILURE(remote.open({1, 2}, true, false, opts));
    auto& api = *local.adapter;
    auto resources = fake::state.live;
    fake::state.import_errors[{2, 2}] = EIO;
    EXPECT_TRUE(api.bindJetty(local.jetty, remote.info).IsRdmaError());
    EXPECT_EQ(fake::state.live, resources);
    fake::state.import_errors.clear();
    local.bound = api.bindJetty(local.jetty, remote.info).ok();
    ASSERT_TRUE(local.bound);
    resources = fake::state.live;
    fake::state.segment_errors[{2, 2}] = EIO;
    const auto& desc = remote.local->descriptor();
    EXPECT_TRUE(api.importRemoteSegment(local.ctx, desc, {}, local.remote)
                    .IsRdmaError());
    EXPECT_FALSE(local.remote);
    EXPECT_EQ(fake::state.live, resources);
    fake::state.segment_errors.clear();
    EXPECT_TRUE(
        api.importRemoteSegment(local.ctx, desc, {}, local.remote).ok());
    fake::state.fail_unimport_target = 1;
    EXPECT_TRUE(api.unbindJetty(local.jetty).IsRdmaError());
    EXPECT_TRUE(api.deleteJetty(local.jetty).IsRdmaError());
    ASSERT_TRUE(api.unbindJetty(local.jetty).ok());
    local.bound = false;
}

TEST(PhysicalRouting, UnknownEidsUseOnlyTheOrderedMapping) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    PeerSide local, remote;
    ASSERT_NO_FATAL_FAILURE(local.open({}, true, false));
    ASSERT_NO_FATAL_FAILURE(remote.open({}, true, false));
    local.bound = local.adapter->bindJetty(local.jetty, remote.info).ok();
    ASSERT_TRUE(local.bound);
    EXPECT_EQ(fake::state.import_attempts, 2u);
    ASSERT_TRUE(local.adapter
                    ->importRemoteSegment(local.ctx, remote.local->descriptor(),
                                          {}, local.remote)
                    .ok());
    EXPECT_EQ(fake::state.segment_attempts.size(), 0u);
}

TEST(PhysicalRouting, ProbeDescriptorFailureDoesNotReplacePreviousPublication) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    PeerSide side;
    ASSERT_NO_FATAL_FAILURE(side.open({1}));
    auto wire = side.info.context;
    fake::state.failure = fake::Failure::kExportSegment;
    EXPECT_TRUE(
        side.adapter->exportJettyContext(side.jetty, wire).IsRdmaError());
    EXPECT_EQ(wire, side.info.context);
}

TEST_F(ConnectedPeers, WaitingTransferMayExpireWithoutANativeRetry) {
    auto& api = *sender.adapter;
    fake::state.reject = EAGAIN;
    wr.deadline_ns = steadyNowNs() + 50000000;
    ASSERT_TRUE(api.post(sender.jetty, {wr}, posted).ok());
    ASSERT_EQ(fake::state.calls.size(), 1u);
    std::this_thread::sleep_until(std::chrono::steady_clock::time_point(
        std::chrono::nanoseconds(wr.deadline_ns)));
    ASSERT_TRUE(api.poll(sender.queue, 1, out).ok());
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out.front().category, CompletionCategory::TIMEOUT);
    EXPECT_TRUE(out.front().not_executed);
    EXPECT_EQ(fake::state.calls.size(), 1u);
}

TEST(PhysicalRouting, QueuedWriteReportsDeferredImportFailure) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    PeerSide local, remote;
    ub_reliability::Options opts;
    opts.send_jettys_per_rail = 1;
    ASSERT_NO_FATAL_FAILURE(local.open({1}, true, false, opts));
    ASSERT_NO_FATAL_FAILURE(remote.open({1}, true, false));
    auto& api = *local.adapter;
    local.bound = api.bindJetty(local.jetty, remote.info).ok();
    ASSERT_TRUE(local.bound);
    const auto& desc = remote.local->descriptor();
    RemoteSegmentPtr second;
    ASSERT_TRUE(
        api.importRemoteSegment(local.ctx, desc, {}, local.remote).ok());
    ASSERT_TRUE(api.importRemoteSegment(local.ctx, desc, {}, second).ok());
    WorkRequest wr;
    wr.operation = Operation::WRITE;
    wr.local_address = wr.remote_address = 4096;
    wr.local_segment = local.local;
    wr.remote_segment = local.remote;
    wr.length = 16;
    wr.token = 11;
    size_t posted{};
    ASSERT_TRUE(api.post(local.jetty, {wr}, posted).ok());
    wr.remote_segment = second;
    wr.token = 12;
    ASSERT_TRUE(api.post(local.jetty, {wr}, posted).ok());
    ASSERT_EQ(fake::state.calls.size(), 1u);
    // Only the queued registration is pinned. An unrelated one may be released.
    RemoteSegmentPtr unused;
    ASSERT_TRUE(api.importRemoteSegment(local.ctx, desc, {}, unused).ok());
    EXPECT_TRUE(api.unimportRemoteSegment(unused).ok());
    fake::state.segment_errors[{1, 1}] = EIO;
    fake::state.finish(0, 16);
    std::vector<Completion> out;
    ASSERT_TRUE(api.poll(local.queue, 2, out).ok());
    ASSERT_EQ(out.size(), 2u);
    EXPECT_EQ(out[0].category, CompletionCategory::SUCCESS);
    EXPECT_EQ(out[1].category, CompletionCategory::MEMORY_ERROR);
    EXPECT_TRUE(out[1].not_executed);
    EXPECT_EQ(out[1].token, 12u);
    EXPECT_EQ(fake::state.calls.size(), 1u);
    EXPECT_TRUE(api.unimportRemoteSegment(second).ok());
}

TEST_F(ConnectedPeers, ForeignPublicationReturnsTokenForRetryAfterRefresh) {
    auto& api = *sender.adapter;
    RemoteSegmentPtr foreign;
    ASSERT_TRUE(api.importRemoteSegment(sender.ctx, sender.local->descriptor(),
                                        {}, foreign)
                    .ok());
    auto stale = wr;
    stale.remote_segment = foreign;
    EXPECT_TRUE(api.post(sender.jetty, {stale}, posted).IsNeedsRefreshCache());
    EXPECT_EQ(posted, 0u);
    EXPECT_TRUE(fake::state.calls.empty());
    EXPECT_TRUE(api.unimportRemoteSegment(foreign).ok());
    ASSERT_TRUE(api.post(sender.jetty, {wr}, posted).ok());
    ASSERT_EQ(posted, 1u);
    ASSERT_EQ(fake::state.calls.size(), 1u);
    fake::state.finish(0, wr.length);
    ASSERT_TRUE(api.poll(sender.queue, 1, out).ok());
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out.front().token, wr.token);
    EXPECT_EQ(out.front().category, CompletionCategory::SUCCESS);
}

TEST_F(ConnectedPeers, RejectsMalformedVersionedRefreshBeforeImport) {
    // A versioned publication inserts the topology epoch before the count
    // and one target epoch before each native descriptor.
    constexpr size_t topology = sizeof(uint32_t) + 2 * sizeof(uint64_t);
    constexpr size_t target = topology + sizeof(uint64_t) + sizeof(uint32_t);
    auto info = receiver.info;
    auto& wire = info.context;
    ASSERT_GT(wire.size(), 2 * (topology + sizeof(uint32_t)));
    overwriteHex(wire, 0, uint32_t{0x55424a04});
    wire.insert(topology * 2, 2 * sizeof(uint64_t), '0');
    wire.insert(target * 2, 2 * sizeof(uint64_t), '0');
    auto& api = *sender.adapter;
    auto reject = [&] {
        EXPECT_TRUE(api.refreshJetty(sender.jetty, info).IsInvalidArgument());
    };
    reject();
    overwriteHex(wire, topology, uint64_t{2});
    reject();
    overwriteHex(wire, target, uint64_t{2});
    EXPECT_TRUE(api.refreshJetty(sender.jetty, info).IsNeedsRefreshCache());
    wire[2 * target] = '!';
    reject();
    wire.resize(topology * 2);
    reject();
    EXPECT_EQ(fake::state.import_attempts, 1u);
}

}  // namespace
}  // namespace mooncake::tent::ub
