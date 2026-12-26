// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "adapter.h"
#include "../tests/fake_urma.h"

#include <gtest/gtest.h>
#include <array>
#include <condition_variable>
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
    const std::vector<uint16_t>& scopes = {}, bool probe = true) {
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
                                           std::move(options));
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
              bool probe = true, ub_reliability::Options options = {}) {
        options.require_same_eid_scope = require_scope;
        adapter = reliableAdapter(options, scopes, probe);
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

TEST(PhysicalRouting, PairsJettyAndSegmentByEidNotOrdinal) {
    struct Case {
        std::vector<uint16_t> local, remote;
        bool require_scope, allowed;
    };
    for (const auto& c :
         std::vector<Case>{{{0x3f}, {0x3e}, true, false},
                           {{0x3f}, {0x3e}, false, true},
                           {{0x3f, 0x3e}, {0xab3e, 0xcd3f}, true, true},
                           {{0x3f, 0x3e}, {0x3e}, true, true},
                           {{0x3e}, {0x3f, 0x3e}, true, true}}) {
        ASSERT_EQ(fake::state.live, 0);
        fake::state = {};
        PeerSide a, b;
        ASSERT_NO_FATAL_FAILURE(a.open(c.local, c.require_scope));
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
                EXPECT_EQ(dst.raw[5], c.local.at(call.rail - 1) & 0xff);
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
    ASSERT_EQ(dev->bindPath(old, 0, peer), 0);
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
    rows.clear();
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    ub_reliability::Options options;
    options.background_maintenance = true;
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
    if (skipped) EXPECT_EQ(fake::state.calls[1].rail, 2u);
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
        if (!early.empty()) EXPECT_EQ(early.front().token, second.token);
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
}  // namespace
}  // namespace mooncake::tent::ub
