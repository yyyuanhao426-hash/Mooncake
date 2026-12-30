// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "fake_urma.h"
#include "../src/internal.h"

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <cstdlib>
#include <future>
#include <string>
#include <thread>

using namespace mooncake::ub_reliability;
using fake::Failure;
using fake::state;

namespace {
#define CHECK(expr)                                                 \
    do {                                                            \
        if (!(expr)) {                                              \
            std::fprintf(stderr, "line %d: %s\n", __LINE__, #expr); \
            std::abort();                                           \
        }                                                           \
    } while (0)

std::vector<Rail> rails() {
    std::vector<Rail> result(2);
    int i = 0;
    for (auto& rail : result) {
        rail.id = ++i;
        rail.context = std::make_shared<urma_context_t>();
        rail.context->eid_index = i;
        rail.jfc.depth = 4;
        rail.jfr.depth = 4;
        rail.jfr.max_sge = 4;
        rail.jfr.trans_mode = URMA_TM_RM;
        rail.jetty.jfs_cfg.depth = 4;
        rail.jetty.jfs_cfg.max_sge = 4;
        rail.jetty.jfs_cfg.trans_mode = URMA_TM_RM;
    }
    return result;
}

struct Fixture {
    bool fenced{};
    int probes{};
    urma_cr_status_t status{URMA_CR_SUCCESS};
    std::unique_ptr<Device> d;
    urma_target_jetty_t* target;
    urma_target_seg_t *local, *remote;
    urma_sge_t buffer[2]{}, peer{};
    urma_jfs_wr_t send{}, *bad{};
    urma_jfr_wr_t recv{}, *bad_rx{};
    urma_cr_t out[8]{};

    Fixture(int timeout_ms = 0, int slots = 1,
            std::vector<Rail> paths = rails(), bool native = false,
            bool pool = true, bool maintain = false, uint32_t reserve = 0,
            Options options = {}, int refill_ms = 0) {
        CHECK(!state.live);
        state = {};
        options.logical_id = 42;
        options.send_jettys_per_rail = slots;
        options.send_timeout = std::chrono::milliseconds(timeout_ms);
        options.probe_interval = std::chrono::milliseconds(0);
        options.native_probe = native;
        options.pool_enabled = pool;
        options.background_maintenance = maintain;
        options.refill_extra = options.replacement_reserve = reserve;
        options.refill_interval = std::chrono::milliseconds(refill_ms);
        if (!native)
            options.probe = [&](PathId) {
                ++probes;
                return status;
            };
        options.drained = [&](auto, auto*, auto*, auto*) { return fenced; };
        const auto count = paths.size();
        d = Device::create(std::move(paths), options);
        CHECK(d && d->jettyIds().size() == count);
        std::vector<Peer> peers(count);
        const auto areas = d->probeSegments();
        std::vector<RemoteSegment> segments(count);
        for (size_t i = 0; i < count; ++i) {
            peers[i].jetty.type = URMA_JETTY;
            peers[i].jetty.trans_mode = URMA_TM_RM;
            peers[i].jetty.jetty_id.id = 101 + i;
            if (native) peers[i].probe_segment = areas[i];
            segments[i].segment.ubva.va = 4096 + 4096 * i;
            segments[i].segment.len = 256;
        }
        target = d->importJetty(peers);
        remote = d->importSegment(segments);
        urma_seg_cfg_t cfg{};
        cfg.va = 1024;
        cfg.len = 256;
        local = d->registerSegment(std::vector<urma_seg_cfg_t>(count, cfg));
        CHECK(local && remote && target &&
              d->descriptors(local).back().token_id == count);
        buffer[0] = {1024, 16, local, nullptr};
        buffer[1] = {1040, 32, local, nullptr};
        peer = {4100, 48, remote, nullptr};
        send.opcode = URMA_OPC_SEND;
        send.flag.bs.complete_enable = 1;
        send.user_ctx = 1;
        send.tjetty = target;
        send.send.src = {buffer, 2};
        recv.src = {buffer, 2};
    }
    void write() {
        send.opcode = URMA_OPC_WRITE;
        send.rw = {};
        send.rw.src = {buffer, 2};
        send.rw.dst = {&peer, 1};
    }
    int post() { return d->postJettySendWr(&send, &bad); }
    int poll() { return d->pollJfc(8, out); }
    ~Fixture() { CHECK(d->close() == 0 && !state.live); }
};

void testYltFifo() {
    Fixture f;
    f.send.send.src = {};
    CHECK(!f.post());
    f.send.send.src = {f.buffer, 1};
    CHECK(!f.post());
    CHECK(state.calls[0].token != state.calls[1].token);
    CHECK(!state.calls[0].tx.send.src.num_sge);
    CHECK(f.send.user_ctx == 1 && f.buffer[0].tseg == f.local);
    CHECK(f.d->releaseSegment(f.local) == EBUSY);
    CHECK(f.d->unimportJetty(f.target) == EBUSY);
    state.finish(1, 16);
    CHECK(!f.poll());
    state.finish(0);
    CHECK(f.poll() == 2);
    CHECK(f.out[0].completion_len == 0 && f.out[1].completion_len == 16);
    CHECK(f.out[0].user_ctx == 1 && f.out[1].user_ctx == 1);
    CHECK(f.d->releaseSegment(f.local) == 0);
    CHECK(f.d->unimportJetty(f.target) == 0);
}

void testCapsuleAndReceive() {
    auto paths = rails();
    paths.front().topology_rank = 5;
    Fixture f(0, 1, std::move(paths));
    CHECK(f.d->activePath() == 2);
    CHECK(f.d->activate(1, 1) == ESTALE);
    f.send.opcode = URMA_OPC_SEND_IMM;
    f.send.send.imm_data = 456;
    f.send.user_ctx = 0x12345678;
    f.send.flag.bs.inline_flag = f.send.flag.bs.fence = 1;
    f.recv.user_ctx = 99;
    CHECK(!f.d->postJfrWr(&f.recv, &f.bad_rx));
    CHECK(!f.post());
    auto& tx = state.calls[1].tx;
    CHECK(tx.flag.bs.inline_flag && tx.flag.bs.fence &&
          tx.send.imm_data == 456);
    CHECK(tx.tjetty->id.id == 102 && tx.send.src.num_sge == 2);
    CHECK(tx.send.src.sge[1].tseg->seg.token_id == 2);
    CHECK(state.calls[0].jfr &&
          state.calls[0].rx.src.sge[0].tseg->seg.token_id == 2);
    state.finish(1);
    CHECK(f.poll() == 1 && f.out[0].user_ctx == 0x12345678 &&
          !f.out[0].flag.bs.s_r);
    CHECK(f.d->activate(1, 2) == EBUSY);
    state.finish(0, 12);
    CHECK(f.poll() == 1 && f.out[0].user_ctx == 99 && f.out[0].flag.bs.s_r);
    CHECK(f.out[0].local_id == 42 && f.out[0].remote_id.id == 101);
    CHECK(f.out[0].imm_data == 123 && f.out[0].completion_len == 12);
    f.send.opcode = URMA_OPC_SEND_INVALIDATE;
    f.send.send.tseg = f.remote;
    CHECK(!f.post());
    CHECK(state.calls[2].tx.send.tseg->seg.ubva.va == 8192);
    state.finish(2);
    CHECK(f.poll() == 1);
}

void testLifoReturns() {
    auto paths = rails();
    paths.resize(1);
    Fixture f(0, 3, paths);
    f.write();
    CHECK(!f.post() && !f.post() && !f.post());
    // Return in CQE order 1, 0, 2. Reuse in order 2, 0, 1.
    state.finish(1);
    state.finish(0);
    state.finish(2);
    CHECK(f.poll() == 3);
    for (size_t i : {2u, 0u, 1u}) {
        CHECK(!f.post());
        CHECK(state.calls.back().jetty == state.calls[i].jetty);
    }
    CHECK(f.post() == EAGAIN);
    for (size_t i : {3u, 4u, 5u}) state.finish(i);
    CHECK(f.poll() == 3);
    state.reject = EAGAIN;
    CHECK(f.post() == EAGAIN);
    CHECK(!f.post() && state.calls.back().jetty == state.calls[5].jetty);
    state.finish(7);
    CHECK(f.poll() == 1);
}

void testNewMemberFollowsReturnedMember() {
    auto paths = rails();
    paths.resize(1);
    Fixture f(0, 2, paths);
    f.write();
    CHECK(!f.post() && !f.post());
    state.finish(0, 0, URMA_CR_ACK_TIMEOUT_ERR);
    state.finish(1);
    CHECK(f.poll() == 2);
    CHECK(!f.poll() && state.resets == 1);
    CHECK(!f.post() && state.calls.back().jetty == state.calls[1].jetty);
    CHECK(!f.post() && state.calls.back().jetty != state.calls[1].jetty);
    state.finish(2);
    state.finish(3);
    CHECK(f.poll() == 2);
}

void testIndependentPoolWorkers(bool stop) {
    using namespace std::chrono_literals;
    std::promise<std::thread::id> deleting, creating;
    std::promise<void> release;
    auto gate = release.get_future().share();
    auto del = deleting.get_future().share();
    auto paths = rails();
    paths.resize(1);
    Fixture f(0, 1, paths, false, true, true, 1);
    f.write();
    CHECK(!f.post());
    // Hold both provider calls. A shared worker or a device lock held
    // across either call would prevent the other one from entering.
    const auto failed = state.calls.front().jetty->jetty_id.id;
    state.on_delete_jetty = [&, first = true]() mutable {
        if (!first) return;
        first = false;
        deleting.set_value(std::this_thread::get_id());
        gate.wait();
    };
    state.on_create_jetty = [&, first = true]() mutable {
        // Force a refill retry while the old slot is still being deleted.
        if (first && !stop) {
            first = false;
            CHECK(del.wait_for(2s) == std::future_status::ready);
            state.fail_create = 1;
            return;
        }
        state.fail_create = 0;
        creating.set_value(std::this_thread::get_id());
        gate.wait();
    };
    state.finish(0, 0, URMA_CR_ACK_TIMEOUT_ERR);
    f.poll();
    auto add = creating.get_future();
    CHECK(del.wait_for(2s) == std::future_status::ready);
    CHECK(add.wait_for(2s) == std::future_status::ready);
    CHECK(del.get() != add.get());
    CHECK(!f.poll());  // The JFC is owned by the deleting worker.
    CHECK(f.post() == EAGAIN);
    if (stop) {
        CHECK(f.d->close() == EBUSY);
        CHECK(f.post() == ESHUTDOWN);
        release.set_value();
        int rc = EBUSY;
        for (int n = 0; n < 2000 && rc == EBUSY; ++n) {
            std::this_thread::sleep_for(1ms);
            f.poll();
            rc = f.d->close();
        }
        CHECK(!rc && !state.live);
        state.on_delete_jetty = {};
        state.on_create_jetty = {};
        return;
    }
    release.set_value();
    int rc = EAGAIN;
    for (int n = 0; n < 2000 && rc == EAGAIN; ++n) {
        std::this_thread::sleep_for(1ms);
        f.poll();
        rc = f.post();
    }
    CHECK(!rc && state.calls.back().jetty->jetty_id.id != failed);
    state.finish(1);
    int completed = 0;
    for (int n = 0; n < 2000 && !completed; ++n) {
        completed = f.poll();
        if (!completed) std::this_thread::sleep_for(1ms);
    }
    CHECK(completed == 1);
    state.on_delete_jetty = {};
    state.on_create_jetty = {};
}

void testPool() {
    auto single = rails();
    single.resize(1);
    Fixture f(0, 4, std::move(single));
    auto message = f.send;
    f.send.opcode = URMA_OPC_WRITE;
    f.send.rw = {};
    f.send.rw.src = {f.buffer, 2};
    f.send.rw.dst = {&f.peer, 1};
    for (int i = 0; i < 4; ++i) {
        f.send.user_ctx = 10 + i;
        CHECK(!f.post());
    }
    CHECK(f.post() == EAGAIN);
    CHECK(state.calls[0].jetty != state.calls[1].jetty);
    CHECK(state.calls[0].jetty != state.calls[2].jetty);
    f.send = message;
    CHECK(f.post() == EAGAIN);
    for (int i = 3; i >= 0; --i) state.finish(i);
    CHECK(f.poll() == 4);
    for (int i = 0; i < 4; ++i) CHECK(f.out[i].user_ctx == uint64_t(10 + i));
    CHECK(!f.post() && state.calls.back().jetty != state.calls[0].jetty);
    state.finish(4);
    CHECK(f.poll() == 1);
}

void testFailoverRanking() {
    auto paths = rails();
    paths[1].topology_rank = 10;
    paths.push_back(paths.front());
    paths.back().id = 3;
    paths.back().context = std::make_shared<urma_context_t>();
    paths.back().context->eid_index = 3;
    Fixture f(0, 1, std::move(paths));
    CHECK(!f.d->reportFault(1));
    CHECK(f.post() == ENETDOWN && state.calls.empty());
    CHECK(f.d->proposedPath() == 3);
    CHECK(f.d->activate(2, 1) == ESTALE);
    f.send.opcode = URMA_OPC_WRITE;
    f.send.rw = {};
    f.send.rw.src = {f.buffer, 2};
    f.send.rw.dst = {&f.peer, 1};
    CHECK(!f.post() && f.d->activePath() == 3);
    CHECK(state.calls.front().rail == 3);
    state.finish(0, 48);
    CHECK(f.poll() == 1 && !f.out[0].status);
}

void testPathStatsReplay() {
    static std::vector<std::string> rows;
    rows.clear();
    {
        Options options;
        options.path_stats_log = [](const char* row) noexcept {
            rows.emplace_back(row);
        };
        Fixture f(0, 2, rails(), false, true, false, 0, options);
        f.write();
        // A rejected WR on rail 1 succeeds on rail 2. The rejection and
        // the probe that isolates rail 1 contribute no completed bytes.
        state.reject = EIO;
        f.status = URMA_CR_LOC_ACCESS_ERR;
        CHECK(!f.post() && state.calls.size() == 2);
        state.finish(1, 48);
        CHECK(f.poll() == 1 && !f.out[0].status);
        state.reject = EAGAIN;
        CHECK(f.post() == EAGAIN);
        CHECK(!f.post());
        state.finish(3, 0, URMA_CR_ACK_TIMEOUT_ERR);
        CHECK(f.poll() == 1 && f.out[0].status);
        CHECK(rows.empty());
    }
    CHECK(rows.size() == 2);
    CHECK(rows[0].find("rail=1 ") != std::string::npos);
    CHECK(rows[0].find("completed_bytes=0 completed_wrs=0 ") !=
          std::string::npos);
    CHECK(rows[0].find("retry_count=0 error_count=1 isolated=1") !=
          std::string::npos);
    CHECK(rows[1].find("rail=2 ") != std::string::npos);
    CHECK(rows[1].find("completed_bytes=48 completed_wrs=1 ") !=
          std::string::npos);
    CHECK(rows[1].find("retry_count=1 error_count=1 ") != std::string::npos);
}

void testOneSided() {
    Fixture f;
    f.send.opcode = URMA_OPC_WRITE;
    f.send.rw = {};
    f.send.rw.src = {f.buffer, 2};
    f.send.rw.dst = {&f.peer, 1};
    state.reject = EIO;
    CHECK(!f.post() && f.d->activePath() == 2);
    CHECK(state.calls.size() == 2 &&
          state.calls[1].tx.rw.dst.sge->addr == 8196);
    CHECK(f.peer.addr == 4100 && f.peer.tseg == f.remote);
    state.finish(1, 48);
    CHECK(f.poll() == 1 && !f.out[0].status);
    f.send.opcode = URMA_OPC_WRITE_IMM;
    f.send.rw.notify_data = 321;
    CHECK(f.post() == ENOTCONN && f.bad == &f.send);
    CHECK(f.d->postJfrWr(&f.recv, &f.bad_rx) == ENOTCONN);
    CHECK(state.calls.size() == 2);
    CHECK(!f.d->activate(f.d->proposedPath(), 1));
    CHECK(!f.post() && state.calls[2].tx.rw.notify_data == 321);
    state.finish(2);
    CHECK(f.poll() == 1);
    f.send.opcode = URMA_OPC_READ;
    std::swap(f.send.rw.src, f.send.rw.dst);
    CHECK(!f.post() && state.calls[3].tx.rw.src.sge->addr == 8196);
    state.finish(3, 4);
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_LOC_LEN_ERR);
}

void testPrefixAndCredits() {
    Fixture f;
    auto invalid = f.send;
    invalid.opcode = URMA_OPC_CAS;
    f.send.next = &invalid;
    f.send.flag.bs.complete_enable = 0;
    CHECK(f.post() == ENOTSUP && f.bad == &invalid);
    CHECK(!state.calls[0].tx.next && state.calls[0].tx.flag.bs.complete_enable);
    f.send.next = nullptr;
    for (int i = 0; i < 3; ++i) CHECK(!f.post());
    CHECK(f.d->postJettyRecvWr(&f.recv, &f.bad_rx) == EAGAIN &&
          f.bad_rx == &f.recv);
    for (int i = 0; i < 4; ++i) state.finish(i);
    CHECK(!f.poll());
    CHECK(!f.d->postJettyRecvWr(&f.recv, &f.bad_rx) && !state.calls[4].jfr);
    state.finish(4, 4);
    CHECK(f.poll() == 1);
    f.send.next = &f.send;
    CHECK(f.post() == ELOOP && f.bad == &f.send);
    f.send.next = nullptr;
    f.buffer[0].addr = 1023;
    CHECK(f.post() == EINVAL && state.calls.size() == 5);
}

void testFaultAndFence() {
    Fixture f;
    state.unknown = EIO;
    CHECK(!f.post() && !f.bad);
    CHECK(f.post() == ENETDOWN && f.bad == &f.send);
    CHECK(!f.poll() && state.flushes == 1);
    CHECK(f.d->releaseSegment(f.local) == EBUSY);
    CHECK(!f.d->proposedPath());
    CHECK(f.d->activate(2, 1) == EBUSY && state.calls.size() == 1);
    f.fenced = true;
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_WR_FLUSH_ERR);
    CHECK(f.d->activate(1, 1) == ENETDOWN);
    const auto proposal = f.d->proposedPath();
    CHECK(proposal == 2);
    CHECK(!f.d->activate(proposal, 1) && f.d->activate(proposal, 1) == ESTALE);
    CHECK(!f.post());
    state.finish(1);
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_SUCCESS);
    CHECK(state.calls.size() == 2);
}

void testStaleProposal() {
    Fixture f;
    CHECK(!f.post());
    state.finish(0);
    CHECK(f.poll() == 1);
    CHECK(!f.d->reportFault(1));
    const auto old = f.d->proposedPath();
    CHECK(old == 2 && f.post() == ENETDOWN);
    CHECK(!f.poll() && !f.probes);
    CHECK(!f.d->reportRecovery(1));
    CHECK(f.d->proposedPath() == 1);
    CHECK(f.d->activate(old, 1) == ESTALE);
    CHECK(!f.d->activate(f.d->proposedPath(), 1));
    CHECK(!f.post() && state.calls.size() == 2 && state.calls.back().rail == 1);
    state.finish(1);
    CHECK(f.poll() == 1);
}

void testRebuild() {
    Fixture f;
    CHECK(!f.post());
    state.poll_error = -EIO;
    CHECK(!f.poll() && f.d->pathState(1) == PathState::kDraining);
    CHECK(f.d->rebuildPath(1) == EBUSY);
    CHECK(f.d->reportRecovery(1) == EBUSY);
    f.fenced = true;
    CHECK(f.poll() == 1 && f.d->pathState(1) == PathState::kRetired);
    CHECK(!f.d->unimportJetty(f.target));
    state.fail_create = 1;
    CHECK(f.d->rebuildPath(1) == EIO && f.d->jettyIds().empty());
    state.fail_create = 0;
    CHECK(!f.d->rebuildPath(1));
    CHECK(f.d->pathState(1) == PathState::kAwaitingPeer);
    CHECK(f.d->activate(1, 2) == ENOTCONN);
    std::vector<Peer> peers(2);
    for (auto& peer : peers) {
        peer.jetty.jetty_id.id = 201;
        peer.jetty.trans_mode = URMA_TM_RM;
        peer.jetty.type = URMA_JETTY;
    }
    f.send.tjetty = f.target = f.d->importJetty(peers);
    CHECK(!f.d->activate(1, 2) && !f.post());
    CHECK(state.calls.back().tx.tjetty->id.id == 201);
    state.finish(0);  // Stale token cannot complete the rebuilt generation.
    CHECK(!f.poll());
    state.finish(1);
    CHECK(f.poll() == 1 && !f.out[0].status);
}

void testDuplicate() {
    Fixture f;
    CHECK(!f.post());
    state.finish(0);
    state.finish(0);
    CHECK(!f.poll() && f.d->pathState(1) == PathState::kDraining);
    f.fenced = true;
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_WR_FLUSH_ERR);
    CHECK(!f.poll());
}

void testStop() {
    Fixture f;
    CHECK(!f.d->postJfrWr(&f.recv, &f.bad_rx));
    CHECK(!f.post());
    CHECK(f.d->close() == EBUSY && f.post() == ESHUTDOWN);
    CHECK(!f.poll() && state.flushes == 2);
    state.finish(1, 0, URMA_CR_WR_FLUSH_ERR);
    CHECK(f.poll() == 1 && !f.out[0].flag.bs.s_r && f.d->close() == EBUSY);
    f.fenced = true;
    CHECK(f.poll() == 1 && f.out[0].flag.bs.s_r &&
          f.out[0].status != URMA_CR_SUCCESS);
}

void testHealth() {
    Fixture f(1);
    CHECK(!f.poll() && f.probes == 0);
    CHECK(!f.d->reportFault(1));
    CHECK(!f.poll() && f.post() == ENETDOWN && !f.probes);
    CHECK(!f.d->reportRecovery(1));
    CHECK(!f.poll() && !f.post());
    std::this_thread::sleep_for(std::chrono::milliseconds(3));
    CHECK(!f.poll() && state.flushes == 1);
    CHECK(f.post() == ENETDOWN);
    state.finish(0);
    CHECK(f.poll() == 1 && !f.out[0].status);
}

static_assert(URMA_CR_LOC_ACCESS_ERR == 4 && URMA_CR_ACK_TIMEOUT_ERR == 9);

void testLiveRoutingAndExclusiveLeases() {
    Fixture f(0, 1);
    f.write();
    // One leased member makes a healthy rail unavailable, even with JFS
    // and JFC credit left. The next WR uses an independently mapped target.
    CHECK(!f.post() && !f.post());
    CHECK(state.calls[0].rail == 1 && state.calls[1].rail == 2);
    CHECK(state.calls[0].tx.rw.dst.sge->addr == 4100);
    CHECK(state.calls[1].tx.rw.dst.sge->addr == 8196);
    CHECK(f.post() == EAGAIN && !f.poll() && !f.probes);
    state.finish(0);
    CHECK(f.poll() == 1 && !f.post());
    CHECK(state.calls.back().jetty == state.calls[0].jetty);
    state.finish(2);
    CHECK(!f.poll());
    state.finish(1);
    CHECK(f.poll() == 2 && f.probes == 0);
}

void testBusinessFailureRequestsVerification() {
    auto paths = rails();
    paths[1].topology_rank = 10;
    Fixture f(0, 2, paths);
    f.write();
    CHECK(!f.poll() && !f.poll() && !f.probes);
    CHECK(!f.post() && !f.post());
    CHECK(state.calls[0].rail == 1 && state.calls[1].rail == 1);
    // Business failures are not probe results. Coalesce errors on one edge.
    f.status = URMA_CR_REM_OPERATION_ERR;
    state.finish(0, 0, URMA_CR_LOC_ACCESS_ERR);
    state.finish(1, 0, URMA_CR_ACK_TIMEOUT_ERR);
    CHECK(f.poll() == 2 && f.probes == 1);
    CHECK(f.d->pathState(1, f.target) == PathState::kReady);
    CHECK(!f.poll() && f.probes == 1);
    CHECK(!f.post() && state.calls.back().rail == 1);
    state.finish(2, 0, URMA_CR_LOC_LEN_ERR);
    CHECK(f.poll() == 1 && f.probes == 1);
    // Fill pressure or an invalid request must not initiate a health sweep.
    state.reject = EAGAIN;
    CHECK(f.post() == EAGAIN && !f.poll() && f.probes == 1);
}

void testNativeProbe(urma_cr_status_t status) {
    auto paths = rails();
    paths[1].topology_rank = 10;
    Fixture f(0, 2, paths, true);
    f.write();
    CHECK(!f.poll() && !f.poll() && state.calls.empty());
    CHECK(!f.post());
    state.finish(0, 0, URMA_CR_ACK_TIMEOUT_ERR);
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_ACK_TIMEOUT_ERR);
    CHECK(state.calls.size() == 2);
    const auto& probe = state.calls[1];
    CHECK(probe.rail == 1 && probe.jfc != state.calls[0].jfc);
    CHECK(probe.tx.opcode == URMA_OPC_WRITE && probe.tx.rw.dst.sge->len == 1);
    CHECK(probe.tx.rw.dst.sge->addr == f.d->probeSegments()[0].ubva.va);
    CHECK(probe.tx.rw.src.sge->addr == f.d->probeSegments()[0].ubva.va + 1);
    CHECK(f.d->pathState(1, f.target) == PathState::kReady);
    // Another business failure while this verification is pending must
    // neither issue another probe nor consume the pending probe as a CQE.
    CHECK(!f.post() && state.calls[2].rail == 1);
    state.finish(2, 0, URMA_CR_WR_FLUSH_ERR);
    CHECK(f.poll() == 1 && state.calls.size() == 3);
    state.finish(1, 1, status);
    CHECK(!f.poll());
    const bool isolates =
        status == URMA_CR_LOC_ACCESS_ERR || status == URMA_CR_ACK_TIMEOUT_ERR;
    if (!isolates) {
        CHECK(f.d->pathState(1, f.target) == PathState::kReady);
        CHECK(!f.poll() && state.calls.size() == 3);
        return;
    }
    CHECK(f.d->pathState(1, f.target) == PathState::kFaulted);
    CHECK(f.d->pathState(1) == PathState::kReady);
    CHECK(f.d->proposedPath() == 2);
    CHECK(state.calls.size() == 4 && state.calls[3].rail == 1);
    auto& recovery = state.calls[3];
    CHECK(recovery.token != state.calls[1].token);
    urma_cr_t late{};
    late.user_ctx = state.calls[1].token;
    late.status = URMA_CR_SUCCESS;
    state.cq[recovery.jfc].push_back(late);
    CHECK(!f.poll() && f.d->pathState(1, f.target) == PathState::kFaulted);
    CHECK(!f.post() && state.calls[4].rail == 2);
    state.finish(4);
    CHECK(f.poll() == 1);
    // Other peers on the same physical NIC keep their independent edges.
    std::vector<Peer> other(2);
    auto areas = f.d->probeSegments();
    for (size_t i = 0; i < other.size(); ++i) {
        other[i].jetty.type = URMA_JETTY;
        other[i].jetty.trans_mode = URMA_TM_RM;
        other[i].jetty.jetty_id.id = 301 + i;
        other[i].probe_segment = areas[i];
    }
    auto* target = f.d->importJetty(other);
    CHECK(target && f.d->pathState(1, target) == PathState::kReady);
    f.send.tjetty = target;
    CHECK(!f.post() && state.calls[5].rail == 1);
    state.finish(5);
    CHECK(f.poll() == 1 && !f.d->unimportJetty(target));
    f.send.tjetty = f.target;
    state.finish(3, 1);
    CHECK(!f.poll() && f.d->pathState(1, f.target) == PathState::kReady);
    CHECK(!f.post() && state.calls[6].rail == 1);
    state.finish(6);
    CHECK(f.poll() == 1 && !f.poll() && state.calls.size() == 7);
}

void testProbeSetupRetries() {
    static std::string events;
    events.clear();
    Options options;
    options.fault_log = [](const char* row) noexcept {
        events += row;
        events += '\n';
    };
    auto paths = rails();
    paths.resize(1);
    Fixture f(0, 2, paths, true, true, false, 0, options);
    f.write();
    CHECK(!f.post());
    state.finish(0, 0, URMA_CR_ACK_TIMEOUT_ERR);
    state.fail_create = 1;
    CHECK(f.poll() == 1 && state.calls.size() == 1);
    CHECK(events.find("event=create_failed") != std::string::npos);
    state.fail_create = 0;
    state.import_errors[{1, 0}] = EAGAIN;
    CHECK(!f.poll() && state.calls.size() == 1);
    CHECK(events.find("event=target_import_failed") != std::string::npos);
    state.import_errors.clear();
    state.segment_errors[{1, 0}] = EAGAIN;
    CHECK(!f.poll() && state.calls.size() == 1);
    CHECK(events.find("event=segment_import_failed") != std::string::npos);
    state.segment_errors.clear();
    state.reject = EAGAIN;
    CHECK(!f.poll() && state.calls.size() == 2);
    CHECK(events.find("acceptance=rejected") != std::string::npos);
    CHECK(f.d->pathState(1, f.target) == PathState::kReady);
    CHECK(!f.poll() && state.calls.size() == 3);
    state.finish(2, 1, URMA_CR_LOC_ACCESS_ERR);
    CHECK(!f.poll() && f.d->pathState(1, f.target) == PathState::kFaulted);
    CHECK(state.calls.size() == 4);
    state.finish(3, 1);
    CHECK(!f.poll() && f.d->pathState(1, f.target) == PathState::kReady);
    CHECK(state.calls.size() == 4);
}

void testProbeConcurrencyLimits() {
    for (auto channel_limit : {1u, 2u}) {
        for (auto peer_limit : {1u, 2u}) {
            Options options;
            options.max_inflight_per_port = channel_limit;
            options.peer_budget = peer_limit;
            auto paths = rails();
            paths.resize(1);
            Fixture f(0, 2, paths, true, true, false, 0, options);
            Peer other{};
            other.jetty.type = URMA_JETTY;
            other.jetty.trans_mode = URMA_TM_RM;
            other.jetty.jetty_id.id = 102;
            other.probe_segment = f.d->probeSegments().front();
            auto* second = f.d->importJetty({other});
            CHECK(second);
            f.write();
            CHECK(!f.post());
            f.send.tjetty = second;
            CHECK(!f.post());
            state.finish(0, 0, URMA_CR_ACK_TIMEOUT_ERR);
            state.finish(1, 0, URMA_CR_ACK_TIMEOUT_ERR);
            const auto concurrent = std::min(channel_limit, peer_limit);
            CHECK(f.poll() == 2 && state.calls.size() == 2 + concurrent);
            CHECK(!f.poll() && state.calls.size() == 2 + concurrent);
            state.finish(2, 1);
            CHECK(!f.poll() && state.calls.size() == 4);
            CHECK((state.calls[2].jetty != state.calls[3].jetty) ==
                  (concurrent == 2));
            state.finish(3, 1);
            CHECK(!f.poll() && state.calls.size() == 4);
            CHECK(f.d->pathState(1, f.target) == PathState::kReady);
            CHECK(f.d->pathState(1, second) == PathState::kReady);
        }
    }
}

void testDeviceRejectsInvalidLimits() {
    using namespace std::chrono_literals;
    auto reject = [](Options options) {
        CHECK(!Device::create(rails(), options));
        CHECK(!state.live);
    };
    Options options;
    options.native_probe = true;
    options.max_inflight_per_port = 0;
    reject(options);
    options.max_inflight_per_port = 1;
    options.peer_budget = 0;
    reject(options);
    options = {};
    options.probe_interval = -1ms;
    reject(options);
    options.probe_interval = 100ms;
    options.probe_timeout = 0ms;
    reject(options);
    options.probe_timeout = 1ms;
    options.probe_backoff_max = 99ms;
    reject(options);
    options = {};
    options.refill_interval = -1ms;
    reject(options);
    options = {};
    options.drain_batch = 0;
    reject(options);
    options = {};
    options.send_jettys_per_rail = 0;
    reject(options);
    options = {};
    options.jfc_reserve = rails().front().jfc.depth;
    reject(options);
}

void testProbePostRejection() {
    using namespace std::chrono_literals;
    Options options;
    options.probe_interval = 10ms;
    options.probe_backoff_max = 35ms;
    options.post_rejection_cap = 2;
    Edge edge{};
    auto now = Clock::time_point{};
    edge.verify = true;
    for (auto delay : {20ms, 35ms}) {
        edge.reject(ProbePost::kRetry, now, options);
        CHECK(edge.verify && !edge.isolated && edge.next == now + delay);
        now = edge.next;
    }
    edge.reject(ProbePost::kRetry, now, options);
    CHECK(!edge.verify && !edge.isolated && edge.rejections == 2);
    CHECK(edge.failures == 0 && edge.next == now + 10ms);

    edge.observe(URMA_CR_ACK_TIMEOUT_ERR, now, options);
    edge.reject(ProbePost::kRejected, now, options);
    CHECK(edge.isolated && edge.failures == 1 && edge.next == now + 35ms);
    edge.observe(URMA_CR_SUCCESS, edge.next, options);
    CHECK(!edge.isolated && edge.failures == 0);
}

void testDeclaredEdgeErrors() {
    const DeclaredEdge a{1, {1}}, b{1, {2}}, c{2, {1}};
    ParamErrorEdgeTracker<DeclaredEdge> disabled(0), immediate(1), tracker(2);
    ConsecutiveErrorTracker<DeclaredEdge> streak(2);
    CHECK(streak.noteError({}));
    CHECK(!streak.noteError(a) && streak.noteError(a) && streak.noteError(a));
    streak.noteSuccess(a);
    CHECK(!streak.noteError(a));
    CHECK(!disabled.noteError(a) && !disabled.invalid(a));
    CHECK(!immediate.noteError({}) && immediate.noteError(a));
    CHECK(!tracker.noteError(a) && !tracker.noteError(b) &&
          !tracker.noteError(c));
    tracker.noteSuccess(a);
    CHECK(!tracker.noteError(a));
    CHECK(tracker.noteError(b) && tracker.noteError(c));
    CHECK(!tracker.invalid(a) && tracker.invalid(b) && tracker.invalid(c));
    tracker.noteSuccess(b);
    CHECK(tracker.invalid(b) && !tracker.noteError(b));
}

void testProviderMemoryErrors() {
    Options options;
    options.param_error_invalidate_threshold = 2;
    Fixture f(0, 2, rails(), false, true, false, 0, options);
    f.write();
    auto complete = [&](urma_cr_status_t status, uint32_t length) {
        CHECK(!f.d->postJettySendWr(&f.send, &f.bad, {0, 1}));
        CHECK(state.calls.back().rail == 1);
        state.finish(state.calls.size() - 1, length, status);
        CHECK(f.poll() == 1 && f.probes == 0);
        CHECK(f.out[0].status ==
              (status == URMA_CR_SUCCESS ? URMA_CR_LOC_LEN_ERR : status));
    };
    complete(URMA_CR_LOC_LEN_ERR, 0);
    // A malformed success yields a local length error but breaks the streak
    // of actual provider memory errors on the declared connection.
    complete(URMA_CR_SUCCESS, 49);
    complete(URMA_CR_LOC_DATA_POISON, 0);
    CHECK(f.d->pathState(1, f.target) == PathState::kReady);
    complete(URMA_CR_LOC_LEN_ERR, 0);
    CHECK(f.d->pathState(1, f.target) == PathState::kFaulted);
    CHECK(f.d->pathState(1) == PathState::kReady);
    CHECK(!f.post() && state.calls.back().rail == 2);
    state.finish(state.calls.size() - 1, 48);
    CHECK(f.poll() == 1 && !f.out[0].status);
}

void testRankedTransferTimings() {
    Fixture f;
    f.write();
    f.d->capturePathTimings(1);
    f.send.user_ctx = 17;
    CHECK(!f.d->postJettySendWr(&f.send, &f.bad, {1, 0}));
    CHECK(state.calls.front().rail == 2);
    state.finish(0, 48);
    CHECK(f.poll() == 1);
    f.send.user_ctx = 18;
    CHECK(!f.d->postJettySendWr(&f.send, &f.bad, {0, 1}));
    CHECK(state.calls.back().rail == 1);
    state.finish(1, 48);
    CHECK(f.poll() == 1);
    auto records = f.d->takePathTimings();
    CHECK(records.size() == 1);
    const auto& record = records.front();
    CHECK(record.cookie == 17 && record.bytes == 48 && !record.read);
    CHECK(record.eid_index == 2 && record.settle_ns >= record.post_ns);
    CHECK(!f.post());
    state.finish(2, 48);
    CHECK(f.poll() == 1 && f.d->takePathTimings().empty());
}

void testInvalidMappings() {
    Fixture f;
    const int live = state.live;
    urma_seg_cfg_t local{};
    local.va = 8192;
    local.len = 128;
    CHECK(!f.d->registerSegment({local}));
    auto mismatch = local;
    mismatch.va += 1;
    CHECK(!f.d->registerSegment({local, mismatch}));
    mismatch = local;
    mismatch.len -= 1;
    CHECK(!f.d->registerSegment({local, mismatch}));
    RemoteSegment remote{};
    remote.segment.len = 128;
    CHECK(!f.d->importSegment({remote}, {2}));
    auto other = remote;
    other.segment.len = 64;
    CHECK(!f.d->importSegment({remote, other}));
    other = remote;
    other.context.resize(1);
    CHECK(!f.d->importSegment({remote, other}));
    CHECK(f.d->descriptors(f.remote).empty());
    CHECK(f.d->exportSegments(f.remote).empty());
    CHECK(state.live == live);
    f.write();
    f.buffer[0].tseg = f.remote;
    CHECK(f.post() == EINVAL && f.bad == &f.send);
    f.buffer[0].tseg = f.local;
    f.peer.tseg = f.local;
    CHECK(f.post() == EINVAL && state.calls.empty());
    f.peer.tseg = f.remote;
    CHECK(!f.post());
    state.finish(0, 48);
    CHECK(f.poll() == 1 && !f.out[0].status);
}

void testStopBlocksNewWork() {
    Fixture f;
    CHECK(f.d->pathState(99) == PathState::kMissing);
    CHECK(f.d->pathState(99, f.target) == PathState::kMissing);
    CHECK(f.d->pathState(1, nullptr) == PathState::kMissing);
    CHECK(f.d->reportFault(99) == ENOENT && f.d->reportRecovery(99) == ENOENT);
    CHECK(f.d->exportJettys().size() == 2);
    f.d->beginStop();
    f.d->beginStop();
    CHECK(!f.d->activePath() && !f.d->proposedPath());
    CHECK(f.d->jettyIds().empty() && f.d->exportJettys().empty());
    CHECK(f.d->probeSegments().empty() && f.d->exportSegments(f.local).empty());
    CHECK(f.d->reportFault(1) == ESHUTDOWN);
    CHECK(f.d->reportRecovery(1) == ESHUTDOWN);
    CHECK(f.d->rebuildPath(1) == ESHUTDOWN && f.d->activate(1, 1) == ESHUTDOWN);
    CHECK(f.post() == ESHUTDOWN && f.bad == &f.send);
    CHECK(f.d->postJfrWr(&f.recv, &f.bad_rx) == ESHUTDOWN &&
          f.bad_rx == &f.recv);
    CHECK(state.calls.empty());
}

void testRecoveryCadence() {
    using namespace std::chrono_literals;
    Options options;
    options.probe_interval = 10ms;
    options.probe_backoff_max = 35ms;
    Edge edge{};
    auto now = Clock::time_point{};
    for (auto delay : {10ms, 20ms, 35ms, 35ms}) {
        edge.observe(URMA_CR_ACK_TIMEOUT_ERR, now, options);
        CHECK(edge.isolated && edge.next == now + delay);
        now = edge.next;
    }
    edge.observe(URMA_CR_LOC_ACCESS_ERR, now, options);
    CHECK(edge.isolated && edge.next == now + 10ms);
    edge.observe(URMA_CR_SUCCESS, edge.next, options);
    CHECK(!edge.isolated && !edge.failures);
    now = edge.next;
    edge.observe(URMA_CR_ACK_TIMEOUT_ERR, now, options);
    CHECK(edge.isolated && edge.next == now + 10ms);
}

void testRecoveryNeedsSuccess() {
    Fixture f(0, 2, rails(), true);
    f.write();
    CHECK(!f.post());
    state.finish(0, 0, URMA_CR_WR_FLUSH_ERR);
    CHECK(f.poll() == 1 && state.calls.size() == 2);
    state.finish(1, 0, URMA_CR_LOC_ACCESS_ERR);
    CHECK(!f.poll() && f.d->pathState(1, f.target) == PathState::kFaulted);
    state.finish(2, 0, URMA_CR_REM_ACCESS_ABORT_ERR);
    CHECK(!f.poll() && f.d->pathState(1, f.target) == PathState::kFaulted);
    // A one-byte WRITE may omit its length, but cannot complete two
    // bytes. A malformed success must not readmit a quarantined edge.
    state.finish(3, 2);
    CHECK(!f.poll() && f.d->pathState(1, f.target) == PathState::kFaulted);
    state.finish(4, 1);
    CHECK(!f.poll() && f.d->pathState(1, f.target) == PathState::kReady);
}

void testExclusiveFence() {
    auto paths = rails();
    paths.resize(1);
    Fixture f(0, 2, paths);
    f.write();
    state.unknown = EIO;
    state.hold_marker = true;
    CHECK(!f.post() && !f.bad);
    CHECK(!f.poll() && state.flushes == 1 && f.probes == 1);
    CHECK(!f.post() && state.calls.size() == 2);
    state.finish(1);
    CHECK(!f.poll());  // Hold the second result for FIFO delivery.
    f.fenced = true;
    CHECK(f.poll() == 2 && f.out[0].status == URMA_CR_WR_FLUSH_ERR);
    CHECK(f.out[1].status == URMA_CR_SUCCESS);
    CHECK(!f.post());
    state.finish(0);
    CHECK(!f.poll());
    state.finish(2);
    CHECK(f.poll() == 1 && state.calls.size() == 3);
}

void testBusinessDeadline() {
    Fixture f(1, 2);
    f.write();
    CHECK(!f.post());
    std::this_thread::sleep_for(std::chrono::milliseconds(3));
    CHECK(!f.poll() && f.probes == 1 && state.flushes == 1);
    CHECK(f.d->releaseSegment(f.local) == EBUSY);
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_WR_FLUSH_ERR);
    CHECK(f.probes == 1 && f.d->pathState(1, f.target) == PathState::kReady);
    state.finish(0);
    CHECK(!f.poll() && state.resets == 1);
}

void testRailFailureDrainsExclusiveMembers() {
    Fixture f(0, 2);
    f.write();
    CHECK(!f.post() && !f.post());
    CHECK(state.calls[0].rail == 1 && state.calls[1].rail == 2);
    state.poll_error = -EIO;
    CHECK(!f.poll() && f.d->pathState(1) == PathState::kDraining);
    state.finish(1);
    // The failed port's flush marker and SQ drain are enough. This host
    // never supplies an external fence. No path probe is needed.
    CHECK(f.poll() == 2 && !f.probes);
    CHECK(f.out[0].status == URMA_CR_WR_FLUSH_ERR);
    CHECK(f.out[1].status == URMA_CR_SUCCESS);
    CHECK(f.d->pathState(1) == PathState::kRetired);
    CHECK(!f.post() && state.calls.back().rail == 2);
    state.finish(2);
    CHECK(f.poll() == 1);
}

void testNativeMemberFence() {
    auto paths = rails();
    paths.resize(1);
    Fixture f(0, 1, paths);
    f.write();
    state.hold_marker = true;
    state.unknown = EIO;
    CHECK(!f.post() && !f.bad);
    CHECK(!f.poll() && state.flushes == 1);
    auto& call = state.calls[0];
    urma_cr_t marker{};
    marker.status = URMA_CR_WR_FLUSH_ERR_DONE;
    marker.local_id = f.d->jettyIds()[0].id;  // Wrong member on this JFC.
    state.cq[call.jfc].push_back(marker);
    CHECK(!f.poll() && !state.resets && f.post() == EAGAIN);
    marker.local_id = call.jetty->jetty_id.id;
    state.cq[call.jfc].push_back(marker);
    state.sq_busy = 1;
    CHECK(!f.poll() && !state.resets && f.post() == EAGAIN);
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_WR_FLUSH_ERR);
    CHECK(!f.poll() && state.resets == 1);
    CHECK(!f.post() && state.calls.size() == 2);
    state.finish(1);
    CHECK(f.poll() == 1);
}

void testReplacementWhileDrainPending() {
    auto paths = rails();
    paths.resize(1);
    Fixture f(0, 1, paths, false, true, false, 1);
    f.write();
    state.hold_marker = true;
    state.unknown = EIO;
    CHECK(!f.post());
    CHECK(!f.poll());
    CHECK(!f.post());
    CHECK(state.calls.size() == 2 &&
          state.calls[0].jetty != state.calls[1].jetty);
    state.finish(1);
    auto& old = state.calls.front();
    urma_cr_t marker{};
    marker.local_id = old.jetty->jetty_id.id;
    marker.status = URMA_CR_WR_FLUSH_ERR_DONE;
    state.cq[old.jfc].push_back(marker);
    CHECK(f.poll() == 2 && f.out[0].status == URMA_CR_WR_FLUSH_ERR &&
          f.out[1].status == URMA_CR_SUCCESS);
    CHECK(!f.poll() && state.resets == 1);
    CHECK(!f.post() && f.post() == EAGAIN);
    state.finish(2);
    CHECK(f.poll() == 1);
}

void testBackgroundRepairRequiresPeerBinding() {
    auto paths = rails();
    paths.resize(1);
    Fixture f(1, 1, paths, false, false, true);
    f.write();
    const auto old = f.d->jettyIds().front().id;
    CHECK(!f.post());
    std::this_thread::sleep_for(std::chrono::milliseconds(3));
    int completed = 0;
    for (int i = 0; i < 1000 && f.d->pathState(1) != PathState::kAwaitingPeer;
         ++i) {
        completed += f.poll();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    completed += f.poll();
    CHECK(completed == 1 && f.d->pathState(1) == PathState::kAwaitingPeer);
    CHECK(f.d->jettyIds().front().id != old && f.post() == ENETDOWN);
    CHECK(!f.d->unimportJetty(f.target));
    Peer peer{};
    peer.jetty.type = URMA_JETTY;
    peer.jetty.trans_mode = URMA_TM_RM;
    peer.jetty.jetty_id.id = 102;
    f.send.tjetty = f.target = f.d->importJetty({peer});
    CHECK(f.target && f.d->pathState(1) == PathState::kReady);
    CHECK(!f.post());
    state.finish(1);
    CHECK(f.poll() == 1);
}

void testRetirementAndRefill() {
    auto paths = rails();
    paths.resize(1);
    Fixture f(0, 2, paths);
    f.write();
    CHECK(!f.post() && !f.post());
    state.fail_create = 1;
    state.finish(0, 0, URMA_CR_ACK_TIMEOUT_ERR);
    CHECK(f.poll() == 1 && f.probes == 1);
    CHECK(f.post() == EAGAIN);
    CHECK(!f.poll() && state.resets == 1 && f.post() == EAGAIN);
    // The other member's token and credit stay active throughout refill.
    state.fail_create = 0;
    CHECK(!f.poll() && !f.post());
    state.finish(2);
    state.finish(1);
    CHECK(f.poll() == 2 && f.probes == 1);
}

void testProbeCloseRequiresProof() {
    Fixture f(0, 2, rails(), true);
    f.write();
    CHECK(!f.post());
    state.finish(0, 0, URMA_CR_ACK_TIMEOUT_ERR);
    CHECK(f.poll() == 1 && state.calls.size() == 2);
    state.hold_marker = true;
    CHECK(f.d->close() == EBUSY);
    CHECK(f.d->close() == EBUSY && state.flushes == 2);
    urma_cr_t marker{};
    marker.status = URMA_CR_WR_FLUSH_ERR_DONE;
    marker.local_id = state.calls[1].jetty->jetty_id.id;
    state.cq[state.calls[1].jfc].push_back(marker);
    state.finish(1, 1);
    CHECK(f.d->close() == 0);
}

void testRollback() {
    state.fail_create = 2;
    CHECK(!Device::create(rails()) && !state.live);
    state = {};
    auto paths = rails();
    paths[1].id = 1;
    CHECK(!Device::create(paths) && !state.live);
    Fixture f;
    int before = state.live;
    state.fail_registration = 2;
    urma_seg_cfg_t cfg{};
    cfg.len = 64;
    CHECK(!f.d->registerSegment({cfg, cfg}) && state.live == before);
    state.reject = EAGAIN;
    CHECK(f.post() == EAGAIN && f.bad == &f.send && state.calls.size() == 1);
}

void testProbeWithoutPool() {
    auto single = rails();
    single.resize(1);
    Fixture f(0, 2, single, true, false);
    f.write();
    CHECK(!f.post() && !f.post() &&
          state.calls[0].jetty == state.calls[1].jetty);
    state.finish(0, 0, URMA_CR_LOC_ACCESS_ERR);
    state.finish(1);
    CHECK(f.poll() == 2 && state.calls.size() == 3);
    state.finish(2, 1, URMA_CR_ACK_TIMEOUT_ERR);
    CHECK(!f.poll() && f.post() == ENETDOWN);
    state.finish(3, 1);
    CHECK(!f.poll() && !f.post());
    state.finish(4);
    CHECK(f.poll() == 1);
}

void testInvalidRailAndProbeConfiguration() {
    auto invalid = [](const auto& change) {
        auto p = rails();
        change(p.back());
        CHECK(!Device::create(p, {}));
        CHECK(!state.live);
    };
    invalid([](Rail& r) { r.id = 0; });
    invalid([](Rail& r) { r.context.reset(); });
    invalid([](Rail& r) { r.jfc.depth = 0; });
    invalid([](Rail& r) { r.jfr.depth = 0; });
    invalid([](Rail& r) { r.jetty.jfs_cfg.depth = 0; });
    invalid([](Rail& r) { r.jfr.trans_mode = URMA_TM_RC; });
    invalid([](Rail& r) { r.jetty.jfs_cfg.trans_mode = URMA_TM_RC; });
    Options options;
    CHECK(!Device::create({}, options));
    options.logical_id = 0;
    CHECK(!Device::create(rails(), options));
    options.logical_id = 1;
    options.native_probe = true;
    options.source_page_size = 1;
    CHECK(!Device::create(rails(), options));
    CHECK(!state.live);
    options.source_page_size = 0;
    auto paths = rails();
    paths.front().probe_enabled = false;
    auto device = Device::create(paths, options);
    CHECK(device && device->probeSegments().size() == 2);
    auto desc = device->exportSegments(nullptr);
    CHECK(desc.size() == 2 && desc[0].empty() && !desc[1].empty());
    CHECK(!device->close());
}

void testInvalidDescriptorsNeverReachProvider() {
    Fixture f;
    CHECK(!f.d->reportRecovery(1));
    CHECK(f.d->pollJfc(0, f.out) == -EINVAL);
    CHECK(f.d->pollJfc(1, nullptr) == -EINVAL);
    CHECK(f.d->postJettySendWr(nullptr, &f.bad) == EINVAL);
    CHECK(f.d->postJettySendWr(&f.send, nullptr) == EINVAL);
    CHECK(f.d->postJfrWr(nullptr, &f.bad_rx) == EINVAL);
    CHECK(f.d->postJfrWr(&f.recv, nullptr) == EINVAL);
    auto send = f.send;
    f.send.flag.bs.has_drv_ext = 1;
    CHECK(f.post() == ENOTSUP);
    f.send = send;
    f.send.flag.bs.db_bypass = 1;
    CHECK(f.post() == ENOTSUP);
    f.send = send;
    f.send.flag.bs.udf = 1;
    CHECK(f.post() == ENOTSUP);
    f.send = send;
    f.send.tjetty = nullptr;
    CHECK(f.post() == EINVAL);
    f.send = send;
    f.send.send.src.sge = nullptr;
    CHECK(f.post() == EINVAL);
    f.send = send;
    f.send.send.src.num_sge = 5;
    CHECK(f.post() == EINVAL);
    f.send = send;
    f.send.opcode = URMA_OPC_SEND_INVALIDATE;
    f.send.send.tseg = f.local;
    CHECK(f.post() == EINVAL);
    f.send.send.tseg = nullptr;
    CHECK(f.post() == EINVAL);
    f.send = send;
    f.buffer[0].tseg = nullptr;
    CHECK(f.post() == EINVAL);
    f.buffer[0].tseg = f.local;
    CHECK(f.d->unimportJetty(nullptr) == EINVAL);
    CHECK(f.d->releaseSegment(nullptr) == EINVAL);
    CHECK(f.d->descriptors(nullptr).empty());
    CHECK(f.d->exportSegments(nullptr).empty());
    CHECK(!f.d->registerSegment({{}, {}}));
    CHECK(!f.d->importSegment({{}, {}}));
    CHECK(!f.d->importJetty({}));
    Peer p{};
    p.jetty.type = URMA_JETTY;
    p.jetty.trans_mode = URMA_TM_RM;
    p.jetty_context.resize(1);
    CHECK(!f.d->importJetty({p}, {0}));
    p.jetty_context.clear();
    p.probe_context.resize(1);
    CHECK(!f.d->importJetty({p}, {0}));
    p.probe_context.clear();
    p.jetty.trans_mode = URMA_TM_RC;
    CHECK(!f.d->importJetty({p}, {0}));
    CHECK(!f.d->importJetty({p}, {0, 1}));
    f.write();
    f.peer.len = 47;
    CHECK(f.post() == EINVAL);
    f.peer.len = 48;
    f.send.rw.dst.num_sge = 2;
    CHECK(f.post() == EINVAL);
    f.send.rw.dst.num_sge = 1;
    f.peer.addr = 4096 + 260;
    CHECK(f.post() == EINVAL);
    f.peer.addr = 4096 + 225;
    CHECK(f.post() == EINVAL);
    f.peer.addr = 4100;
    CHECK(state.calls.empty());
    CHECK(!f.d->unimportJetty(f.target));
    CHECK(f.d->rebuildPath(1) == EINVAL);
    CHECK(f.d->rebuildPath(99) == ENOENT);
    CHECK(!f.d->close());
    CHECK(f.d->pollJfc(1, f.out) == -ESHUTDOWN);
}

void testSegmentAndTargetPublicationsInDifferentOrder() {
    Fixture f;
    f.write();
    std::vector<RemoteSegment> remote(2);
    remote[0].segment.ubva.va = 4096;
    remote[1].segment.ubva.va = 8192;
    for (auto& m : remote) m.segment.len = 256;
    f.peer.tseg = f.d->importSegment(remote, {1, 0});
    CHECK(f.peer.tseg && !f.post());
    CHECK(state.calls[0].tx.rw.dst.sge->addr == 8196);
    state.finish(0, 48);
    CHECK(f.poll() == 1);
    remote.front().incarnation = 9;
    f.peer.tseg = f.d->importSegment(remote, {1, 0});
    CHECK(f.peer.tseg && f.post() == ESTALE);
    remote.front().incarnation = 0;
    for (auto& m : remote) m.segment.ubva.eid.raw[15] = 42;
    f.peer.tseg = f.d->importSegment(remote, {1, 0});
    CHECK(f.peer.tseg && f.post() == ESTALE);
}

void testFaultWhileWriteIsOutstanding() {
    Fixture f;
    f.write();
    CHECK(f.d->activate(99, 1) == ENOENT);
    CHECK(!f.post());
    CHECK(!f.d->reportFault(1));
    CHECK(f.d->pathState(1, f.target) == PathState::kDraining);
    f.fenced = true;
    const int first = f.poll();
    CHECK(first >= 0 && first + f.poll() == 1);
    CHECK(f.out[0].status != URMA_CR_SUCCESS);
}

void testRetryableNativeCleanup() {
    for (auto step :
         {Failure::kCreateJfc, Failure::kCreateJfr, Failure::kAllocateToken}) {
        CHECK(!state.live);
        state = {};
        Options options;
        options.native_probe = true;
        options.native_descriptors = true;
        state.failure = step;
        CHECK(!Device::create(rails(), options));
        CHECK(!state.live && state.failure == Failure::kNone);
    }
    for (auto step :
         {Failure::kDeleteJfc, Failure::kDeleteJfr, Failure::kDeleteJetty,
          Failure::kUnregisterSegment, Failure::kFreeToken}) {
        CHECK(!state.live);
        state = {};
        Options options;
        options.native_probe = true;
        options.native_descriptors = true;
        auto device = Device::create(rails(), options);
        CHECK(device);
        state.failure = step;
        CHECK(device->close() == EBUSY);
        CHECK(state.failure == Failure::kNone);
        CHECK(!device->close() && !state.live);
    }
    {
        CHECK(!state.live);
        state = {};
        state.fail_create = 2;
        state.failure = Failure::kDeleteJetty;
        std::unique_ptr<Device> failed;
        CHECK(!Device::create(rails(), {}, &failed));
        CHECK(failed && !failed->close() && !state.live);
        state = {};
    }
}

void testProviderDescriptorValidation() {
    Fixture f;
    for (auto step : {Failure::kExportFailed, Failure::kExportNull,
                      Failure::kExportShort, Failure::kExportOversize}) {
        state.failure = step;
        CHECK(f.d->exportJettys().empty());
        CHECK(state.failure == Failure::kNone);
        state.failure = step;
        CHECK(f.d->exportSegments(f.local).empty());
        CHECK(state.failure == Failure::kNone);
    }
    CHECK(f.d->exportJettys().size() == 2);
    state.failure = Failure::kUnimportSegment;
    CHECK(f.d->releaseSegment(f.remote) == EBUSY);
    CHECK(!f.d->releaseSegment(f.remote));
    state.failure = Failure::kUnregisterSegment;
    CHECK(f.d->releaseSegment(f.local) == EBUSY);
    CHECK(f.d->descriptors(f.local).empty());
    CHECK(!f.d->releaseSegment(f.local));
    state.fail_unimport_target = 1;
    CHECK(f.d->unimportJetty(f.target) == EBUSY);
    CHECK(f.d->pathState(1, f.target) == PathState::kMissing);
    CHECK(!f.d->unimportJetty(f.target));
}

void testQuarantineAfterFailedRetirement() {
    for (auto step : {Failure::kDeleteJetty, Failure::kResetJetty}) {
        static std::string events;
        events.clear();
        Options options;
        options.fault_log = [](const char* row) noexcept {
            events += row;
            events += "\n";
        };
        Fixture f(0, 2, rails(), false, true, false, 0, options);
        f.write();
        CHECK(!f.post());
        state.finish(0, 0, URMA_CR_LOC_LEN_ERR);
        state.failure = step;
        CHECK(f.poll() == 1);
        for (int i = 0; i < 3 && state.failure != Failure::kNone; ++i)
            CHECK(!f.poll());
        CHECK(state.failure == Failure::kNone &&
              events.find("event=quarantined") != std::string::npos);
        for (int i = 0; i < 3; ++i) CHECK(!f.poll());
        CHECK(!f.post());
        state.finish(1, 48);
        CHECK(f.poll() == 1);
    }
}

void testImportRacingFaultOrStop() {
    for (bool stopping : {false, true}) {
        CHECK(!state.live);
        state = {};
        Options options;
        options.unordered_pool_completions = true;
        auto device = Device::create(rails(), options);
        CHECK(device);
        Peer peer{};
        peer.incarnation = 8;
        peer.version = {1, 1};
        peer.jetty.jetty_id.id = 3;
        peer.jetty.type = URMA_JETTY;
        peer.jetty.trans_mode = URMA_TM_RM;
        urma_target_jetty_t* handle = nullptr;
        state.on_target_import = [&] {
            if (stopping)
                device->beginStop();
            else
                CHECK(!device->reportFault(1));
        };
        if (stopping) state.fail_unimport_target = 1;
        CHECK(device->bindPath(handle, 0, peer) == (stopping ? ESHUTDOWN : 0));
        if (!stopping) {
            CHECK(handle &&
                  device->pathState(1, handle) == PathState::kFaulted);
            CHECK(!device->unimportJetty(handle));
            handle = nullptr;
        }
        state.on_target_import = {};
        CHECK(!handle && !device->close() && !state.live);
    }
}

void testProbeConfirmationFailures() {
    enum Scenario {
        Invalid,
        DuplicateTarget,
        UnknownPost,
        PollError,
        DuplicateCompletion,
        Timeout,
        BusyRelease
    };
    for (auto mode : {Invalid, DuplicateTarget, UnknownPost, PollError,
                      DuplicateCompletion, Timeout, BusyRelease}) {
        CHECK(!state.live);
        state = {};
        Options options;
        options.native_probe = true;
        options.native_descriptors = true;
        ProbeChannel ch;
        CHECK(ch.init(rails().front(), options));
        auto path = std::make_shared<Edge>();
        path->peer.jetty.type = URMA_JETTY;
        path->peer.jetty.trans_mode = URMA_TM_RM;
        auto now = Clock::now();
        CHECK(ch.start(path, now, options, ch.local) == ProbePost::kRejected);
        path->peer.probe_segment = ch.local->seg;
        CHECK(ch.start(nullptr, now, options, ch.local) ==
              ProbePost::kRejected);
        CHECK(ch.start(path, now, options, nullptr) == ProbePost::kRejected);
        if (mode == Invalid || mode == DuplicateTarget) {
            state.reject = mode == Invalid ? EINVAL : EEXIST;
            CHECK(ch.start(path, now, options, ch.local) ==
                  ProbePost::kRejected);
        } else {
            if (mode == UnknownPost) state.unknown = EIO;
            CHECK(ch.start(path, now, options, ch.local) ==
                  ProbePost::kStarted);
            CHECK(ch.start(path, now, options, ch.local) == ProbePost::kRetry);
            CHECK(ch.releaseRemote() == EBUSY);
            if (mode == PollError) state.poll_error = -EIO;
            if (mode == DuplicateCompletion) {
                state.finish(0, 1);
                state.finish(0, 1);
            }
            if (mode == Timeout) now = ch.deadline;
            if (mode == BusyRelease) {
                state.finish(0, 1);
                state.fail_unimport_target = 1;
            }
            ch.poll(now, options, false);
            for (int i = 0; i < 4 && ch.in_flight; ++i)
                ch.poll(now, options, false);
            CHECK(!ch.in_flight);
            // Neither an ambiguous completion nor a timeout proves a link
            // failure.
            CHECK(!path->isolated && !path->failures);
            if (mode != BusyRelease) CHECK(ch.reset);
        }
        CHECK(!ch.release() && !state.live);
    }
}

void testRepeatedProbeErrorsAndStaleConfirmations() {
    CHECK(!state.live);
    state = {};
    Options opts;
    opts.native_probe = true;
    opts.native_descriptors = true;
    opts.probe_retire_interval = 3;
    opts.fault_log = [](const char*) noexcept {};
    ProbeChannel channel;
    CHECK(channel.init(rails().front(), opts));
    auto path = std::make_shared<Edge>();
    path->peer.jetty.type = URMA_JETTY;
    path->peer.jetty.trans_mode = URMA_TM_RM;
    path->peer.probe_segment = channel.local->seg;
    auto now = Clock::now();
    auto start = [&] { return channel.start(path, now, opts, channel.local); };
    path->versioned = true;
    path->retired = true;
    CHECK(start() == ProbePost::kRejected);
    path->retired = false;
    CHECK(start() == ProbePost::kRejected);
    path->versioned = false;
    auto confirm = [&](urma_cr_status_t status) {
        CHECK(start() == ProbePost::kStarted);
        auto n = state.calls.size() - 1;
        state.finish(n, 0, URMA_CR_WR_SUSPEND_DONE);
        state.finish(n, 0, URMA_CR_WR_FLUSH_ERR_DONE);
        state.finish(n, 1, URMA_CR_SUCCESS);
        state.cq[state.calls[n].jfc].back().flag.bs.s_r = 1;
        channel.poll(now, opts, false);
        CHECK(channel.in_flight);
        state.finish(n, 1, status);
        channel.poll(now, opts, false);
        CHECK(!channel.in_flight);
        now = path->next;
    };
    confirm(URMA_CR_LOC_ACCESS_ERR);
    CHECK(path->isolated && channel.reset && path->failures == 1);
    state.failure = Failure::kDeleteJetty;
    CHECK(start() == ProbePost::kRetry);
    confirm(URMA_CR_LOC_ACCESS_ERR);
    CHECK(path->isolated && !channel.reset && path->failures == 2);
    confirm(URMA_CR_LOC_ACCESS_ERR);
    CHECK(path->isolated && channel.reset && path->failures == 3);
    confirm(URMA_CR_SUCCESS);
    CHECK(!path->isolated && !path->failures && !channel.reset);
    confirm(URMA_CR_ACK_TIMEOUT_ERR);
    CHECK(path->isolated && channel.reset);
    confirm(URMA_CR_LOC_LEN_ERR);
    CHECK(path->isolated && path->failures == 1);
    CHECK(!channel.release() && !state.live);
}

void testConflictingPathPublications() {
    CHECK(!state.live);
    state = {};
    Options opts;
    opts.unordered_pool_completions = true;
    auto device = Device::create(rails(), opts);
    CHECK(device);
    Peer first{};
    first.incarnation = 7;
    first.version = {2, 3};
    first.jetty.jetty_id.id = 1;
    first.jetty.type = URMA_JETTY;
    first.jetty.trans_mode = URMA_TM_RM;
    first.jetty.tp_type = URMA_CTP;
    urma_target_jetty_t* handle = nullptr;
    CHECK(device->bindPath(handle, 2, first) == EINVAL);
    CHECK(!device->bindPath(handle, 0, first) && handle);
    auto changed = [&](auto mutate, int error) {
        Peer next = first;
        mutate(next);
        auto* previous = handle;
        CHECK(device->bindPath(handle, 0, next) == error);
        CHECK(handle == previous && !device->bindPath(handle, 0, first));
        CHECK(state.import_attempts == 1);
    };
    changed([](Peer& p) { p.incarnation = 0; }, EINVAL);
    changed([](Peer& p) { ++p.incarnation; }, ESTALE);
    changed([](Peer& p) { p.jetty.trans_mode = URMA_TM_RC; }, EINVAL);
    changed([](Peer& p) { ++p.jetty.jetty_id.uasid; }, EEXIST);
    changed([](Peer& p) { ++p.token.token; }, EEXIST);
    changed([](Peer& p) { p.jetty.tp_type = URMA_RTP; }, EEXIST);
    changed([](Peer& p) { p.jetty_context.resize(sizeof(urma_rjetty_t)); },
            EEXIST);
    changed([](Peer& p) { p.probe_context.resize(sizeof(urma_seg_t)); },
            EEXIST);
    changed([](Peer& p) { ++p.probe_segment.ubva.va; }, EEXIST);
    changed([](Peer& p) { ++p.probe_segment.token_id; }, EEXIST);
    changed(
        [](Peer& p) {
            ++p.version.topology_epoch;
            ++p.jetty.jetty_id.id;
        },
        EEXIST);
    changed(
        [](Peer& p) {
            ++p.version.topology_epoch;
            p.jetty_context.resize(sizeof(urma_rjetty_t));
        },
        EEXIST);
    CHECK(!device->unimportJetty(handle));
    CHECK(!device->close() && !state.live);
}

void testPooledMemoryRequiresConsistentPublications() {
    CHECK(!state.live);
    state = {};
    Options opts;
    opts.unordered_pool_completions = true;
    auto device = Device::create(rails(), opts);
    CHECK(device);
    RemoteSegment first{};
    first.incarnation = 10;
    first.segment.len = 128;
    first.segment.ubva.va = 4096;
    first.context.resize(sizeof(urma_seg_t));
    std::memcpy(first.context.data(), &first.segment, sizeof(first.segment));
    CHECK(!device->preparePooledSegment({first}, {}));
    CHECK(!device->preparePooledSegment({first}, {2}));
    auto malformed = [&](auto mutate) {
        auto other = first;
        mutate(other);
        CHECK(!device->preparePooledSegment({first, other}, {0, 1}));
    };
    malformed([](auto& r) { r.incarnation = 0; });
    malformed([](auto& r) { ++r.incarnation; });
    malformed([](auto& r) { r.segment.len = 0; });
    malformed([](auto& r) { ++r.segment.len; });
    malformed([](auto& r) { r.segment.ubva.va = UINT64_MAX; });
    malformed([](auto& r) { r.context.pop_back(); });
    malformed([](auto& r) { ++r.segment.token_id; });
    auto* segment = device->preparePooledSegment({first}, {0});
    CHECK(segment && !device->releaseSegment(segment));
    CHECK(state.segment_attempts.empty());
    device->beginStop();
    CHECK(!device->preparePooledSegment({first}, {0}));
    CHECK(!device->close() && !state.live);
}

void testWrongDirectionCompletionRequiresFence() {
    Fixture f;
    CHECK(!f.post());
    const auto& call = state.calls.front();
    urma_cr_t cr{};
    cr.user_ctx = call.token;
    cr.status = URMA_CR_WR_SUSPEND_DONE;
    state.cq[call.jfc].push_back(cr);
    CHECK(!f.poll());
    cr.status = URMA_CR_SUCCESS;
    cr.flag.bs.s_r = 1;
    state.cq[call.jfc].push_back(cr);
    CHECK(!f.poll());
    CHECK(f.d->pathState(call.rail, f.target) == PathState::kDraining);
    f.fenced = true;
    CHECK(f.poll() == 1 && f.out[0].status != URMA_CR_SUCCESS);
    state.finish(0, 48);
    CHECK(!f.poll());
}

void testCapacityAndClaimControls() {
    auto paths = rails();
    for (auto& rail : paths) {
        rail.jfr.depth = 1;
        rail.jetty.jfs_cfg.depth = 1;
    }
    {
        Fixture f(0, 1, paths);
        CHECK(!f.d->postJfrWr(&f.recv, &f.bad_rx));
        CHECK(f.d->postJfrWr(&f.recv, &f.bad_rx) == EAGAIN);
        CHECK(!f.post());
        CHECK(f.post() == EAGAIN);
        CHECK(state.calls.size() == 2);
        state.finish(0, 48);
        state.finish(1, 48);
        CHECK(f.poll() == 2);
    }
    Options opts;
    opts.claim = false;
    Fixture direct(0, 1, paths, false, true, false, 0, opts);
    direct.write();
    CHECK(!direct.post());
    state.finish(0, 48);
    CHECK(direct.poll() == 1 && direct.out[0].status == URMA_CR_SUCCESS);
}

void testScatterGatherBoundsAndOrderedWrites() {
    auto paths = rails();
    paths.front().jetty.jfs_cfg.max_sge = 0;
    Fixture f(0, 1, paths);
    urma_user_tseg_t user{};
    f.buffer[0].user_tseg = &user;
    CHECK(f.post() == ENOTSUP);
    f.buffer[0].user_tseg = nullptr;
    // Neither individual SGE exceeds the segment, but their sum exceeds
    // the 32-bit completion length. No payload memory is dereferenced.
    urma_seg_cfg_t cfg{};
    cfg.va = 1024;
    cfg.len = UINT32_MAX;
    auto* large = f.d->registerSegment({cfg, cfg});
    CHECK(large);
    urma_sge_t entries[] = {{1024, UINT32_MAX, large, nullptr},
                            {1024, 1, large, nullptr}};
    f.send.send.src = {entries, 2};
    CHECK(f.post() == EOVERFLOW);
    CHECK(!f.d->releaseSegment(large));
    f.write();
    f.send.rw.src = {};
    f.peer.len = 0;
    CHECK(f.post() == EINVAL);
    f.write();
    f.peer.len = 48;
    CHECK(state.calls.empty());
    CHECK(!f.post());
    f.send.flag.bs.comp_order = 1;
    CHECK(f.post() == EAGAIN);
    f.send.flag.bs.comp_order = 0;
    f.send.flag.bs.place_order = 1;
    CHECK(f.post() == EAGAIN);
    CHECK(state.calls.size() == 1);
    state.finish(0, 48);
    CHECK(f.poll() == 1);
    CHECK(!f.post());
    state.finish(1, 48);
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_SUCCESS);
}

void testPooledWriteRejectsUnknownOrClosingMemory() {
    Options opts;
    opts.unordered_pool_completions = true;
    Fixture f(0, 1, rails(), false, true, false, 0, opts);
    f.write();
    const auto valid = f.send.rw.dst;
    f.send.rw.dst.num_sge = 2;
    CHECK(f.post() == EINVAL);
    f.send.rw.dst = valid;
    f.send.rw.dst.sge = nullptr;
    CHECK(f.post() == EINVAL);
    f.send.rw.dst = valid;
    f.peer.tseg = nullptr;
    CHECK(f.post() == EINVAL);
    f.peer.tseg = f.remote;
    state.failure = Failure::kUnimportSegment;
    CHECK(f.d->releaseSegment(f.remote) == EBUSY);
    CHECK(f.post() == EINVAL);
    CHECK(!f.d->releaseSegment(f.remote));
    CHECK(state.calls.empty());
}

void testOrderedTrafficRequiresMatchingLocalRail() {
    Fixture f;
    Peer peer{};
    peer.jetty.type = URMA_JETTY;
    peer.jetty.trans_mode = URMA_TM_RM;
    peer.jetty.jetty_id.id = 44;
    auto* sparse = f.d->importJetty({peer}, {1});
    CHECK(sparse && !f.d->proposedPath());
    f.send.tjetty = sparse;
    CHECK(f.post() == ENOTCONN);
    CHECK(!f.d->unimportJetty(sparse));
    CHECK(f.d->proposedPath() == 1);
    CHECK(!f.d->reportFault(1));
    CHECK(!f.d->activate(2, 1));
    sparse = f.d->importJetty({peer}, {0});
    CHECK(sparse);
    f.send.tjetty = sparse;
    CHECK(f.post() == ENOTCONN);
    CHECK(state.calls.empty());
    CHECK(!f.d->unimportJetty(sparse));
}

void testReceiveRejectsPartialRemoteIdentity() {
    for (bool wrong_eid : {false, true}) {
        auto paths = rails();
        paths.back().topology_rank = 0;
        paths.front().topology_rank = 1;
        Fixture f(0, 1, paths);
        CHECK(f.d->activePath() == 2);
        CHECK(!f.d->postJfrWr(&f.recv, &f.bad_rx));
        CHECK(!f.d->proposedPath());
        state.finish(0, 48);
        auto& cr = state.cq[state.calls.front().jfc].front();
        if (wrong_eid)
            cr.remote_id.eid.raw[15] = 1;
        else
            cr.remote_id.uasid = 1;
        CHECK(f.poll() == 1);
        // Do not rewrite a different peer's physical ID to logical ID 101.
        CHECK(f.out[0].remote_id.id == 102);
        CHECK(f.out[0].status == URMA_CR_SUCCESS);
    }
}

void testClosingHandlesRejectNewWork() {
    Fixture f;
    state.failure = Failure::kUnregisterSegment;
    CHECK(f.d->releaseSegment(f.local) == EBUSY);
    CHECK(f.post() == EINVAL);
    CHECK(f.d->exportSegments(f.local).empty());
    CHECK(f.d->exportSegments(f.remote).empty());
    CHECK(f.d->descriptors(f.remote).empty());
    state.fail_unimport_target = 1;
    CHECK(f.d->unimportJetty(f.target) == EBUSY);
    CHECK(f.post() == EINVAL);
    CHECK(f.d->proposedPath() == 1);
    CHECK(state.calls.empty());
    CHECK(!f.d->unimportJetty(f.target));
    CHECK(!f.d->releaseSegment(f.local));
}

void testDeviceCreationAndShutdownGuards() {
    CHECK(!state.live);
    state = {};
    auto paths = rails();
    paths.back().id = paths.front().id;
    CHECK(!Device::create(paths, {}) && !state.live);
    paths = rails();
    urma_jetty_grp_t group{};
    paths.front().jetty.jetty_grp = &group;
    CHECK(!Device::create(paths, {}) && !state.live);
    Fixture f;
    Peer peer{};
    peer.jetty.type = URMA_JETTY;
    peer.jetty.trans_mode = URMA_TM_RM;
    peer.incarnation = 5;
    peer.version = {1, 1};
    urma_target_jetty_t* bound = nullptr;
    CHECK(f.d->bindPath(bound, 0, peer) == EINVAL);
    CHECK(!f.d->preparePooledSegment({{}}, {0}));
    const auto imports = state.import_attempts;
    f.d->beginStop();
    CHECK(!f.d->registerSegment({{}, {}}));
    CHECK(!f.d->importSegment({{}, {}}));
    CHECK(!f.d->importJetty({peer, peer}));
    CHECK(f.d->bindPath(bound, 0, peer) == EINVAL);
    CHECK(!bound && imports == state.import_attempts);
}

void testNativeRegistrationRollbackAndRetry() {
    CHECK(!state.live);
    state = {};
    Options options;
    options.native_descriptors = true;
    auto device = Device::create(rails(), options);
    CHECK(device);
    const auto base = state.live;
    urma_seg_cfg_t cfg{};
    cfg.va = 4096;
    cfg.len = 128;
    state.failure = Failure::kAllocateToken;
    CHECK(!device->registerSegment({cfg, cfg}));
    CHECK(state.live == base);
    auto* local = device->registerSegment({cfg, cfg});
    CHECK(local);
    state.failure = Failure::kFreeToken;
    CHECK(device->releaseSegment(local) == EBUSY);
    CHECK(device->descriptors(local).empty());
    CHECK(!device->releaseSegment(local) && state.live == base);
    // Rollback also has to survive a provider refusing the first unregister.
    state.fail_registration = 2;
    state.failure = Failure::kUnregisterSegment;
    CHECK(!device->registerSegment({cfg, cfg}));
    CHECK(state.failure == Failure::kNone && state.live > base);
    CHECK(!device->close() && !state.live);
}

void testShutdownRetainsNativeMappingsForRetry() {
    {
        Fixture f;
        state.fail_unimport_target = 1;
        CHECK(f.d->close() == EBUSY && state.live > 0);
        CHECK(!f.d->close() && !state.live);
    }
    for (auto step : {Failure::kUnimportSegment, Failure::kUnregisterSegment}) {
        Fixture f;
        state.failure = step;
        CHECK(f.d->close() == EBUSY && state.live > 0);
        CHECK(!f.d->close() && !state.live);
    }
}

void testRebuildWhilePeerConfirmationPending() {
    Fixture f;
    CHECK(!f.d->postJfrWr(&f.recv, &f.bad_rx));
    CHECK(!f.d->reportFault(1));
    CHECK(!f.d->unimportJetty(f.target));
    CHECK(f.d->rebuildPath(1) == EBUSY);
    f.fenced = true;
    CHECK(f.poll() == 1);
    CHECK(f.d->exportJettys().empty());
    state.failure = Failure::kDeleteJfr;
    CHECK(f.d->rebuildPath(1) == EBUSY);
    CHECK(!f.d->rebuildPath(1));
    CHECK(f.d->reportRecovery(1) == EBUSY);
    CHECK(!f.d->reportFault(1));
    CHECK(f.d->pathState(1) == PathState::kRetired);
    CHECK(!f.d->rebuildPath(1));
    CHECK(f.d->pathState(1) == PathState::kAwaitingPeer);
}

void testProbeDiscardsStaleEvidenceAndRetriesRelease() {
    for (bool stopping : {true, false}) {
        CHECK(!state.live);
        state = {};
        Options opts;
        opts.native_probe = true;
        opts.native_descriptors = true;
        ProbeChannel channel;
        CHECK(channel.init(rails().front(), opts));
        auto path = std::make_shared<Edge>();
        path->peer.jetty.type = URMA_JETTY;
        path->peer.jetty.trans_mode = URMA_TM_RM;
        path->peer.probe_segment = channel.local->seg;
        const auto now = Clock::now();
        auto start = [&] {
            return channel.start(path, now, opts, channel.local);
        };
        channel.poll(now, opts, stopping);
        auto shortSource = *channel.local;
        shortSource.seg.len = 1;
        CHECK(channel.start(path, now, opts, &shortSource) ==
              ProbePost::kRejected);
        CHECK(start() == ProbePost::kStarted);
        state.finish(0, 1, URMA_CR_LOC_ACCESS_ERR);
        state.failure = Failure::kUnimportSegment;
        channel.poll(stopping ? now : channel.deadline, opts, stopping);
        CHECK(!channel.in_flight && channel.reset && !path->isolated);
        CHECK(state.failure == Failure::kNone && channel.remote);
        state.failure = Failure::kUnimportSegment;
        CHECK(start() == ProbePost::kRetry);
        CHECK(state.calls.size() == 1);
        state.failure = Failure::kUnregisterSegment;
        CHECK(channel.release() == EBUSY);
        state.failure = Failure::kFreeToken;
        CHECK(channel.release() == EBUSY);
        CHECK(!channel.release() && !state.live);
    }
}

void testLaneReleaseNeedsAConfirmedSendFence() {
    CHECK(!state.live);
    state = {};
    Lane lane;
    lane.rail = rails().front();
    CHECK(lane.create(1));
    const int live = state.live;
    lane.creating = true;
    CHECK(lane.release() == EBUSY);
    lane.creating = false;
    lane.deleting = 1;
    CHECK(lane.release() == EBUSY);
    lane.deleting = 0;
    lane.sends = 1;
    CHECK(lane.release() == EBUSY);
    lane.sends = 0;
    lane.receives = 1;
    CHECK(lane.release() == EBUSY);
    lane.receives = 0;
    CHECK(state.live == live);

    auto& member = lane.slots.back();
    state.hold_marker = true;
    member.retired = true;
    member.outstanding = 1;
    CHECK(!member.drainSq() && !member.destroyRetired());
    CHECK(member.flushing && !member.fenced);
    member.outstanding = 0;
    urma_cr_t marker{};
    marker.status = URMA_CR_WR_FLUSH_ERR_DONE;
    marker.local_id = member.jetty->jetty_id.id;
    marker.flag.bs.s_r = 1;
    lane.marker(marker);
    CHECK(!member.flush_done && lane.release() == EBUSY);
    marker.flag.bs.s_r = 0;
    lane.marker(marker);
    CHECK(member.flush_done);
    state.sq_busy = 1;
    CHECK(!member.destroyRetired() && !member.fenced);
    CHECK(member.destroyRetired());
    CHECK(!member.jetty && member.destroyRetired());
    member.beginFlush();
    CHECK(!lane.release() && !state.live);
}

void testPeerIdentitySeparatesProbeEvidence() {
    Lane lane;
    Peer peer{};
    peer.jetty.jetty_id.id = 7;
    auto path = lane.edgeFor(peer);
    path->isolated = true;
    auto check = [&](auto mutate) {
        auto other = peer;
        mutate(other);
        auto edge = lane.edgeFor(other);
        CHECK(edge != path && !edge->isolated);
        CHECK(lane.edgeFor(other) == edge && lane.edgeFor(peer) == path);
    };
    check([](Peer& p) { ++p.incarnation; });
    check([](Peer& p) { ++p.token.token; });
    check([](Peer& p) { ++p.jetty.jetty_id.uasid; });
    check([](Peer& p) { ++p.jetty.jetty_id.eid.raw[0]; });
    check([](Peer& p) { ++p.probe_segment.ubva.va; });
    check([](Peer& p) { ++p.probe_segment.token_id; });
    CHECK(path->isolated);
}

void testVersionedPublicationAndNativeProbeValidation() {
    CHECK(!state.live);
    state = {};
    Options opts;
    opts.unordered_pool_completions = true;
    opts.native_probe = true;
    auto device = Device::create(rails(), opts);
    CHECK(device);
    Peer peer{};
    peer.incarnation = 5;
    peer.version = {1, 1};
    peer.jetty.type = URMA_JETTY;
    peer.jetty.trans_mode = URMA_TM_RM;
    peer.jetty.jetty_id.id = 13;
    urma_target_jetty_t* target = nullptr;
    peer.probe_segment.ubva.va = 4096;
    CHECK(device->bindPath(target, 0, peer) == EINVAL);
    peer.probe_segment.ubva.va = 0;
    peer.probe_segment.len = 64;
    CHECK(device->bindPath(target, 0, peer) == EINVAL);
    peer.probe_segment = {};
    peer.jetty_context.resize(1);
    CHECK(device->bindPath(target, 0, peer) == EINVAL);
    peer.jetty_context.clear();
    CHECK(!target && !state.import_attempts);
    CHECK(!device->bindPath(target, 0, peer));
    auto* alias = target;
    CHECK(!device->bindPath(target, 1, peer));
    CHECK(target == alias && state.import_attempts == 2);
    CHECK(!device->reportFault(1));
    auto paths = device->pathRegistrySnapshot();
    CHECK(paths.size() == 2 && paths[0].state == PathState::kFaulted &&
          paths[1].state == PathState::kReady);
    CHECK(!device->reportRecovery(1));
    CHECK(!device->unimportJetty(target));
    CHECK(device->pathRegistrySnapshot().empty());
    CHECK(!device->close() && !state.live);
}

void testRefillBackoffAndFullRecovery() {
    using namespace std::chrono_literals;
    static std::string events;
    events.clear();
    Options opts;
    opts.fault_log = [](const char* row) noexcept {
        events += row;
        events += '\n';
    };
    opts.refill_backoff_max = 3ms;
    opts.drain_batch = 1;
    auto paths = rails();
    paths.resize(1);
    Fixture f(0, 2, paths, false, true, false, 0, opts, 2);
    f.write();
    CHECK(!f.post() && !f.post());
    state.fail_create = 1;
    for (auto i : {0, 1}) state.finish(i, 0, URMA_CR_LOC_LEN_ERR);
    CHECK(f.poll() == 2);
    auto waitFor = [&](const char* text) {
        const auto end = std::chrono::steady_clock::now() + 1s;
        while (events.find(text) == std::string::npos) {
            CHECK(std::chrono::steady_clock::now() < end);
            std::this_thread::sleep_for(1ms);
            CHECK(!f.poll());
        }
    };
    waitFor("event=create_failed retry_ms=2 ");
    waitFor("event=create_failed retry_ms=3 ");
    state.fail_create = 0;
    waitFor("serving=2 desired=2 full=1");
    CHECK(events.find("serving=1 desired=2 full=0") != std::string::npos);
    CHECK(!f.post() && !f.post());
    state.finish(2, 48);
    state.finish(3, 48);
    CHECK(f.poll() == 2 && f.out[0].status == URMA_CR_SUCCESS &&
          f.out[1].status == URMA_CR_SUCCESS);
}

void testOnlyReplayRejectedUnorderedWrites() {
    for (int rc : {ENETDOWN, ENODEV, int(URMA_FAIL)}) {
        Fixture f;
        f.write();
        state.reject = rc;
        CHECK(!f.post() && state.calls.size() == 2);
        CHECK(state.calls[0].rail == 1 && state.calls[1].rail == 2);
        state.finish(1, 48);
        CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_SUCCESS);
    }
    Fixture f;
    state.reject = ENETDOWN;
    CHECK(f.post() == ENETDOWN && f.bad == &f.send);
    CHECK(state.calls.size() == 1 && !f.poll());
}

void testPollFailurePreventsRejectedWriteReplay() {
    Fixture f;
    f.write();
    state.reject = EIO;
    state.poll_error = -EIO;
    CHECK(!f.post() && !f.bad && state.calls.size() == 1);
    f.fenced = true;
    CHECK(f.poll() == 1 && f.out[0].status != URMA_CR_SUCCESS);
    CHECK(!f.poll() && state.calls.size() == 1);
}

void testForeignCompletionFaultsOnlyTheReportingRail() {
    Fixture f;
    f.write();
    CHECK(!f.post());
    f.send.user_ctx = 2;
    CHECK(!f.post());
    state.finish(0);
    state.cq[state.calls[0].jfc].front().user_ctx = state.calls[1].token;
    CHECK(!f.poll() && f.d->pathState(1) == PathState::kDraining);
    state.finish(1, 48);
    CHECK(f.poll() == 2);
    CHECK(f.out[0].status == URMA_CR_WR_FLUSH_ERR && f.out[0].user_ctx == 1);
    CHECK(f.out[1].status == URMA_CR_SUCCESS && f.out[1].user_ctx == 2);
    CHECK(f.d->pathState(2) == PathState::kReady);
}

void testLocalOperationErrorDoesNotProbePeer() {
    Fixture f;
    f.write();
    CHECK(!f.post());
    state.finish(0, 1, URMA_CR_LOC_OPERATION_ERR);
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_LOC_OPERATION_ERR);
    CHECK(!f.probes);
    CHECK(!f.post() && state.calls.back().rail == 2);
    state.finish(1, 48);
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_SUCCESS);
}

void testRetirementBackpressureSpansRails() {
    Options opts;
    opts.tombstone_budget = 1;
    Fixture f(0, 2, rails(), false, true, false, 0, opts);
    f.write();
    state.hold_marker = true;
    state.unknown = EIO;
    CHECK(!f.post() && !f.poll());
    CHECK(f.post() == EAGAIN && state.calls.size() == 1);
    f.fenced = true;
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_WR_FLUSH_ERR);
    CHECK(!f.poll() && !f.post());
    state.finish(1, 48);
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_SUCCESS);
}

void testQuarantineBudgetRecoveredOnlyAfterSuccessfulDelete() {
    Options opts;
    opts.quarantine_budget = 1;
    Fixture f(0, 2, rails(), false, true, false, 0, opts);
    f.write();
    CHECK(!f.post());
    state.finish(0, 0, URMA_CR_LOC_LEN_ERR);
    CHECK(f.poll() == 1);
    // The same Jetty is charged once even if native deletion fails twice.
    for (int retry = 0; retry < 2; ++retry) {
        state.failure = Failure::kDeleteJetty;
        CHECK(!f.poll() && state.failure == Failure::kNone);
        CHECK(f.post() == EAGAIN && state.calls.size() == 1);
    }
    CHECK(!f.poll() && !f.post());
    state.finish(1, 48);
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_SUCCESS);
}

void testReceiveDrainKeepsPeerUntilFence() {
    Fixture f;
    CHECK(!f.d->postJfrWr(&f.recv, &f.bad_rx));
    state.poll_error = -EIO;
    CHECK(!f.poll());
    CHECK(f.d->pathState(1) == PathState::kDraining);
    CHECK(f.d->pathState(1, f.target) == PathState::kDraining);
    CHECK(f.d->rebuildPath(1) == EBUSY);
    f.fenced = true;
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_WR_FLUSH_ERR);
    CHECK(f.d->pathState(1, f.target) == PathState::kRetired);
}

void testDirectWriteNeedsFenceAfterAmbiguousSubmission() {
    Fixture f(0, 1, rails(), false, false);
    f.write();
    state.hold_marker = true;
    state.unknown = EIO;
    CHECK(!f.post() && state.calls.size() == 1);
    CHECK(!f.poll() && f.d->pathState(1) == PathState::kDraining);
    f.fenced = true;
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_WR_FLUSH_ERR);
    CHECK(!f.poll() && state.calls.size() == 1);
}

void testReplacementReserveIsSharedOnlyWithinOneDevice() {
    for (bool shared : {true, false}) {
        auto paths = rails();
        paths[0].device_group = 1;
        paths[1].device_group = shared ? 1 : 2;
        Fixture f(0, 1, paths, false, true, false, 1);
        f.write();
        state.hold_marker = true;
        for (int i = 0; i < 2; ++i) {
            state.unknown = EIO;
            CHECK(!f.post());
        }
        CHECK(state.calls.size() == 2 &&
              state.calls[0].rail != state.calls[1].rail);
        CHECK(!f.poll());
        CHECK(!f.post());
        CHECK(f.post() == (shared ? EAGAIN : 0));
        const size_t count = shared ? 3 : 4;
        CHECK(state.calls.size() == count);
        for (size_t i = 2; i < count; ++i) state.finish(i, 48);
        f.fenced = true;
        CHECK(f.poll() == int(count));
        for (size_t i = 0; i < count; ++i)
            CHECK(f.out[i].status ==
                  (i < 2 ? URMA_CR_WR_FLUSH_ERR : URMA_CR_SUCCESS));
    }
}

void testInvalidationRequiresAnOpenImportedSegment() {
    Options opts;
    opts.unordered_pool_completions = true;
    Fixture f(0, 1, rails(), false, true, false, 0, opts);
    RemoteSegment r{};
    r.incarnation = 9;
    r.segment.len = 256;
    r.segment.ubva.va = 4096;
    r.context.resize(sizeof(urma_seg_t));
    std::memcpy(r.context.data(), &r.segment, sizeof(r.segment));
    auto* pooled = f.d->preparePooledSegment({r}, {0});
    CHECK(pooled);
    auto msg = f.send;
    f.write();
    f.peer.tseg = pooled;
    CHECK(f.post() == ESTALE);
    f.send = msg;
    f.send.opcode = URMA_OPC_SEND_INVALIDATE;
    for (auto* handle : {pooled, f.local}) {
        f.send.send.tseg = handle;
        CHECK(f.post() == EINVAL);
    }
    state.failure = Failure::kUnimportSegment;
    CHECK(f.d->releaseSegment(f.remote) == EBUSY);
    f.send.send.tseg = f.remote;
    CHECK(f.post() == EINVAL && state.calls.empty());
    CHECK(!f.d->releaseSegment(f.remote) && !f.d->releaseSegment(pooled));
}

void testAddressTranslationRejectsPhysicalOverflow() {
    Fixture f;
    RemoteSegment a{}, b{};
    a.segment.ubva.va = 4096;
    b.segment.ubva.va = UINT64_MAX - 2;
    a.segment.len = b.segment.len = 256;
    auto* handle = f.d->importSegment({a, b});
    CHECK(handle);
    f.write();
    f.peer.tseg = handle;
    CHECK(!f.post());
    state.finish(0, 48);
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_SUCCESS);
    CHECK(!f.d->reportFault(1));
    CHECK(f.post() == EINVAL && state.calls.size() == 1);
    CHECK(!f.d->releaseSegment(handle));
}

void testBindRechecksModeAndDrainAfterNativeImport() {
    for (bool ordered : {true, false}) {
        Options opts;
        opts.unordered_pool_completions = true;
        Fixture f(0, 1, rails(), false, true, false, 0, opts);
        Peer peer{};
        peer.incarnation = 5;
        peer.version = {1, 1};
        peer.jetty.type = URMA_JETTY;
        peer.jetty.trans_mode = URMA_TM_RM;
        peer.jetty.jetty_id.id = 13;
        urma_target_jetty_t* target = nullptr;
        if (!ordered) {
            f.write();
            CHECK(!f.post());
        }
        state.on_target_import = [&] {
            if (ordered)
                CHECK(!f.post());
            else
                CHECK(!f.d->reportFault(1));
        };
        CHECK(f.d->bindPath(target, 0, peer) == ESTALE);
        state.on_target_import = {};
        CHECK(!target && f.d->pathRegistrySnapshot().empty());
        CHECK(f.d->bindPath(target, 0, peer) == (ordered ? EINVAL : ENETDOWN));
        if (ordered) {
            state.finish(0, 48);
            CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_SUCCESS);
        }
        if (!ordered) {
            CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_WR_FLUSH_ERR);
        }
    }
}

void testProbeFinishesAgainstSupersededPublication() {
    Options opts;
    opts.unordered_pool_completions = true;
    Fixture f(0, 1, rails(), true, true, false, 0, opts);
    Peer peer{};
    peer.incarnation = 5;
    peer.version = {1, 1};
    peer.jetty.type = URMA_JETTY;
    peer.jetty.trans_mode = URMA_TM_RM;
    peer.jetty.jetty_id.id = 13;
    peer.probe_segment = f.d->probeSegments().front();
    urma_target_jetty_t *old = nullptr, *next = nullptr;
    CHECK(!f.d->bindPath(old, 0, peer));
    f.send.tjetty = old;
    f.write();
    CHECK(!f.post());
    state.finish(0, 0, URMA_CR_ACK_TIMEOUT_ERR);
    CHECK(f.poll() == 1 && state.calls.size() == 2);
    ++peer.version.target_epoch;
    ++peer.jetty.jetty_id.id;
    CHECK(!f.d->bindPath(next, 0, peer));
    CHECK(!f.d->unimportJetty(old));
    // A failure from the in-flight probe must not isolate the new target.
    state.finish(1, 0, URMA_CR_ACK_TIMEOUT_ERR);
    CHECK(!f.poll() && state.calls.size() == 2);
    CHECK(f.d->pathState(1, next) == PathState::kReady);
    CHECK(!f.d->unimportJetty(next));
}

}  // namespace

int main() {
    testScatterGatherBoundsAndOrderedWrites();
    testPooledWriteRejectsUnknownOrClosingMemory();
    testOrderedTrafficRequiresMatchingLocalRail();
    testReceiveRejectsPartialRemoteIdentity();
    testClosingHandlesRejectNewWork();
    testDeviceCreationAndShutdownGuards();
    testNativeRegistrationRollbackAndRetry();
    testShutdownRetainsNativeMappingsForRetry();
    testRebuildWhilePeerConfirmationPending();
    testProbeDiscardsStaleEvidenceAndRetriesRelease();
    testLaneReleaseNeedsAConfirmedSendFence();
    testPeerIdentitySeparatesProbeEvidence();
    testVersionedPublicationAndNativeProbeValidation();
    testRefillBackoffAndFullRecovery();
    testOnlyReplayRejectedUnorderedWrites();
    testPollFailurePreventsRejectedWriteReplay();
    testForeignCompletionFaultsOnlyTheReportingRail();
    testLocalOperationErrorDoesNotProbePeer();
    testRetirementBackpressureSpansRails();
    testQuarantineBudgetRecoveredOnlyAfterSuccessfulDelete();
    testReceiveDrainKeepsPeerUntilFence();
    testDirectWriteNeedsFenceAfterAmbiguousSubmission();
    testReplacementReserveIsSharedOnlyWithinOneDevice();
    testInvalidationRequiresAnOpenImportedSegment();
    testAddressTranslationRejectsPhysicalOverflow();
    testBindRechecksModeAndDrainAfterNativeImport();
    testProbeFinishesAgainstSupersededPublication();
    testInvalidRailAndProbeConfiguration();
    testInvalidDescriptorsNeverReachProvider();
    testSegmentAndTargetPublicationsInDifferentOrder();
    testFaultWhileWriteIsOutstanding();
    testRetryableNativeCleanup();
    testProviderDescriptorValidation();
    testQuarantineAfterFailedRetirement();
    testImportRacingFaultOrStop();
    testProbeConfirmationFailures();
    testRepeatedProbeErrorsAndStaleConfirmations();
    testConflictingPathPublications();
    testPooledMemoryRequiresConsistentPublications();
    testWrongDirectionCompletionRequiresFence();
    testCapacityAndClaimControls();
    testDeviceRejectsInvalidLimits();
    testProbeSetupRetries();
    testProbeConcurrencyLimits();
    testProbePostRejection();
    testDeclaredEdgeErrors();
    testProviderMemoryErrors();
    testRankedTransferTimings();
    testInvalidMappings();
    testStopBlocksNewWork();
    testProbeWithoutPool();
    testLiveRoutingAndExclusiveLeases();
    testBusinessFailureRequestsVerification();
    testNativeProbe(URMA_CR_SUCCESS);
    testNativeProbe(URMA_CR_REM_ACCESS_ABORT_ERR);
    testNativeProbe(URMA_CR_LOC_ACCESS_ERR);
    testNativeProbe(URMA_CR_ACK_TIMEOUT_ERR);
    testReplacementWhileDrainPending();
    testBackgroundRepairRequiresPeerBinding();
    testRetirementAndRefill();
    testRecoveryCadence();
    testRecoveryNeedsSuccess();
    testExclusiveFence();
    testBusinessDeadline();
    testRailFailureDrainsExclusiveMembers();
    testNativeMemberFence();
    testProbeCloseRequiresProof();
    testRollback();
    testYltFifo();
    testCapsuleAndReceive();
    testFailoverRanking();
    testPathStatsReplay();
    testOneSided();
    testLifoReturns();
    testNewMemberFollowsReturnedMember();
    testIndependentPoolWorkers(false);
    testIndependentPoolWorkers(true);
    testPool();
    testPrefixAndCredits();
    testFaultAndFence();
    testStop();
    testHealth();
    testDuplicate();
    testStaleProposal();
    testRebuild();
}
