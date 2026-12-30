// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "fake_urma.h"
#include "tent/common/config.h"
#include "tent/transfer_engine.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <cerrno>
#include <thread>
#include <vector>

namespace mooncake::tent::ub {
namespace {
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using Reply = fake::LoopbackReply;

// All work enters through TransferEngine. Observe the provider boundary for
// evidence that user-visible bytes alone cannot give (e.g. a duplicate write).
struct Post {
    size_t index;
    uint32_t rail;
    uint64_t src, dst;
    uint32_t bytes;
    bool probe;
};

class UbBlackBox : public ::testing::Test {
   protected:
    static constexpr size_t MiB = 1024 * 1024;
    std::vector<uint8_t> data;
    size_t span{};
    std::unique_ptr<TransferEngine> engine;
    std::function<Reply(const Post&, const fake::Call&)> inject;
    std::atomic<unsigned> offline{0};
    bool symmetric_edges{};
    std::atomic<bool> busy{true};
    std::mutex lock;
    std::vector<Post> history;
    std::vector<BatchID> batches;

    struct Peer {
        std::vector<uint8_t> bytes;
        std::unique_ptr<TransferEngine> server;
        SegmentID id{LOCAL_SEGMENT_ID};
    };
    std::vector<std::unique_ptr<Peer>> peers;

    void SetUp() override {
        ASSERT_EQ(fake::state.live, 0);
        fake::state = {};
    }

    uint64_t addr(size_t offset = 0) const {
        return reinterpret_cast<uint64_t>(data.data()) + offset;
    }

    std::shared_ptr<Config> config(size_t slice, int retries, int timeout_ms,
                                   bool pool, bool probe, int members) {
        auto cfg = std::make_shared<Config>();
        cfg->set("metadata_type", "p2p");
        cfg->set("metadata_servers", "P2PHANDSHAKE");
        for (const auto* name : {"tcp", "rdma", "shm", "io_uring"})
            cfg->set(std::string("transports/") + name + "/enable", false);
        cfg->set("transports/ub/enable", true);
        cfg->set("transports/ub/trans_mode", "rm");
        cfg->set("transports/ub/worker_count", 1);
        cfg->set("transports/ub/poller_count", 1);
        cfg->set("transports/ub/slice_size", slice);
        cfg->set("transports/ub/max_retries", retries);
        cfg->set("transports/ub/slice_timeout_ms", timeout_ms);
        cfg->set("transports/ub/jetty_pool/enable", pool);
        cfg->set("transports/ub/probe/enabled", probe);
        if (!probe)
            cfg->set("transports/ub/device_filter",
                     std::vector<std::string>{"udma1", "udma2"});
        if (pool) cfg->set("transports/ub/jetty_per_endpoint", members);
        if (probe) {
            cfg->set("transports/ub/probe/interval_ms", 40);
            cfg->set("transports/ub/probe/timeout_ms", 35);
            cfg->set("transports/ub/probe/backoff_max_ms", 160);
            // One declared remote per port makes each simulated cut precise.
            cfg->set("transports/ub/probe/local_ports",
                     nlohmann::json::array({"udma1", "udma2"}));
            cfg->set("transports/ub/probe/peers",
                     nlohmann::json::parse(R"({"remote":{"ports":[
                {"id":"a","eid":"0000:0000:0000:0000:0000:0000:0000:0002"},
                {"id":"b","eid":"0000:0000:0000:0000:0000:0000:0000:0003"}]}})"));
            cfg->set("transports/ub/probe/adjacency",
                     nlohmann::json::parse(
                         symmetric_edges
                             ? R"({"remote":{"udma1":["a"],"udma2":["b"]}})"
                             : R"({"remote":{"udma1":["b"],"udma2":["a"]}})"));
        }
        return cfg;
    }

    void addPeer(bool pool = true, bool probe = true) {
        auto& p = *peers.emplace_back(std::make_unique<Peer>());
        p.bytes.assign(span, 0xc3);
        p.server = std::make_unique<TransferEngine>(
            config(256, 3, 1500, pool, probe, 6));
        ASSERT_TRUE(p.server->available() && p.server->hasTransport(UB));
        ASSERT_TRUE(
            p.server->registerLocalMemory(p.bytes.data(), p.bytes.size()).ok());
        auto st = engine->openSegment(p.id, p.server->getSegmentName());
        ASSERT_TRUE(st.ok()) << st.ToString();
        ASSERT_NE(p.id, LOCAL_SEGMENT_ID);
    }

    Request remote(size_t peer, size_t offset, size_t n,
                   Request::OpCode op = Request::WRITE) {
        Request r = request(offset, n, op);
        r.target_id = peers.at(peer)->id;
        r.target_offset =
            reinterpret_cast<uint64_t>(peers.at(peer)->bytes.data() + offset);
        return r;
    }

    void start(size_t slice = 256, int retries = 3, int timeout_ms = 1500,
               bool pool = true, bool probe = true, int members = 6) {
        span = std::max(size_t(4096), 8 * slice);
        data.assign(2 * span, 0xa5);
        for (size_t i = 0; i < span; ++i)
            data[i] = uint8_t(i * 13 + i / slice + 17);
        fake::state.loopback = true;
        fake::state.on_loopback = [this](const fake::Call& c, size_t index) {
            const auto& src = *c.tx.rw.src.sge;
            const auto& dst = *c.tx.rw.dst.sge;
            // A one-byte business tail is not a probe.
            const auto local =
                c.tx.opcode == URMA_OPC_READ ? dst.addr : src.addr;
            const bool is_probe = local < addr() || local >= addr(2 * span);
            Post p{index, c.rail, src.addr, dst.addr, src.len, is_probe};
            std::lock_guard guard(lock);
            history.push_back(p);
            if (offline.load() & (1u << p.rail))
                return Reply{0, URMA_CR_LOC_ACCESS_ERR};
            return inject ? inject(p, c) : Reply{};
        };

        auto cfg = config(slice, retries, timeout_ms, pool, probe, members);
        engine = std::make_unique<TransferEngine>(cfg);
        ASSERT_TRUE(engine->available() && engine->hasTransport(UB));
        ASSERT_TRUE(engine->registerLocalMemory(data.data(), data.size()).ok());
    }

    Request request(size_t offset = 0, size_t bytes = 64,
                    Request::OpCode op = Request::WRITE, int limit_ms = 0) {
        Request r{op,
                  data.data() + offset,
                  LOCAL_SEGMENT_ID,
                  addr(span + offset),
                  bytes,
                  PRIO_HIGH,
                  std::nullopt,
                  UB};
        if (limit_ms)
            r.deadline_ns =
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    (Clock::now() + std::chrono::milliseconds(limit_ms))
                        .time_since_epoch())
                    .count();
        return r;
    }

    BatchID submit(const std::vector<Request>& reqs) {
        auto b = engine->allocateBatch(reqs.size());
        batches.push_back(b);
        EXPECT_TRUE(engine->submitTransfer(b, reqs).ok());
        return b;
    }

    TransferStatus status(BatchID b, size_t i = 0) {
        TransferStatus result{INVALID, 0};
        EXPECT_TRUE(engine->getTransferStatus(b, i, result).ok());
        return result;
    }

    template <class Predicate>
    bool until(Predicate ready) {
        auto end = Clock::now() + 3s;
        do {
            if (ready()) return true;
            std::this_thread::sleep_for(1ms);
        } while (Clock::now() < end);
        return false;
    }

    TransferStatus wait(BatchID b, size_t i = 0) {
        TransferStatus result{PENDING, 0};
        EXPECT_TRUE(until([&] {
            result = status(b, i);
            return result.s != PENDING && result.s != INITIAL;
        }));
        return result;
    }

    void verify(BatchID b, size_t i, const Request& r) {
        auto result = wait(b, i);
        ASSERT_EQ(result.s, COMPLETED);
        EXPECT_EQ(result.transferred_bytes, r.length);
        const auto* src = static_cast<const uint8_t*>(r.source);
        EXPECT_TRUE(
            std::equal(src, src + r.length,
                       reinterpret_cast<const uint8_t*>(r.target_offset)));
    }

    void transfer(const Request& r) {
        const auto b = submit({r});
        verify(b, 0, r);
    }

    std::vector<Post> posts(bool probes = false) {
        std::lock_guard guard(lock);
        std::vector<Post> filtered;
        for (const auto& p : history)
            if (p.probe == probes) filtered.push_back(p);
        return filtered;
    }

    void close() {
        if (!engine) return;
        for (auto b : batches) EXPECT_TRUE(engine->freeBatch(b).ok());
        batches.clear();
        EXPECT_TRUE(engine->unregisterLocalMemory(data.data()).ok());
        for (auto& p : peers)
            if (p->id != LOCAL_SEGMENT_ID) {
                EXPECT_TRUE(engine->closeSegment(p->id).ok());
            }
        engine.reset();
        for (auto& p : peers) {
            if (p->server) {
                EXPECT_TRUE(
                    p->server->unregisterLocalMemory(p->bytes.data()).ok());
            }
        }
        peers.clear();
        fake::state.on_loopback = {};
        EXPECT_EQ(fake::state.live, 0);
    }

    void TearDown() override {
        close();
        fake::state = {};
    }
};

// S01. The READ and WRITE regions are disjoint, including their guard bytes.
TEST_F(UbBlackBox, MixedBatchAndSliceBoundaries) {
    ASSERT_NO_FATAL_FAILURE(start());
    std::vector<Request> reqs;
    auto expected = data;
    for (size_t n : {1, 255, 256, 257, 513}) {
        const size_t offset = reqs.size() * 640 + 7;
        const bool read = reqs.size() % 2;
        reqs.push_back(
            request(offset, n, read ? Request::READ : Request::WRITE));
        const auto from = offset + (read ? span : 0);
        const auto to = offset + (read ? 0 : span);
        std::copy_n(data.begin() + from, n, expected.begin() + to);
    }
    auto b = submit(reqs);
    for (size_t i = 0; i < reqs.size(); ++i) verify(b, i, reqs[i]);
    EXPECT_EQ(data, expected);
    EXPECT_EQ(posts().size(), 8u);
    EXPECT_TRUE(posts(true).empty());
}

// S02. Fail by address, not by posting order. Only the third MiB may retry.
TEST_F(UbBlackBox, RetryOnlyMiddleSlice) {
    inject = [this, failed = false](const Post& p, const auto&) mutable {
        if (!p.probe && p.src == addr(2 * MiB) && !std::exchange(failed, true))
            return Reply{0, URMA_CR_LOC_ACCESS_ERR};
        return Reply{};
    };
    ASSERT_NO_FATAL_FAILURE(start(MiB));
    transfer(request(0, span));
    auto calls = posts();
    ASSERT_EQ(calls.size(), 9u);
    std::vector<int> counts(8);
    for (const auto& p : calls) {
        EXPECT_EQ(p.bytes, MiB);
        ASSERT_LT(p.src - addr(), span);
        EXPECT_EQ((p.src - addr()) % MiB, 0u);
        EXPECT_EQ(p.dst, p.src + span);
        ++counts[(p.src - addr()) / MiB];
    }
    EXPECT_EQ(counts, (std::vector<int>{1, 1, 2, 1, 1, 1, 1, 1}));
}

TEST_F(UbBlackBox, RetryBudgetIsFinite) {
    inject = [](const Post& p, const auto&) {
        return p.probe ? Reply{} : Reply{0, URMA_CR_LOC_ACCESS_ERR};
    };
    ASSERT_NO_FATAL_FAILURE(start(256, 1));
    auto result = wait(submit({request()}));
    EXPECT_EQ(result.s, FAILED);
    EXPECT_EQ(result.transferred_bytes, 0u);
    EXPECT_EQ(posts().size(), 2u);
}

// S03. Backpressure is not a failed execution and cannot spend a retry.
TEST_F(UbBlackBox, PressureExpiresWithoutLateWrite) {
    inject = [this](const Post& p, const auto&) {
        return p.src == addr() && busy ? Reply{EAGAIN} : Reply{};
    };
    ASSERT_NO_FATAL_FAILURE(start(256, 0));
    auto result = wait(submit({request(0, 64, Request::WRITE, 100)}));
    EXPECT_EQ(result.s, TIMEOUT);
    EXPECT_EQ(result.transferred_bytes, 0u);
    ASSERT_FALSE(posts().empty());
    busy = false;
    transfer(request(128));
    EXPECT_TRUE(posts(true).empty());
    EXPECT_TRUE(std::all_of(data.begin() + span, data.begin() + span + 64,
                            [](auto b) { return b == 0xa5; }));
}

// S04. The provider applied the operation and lost the completion.
TEST_F(UbBlackBox, LostWriteCompletionNeverReplays) {
    inject = [](const Post& p, const auto&) {
        return Reply{0, URMA_CR_SUCCESS, !p.probe};
    };
    ASSERT_NO_FATAL_FAILURE(start(256, 2, 80));
    auto result = wait(submit({request()}));
    EXPECT_EQ(result.s, TIMEOUT);
    EXPECT_EQ(result.transferred_bytes, 0u);
    EXPECT_EQ(posts().size(), 1u);
    EXPECT_TRUE(
        std::equal(data.begin(), data.begin() + 64, data.begin() + span));
}

TEST_F(UbBlackBox, LostReadCompletionCanRetry) {
    inject = [lost = false](const Post& p, const auto&) mutable {
        return Reply{0, URMA_CR_SUCCESS,
                     !p.probe && !std::exchange(lost, true)};
    };
    ASSERT_NO_FATAL_FAILURE(start(256, 2, 80));
    transfer(request(0, 64, Request::READ));
    EXPECT_EQ(posts().size(), 2u);
}

// S07. Hold the first CQE, then complete a different batch on another rail.
TEST_F(UbBlackBox, FastBatchCompletesBeforeSlowBatch) {
    inject = [this](const Post& p, const auto&) {
        return Reply{0, URMA_CR_SUCCESS, p.src == addr()};
    };
    ASSERT_NO_FATAL_FAILURE(start());
    auto slow = submit({request()});
    ASSERT_TRUE(until([&] { return !posts().empty(); }));
    transfer(request(128));
    EXPECT_EQ(status(slow).s, PENDING);
    auto calls = posts();
    ASSERT_EQ(calls.size(), 2u);
    EXPECT_NE(calls[0].rail, calls[1].rail);
    fake::state.finish(calls[0].index, 64);
    verify(slow, 0, request());
}

// S05. Demand fresh service after total loss without recreating the engine.
TEST_F(UbBlackBox, LastRailDownAndStepwiseRecovery) {
    // Fresh equal-cost paths start on rail 1. Avoid averaging across history:
    // there is no guarantee both healthy paths get traffic at low load.
    offline = 1u << 1;
    ASSERT_NO_FATAL_FAILURE(start(256, 0));
    auto cut = wait(submit({request()}));
    ASSERT_EQ(cut.s, FAILED);
    ASSERT_TRUE(until([&] { return posts(true).size() >= 2; }));
    auto before = posts().size();
    transfer(request(2048, 512));
    auto v = posts();
    ASSERT_GT(v.size(), before);
    for (size_t i = before; i < v.size(); ++i) EXPECT_EQ(v[i].rail, 2u);

    offline = (1u << 1) | (1u << 2);
    auto failed = wait(submit({request(0, 64, Request::WRITE, 300)}));
    EXPECT_TRUE(failed.s == TIMEOUT || failed.s == FAILED);
    ASSERT_TRUE(until([&] {
        const auto p = posts(true);
        return std::any_of(p.begin(), p.end(),
                           [](auto x) { return x.rail == 2; });
    }));
    auto unavailable = wait(submit({request(1024, 64, Request::READ, 150)}));
    EXPECT_TRUE(unavailable.s == TIMEOUT || unavailable.s == FAILED);
    EXPECT_EQ(unavailable.transferred_bytes, 0u);

    // ENETDOWN can retire the last binding. A subsequent request can
    // rebind instead of waiting for a probe on a retired endpoint.
    offline = 1u << 2;
    const auto original = data;
    ASSERT_TRUE(until([&] {
        auto b = submit({request(2560, 64, Request::READ, 250)});
        auto st = wait(b);
        EXPECT_TRUE(engine->freeBatch(b).ok());
        batches.pop_back();
        if (st.s != COMPLETED) {
            EXPECT_TRUE(st.s == FAILED || st.s == TIMEOUT);
            return false;
        }
        EXPECT_EQ(st.transferred_bytes, 64u);
        return true;
    }));
    const auto recovered = posts();
    ASSERT_FALSE(recovered.empty());
    EXPECT_EQ(recovered.back().rail, 1u);
    EXPECT_TRUE(std::equal(original.begin() + span + 2560,
                           original.begin() + span + 2624,
                           data.begin() + 2560));
    offline = 0;
    transfer(request(3072, 64, Request::WRITE, 500));
    EXPECT_TRUE(std::equal(original.begin() + 3072, original.begin() + 3136,
                           data.begin() + span + 3072));
}

// S06. Replay a successful CQE bearing the previous probe's cookie on the
// current CQ. No new business may use that rail while fresh probes fail.
TEST_F(UbBlackBox, OldProbeSuccessCannotReopenPath) {
    inject = [old = uint64_t{}](const Post& p, const fake::Call& c) mutable {
        if (p.rail != 1) return Reply{};
        if (p.probe) {
            if (old) {
                urma_cr_t late{};
                late.user_ctx = old;
                late.status = URMA_CR_SUCCESS;
                late.completion_len = 1;
                fake::state.cq[c.jfc].push_back(late);
            }
            old = c.token;
        }
        return Reply{0, URMA_CR_ACK_TIMEOUT_ERR};
    };
    ASSERT_NO_FATAL_FAILURE(start());
    wait(submit({request(0, 2048)}));
    ASSERT_TRUE(until([&] { return posts(true).size() >= 3; }));
    auto before = posts().size();
    transfer(request(2048, 2048));
    const auto v = posts();
    ASSERT_GT(v.size(), before);
    for (size_t i = before; i < v.size(); ++i) EXPECT_EQ(v[i].rail, 2u);
    close();
}

// S08. One bad target must not force a fallback or spoil the good binding.
TEST_F(UbBlackBox, PartialImportKeepsHealthyPath) {
    // The two simulated hosts expose identical EIDs. Match 1:1 so an
    // injected symmetric failure affects just one bidirectional path.
    symmetric_edges = true;
    fake::state.import_errors[{1, 2}] = ENOENT;
    ASSERT_NO_FATAL_FAILURE(start());
    ASSERT_NO_FATAL_FAILURE(addPeer());
    transfer(remote(0, 0, 1024));
    std::fill_n(data.begin(), 1024, 0);
    transfer(remote(0, 0, 1024, Request::READ));
    auto calls = posts();
    ASSERT_EQ(calls.size(), 8u);
    for (auto p : calls) EXPECT_EQ(p.rail, 2u);
    close();
    EXPECT_GT(fake::state.import_attempts, 1u);
}

TEST_F(UbBlackBox, NoBindingFailsWithoutWriting) {
    fake::state.import_errors[{1, 3}] = ENOENT;
    fake::state.import_errors[{2, 2}] = ENOENT;
    ASSERT_NO_FATAL_FAILURE(start());
    const auto before = data;
    auto result = wait(submit({request(0, 64, Request::WRITE, 300)}));
    EXPECT_TRUE(result.s == FAILED || result.s == TIMEOUT);
    EXPECT_TRUE(posts().empty());
    EXPECT_EQ(data, before);
}

TEST_F(UbBlackBox, FailedSegmentImportDoesNotPoisonNextRequest) {
    ASSERT_NO_FATAL_FAILURE(start(256, 3, 1500, true, false));
    ASSERT_NO_FATAL_FAILURE(addPeer(true, false));
    for (uint32_t rail : {1, 2})
        for (uint8_t eid : {2, 3})
            fake::state.segment_errors[{rail, eid}] = ENOENT;
    const auto before = peers[0]->bytes;
    auto st = wait(submit({remote(0, 0, 64)}));
    EXPECT_EQ(st.s, FAILED);
    EXPECT_EQ(st.transferred_bytes, 0u);
    EXPECT_EQ(peers[0]->bytes, before);
    EXPECT_TRUE(posts().empty());
    EXPECT_EQ(fake::state.segment_attempts.size(), 1u);
    fake::state.segment_errors.clear();
    transfer(remote(0, 0, 1024));
    std::fill_n(data.begin(), 1024, 0);
    transfer(remote(0, 0, 1024, Request::READ));
}

TEST_F(UbBlackBox, ReopenAfterRemoteReregistration) {
    ASSERT_NO_FATAL_FAILURE(start());
    ASSERT_NO_FATAL_FAILURE(addPeer());
    transfer(remote(0, 0, 512));
    auto& p = *peers[0];
    ASSERT_TRUE(engine->closeSegment(p.id).ok());
    p.id = LOCAL_SEGMENT_ID;
    ASSERT_TRUE(p.server->unregisterLocalMemory(p.bytes.data()).ok());
    // Hold the old allocation to detect writes through stale metadata.
    auto old = std::move(p.bytes);
    const auto previous = old;
    p.bytes.assign(span, 0x3c);
    ASSERT_TRUE(
        p.server->registerLocalMemory(p.bytes.data(), p.bytes.size()).ok());
    ASSERT_TRUE(engine->openSegment(p.id, p.server->getSegmentName()).ok());
    ASSERT_NE(p.id, LOCAL_SEGMENT_ID);
    transfer(remote(0, 0, 512, Request::READ));
    EXPECT_TRUE(std::all_of(data.begin(), data.begin() + 512,
                            [](auto x) { return x == 0x3c; }));
    transfer(remote(0, 512, 512));
    EXPECT_EQ(old, previous);
}

// S09. Use the same API and payload for all four modes.
TEST_F(UbBlackBox, PoolAndProbeSwitchCombinations) {
    for (bool pool : {false, true}) {
        for (bool probe : {false, true}) {
            if (!pool && !probe)
                continue;  // Native mode has its own regression.
            SCOPED_TRACE(::testing::Message()
                         << "pool=" << pool << " probe=" << probe);
            ASSERT_NO_FATAL_FAILURE(start(256, 3, 1500, pool, probe));
            const auto original = data;
            transfer(request(0, 513));
            std::fill_n(data.begin(), 513, 0);
            transfer(request(0, 513, Request::READ));
            EXPECT_TRUE(std::equal(original.begin(), original.begin() + 513,
                                   data.begin()));
            EXPECT_TRUE(posts(true).empty());
            close();
            fake::state = {};
        }
    }
}

TEST_F(UbBlackBox, NativeModeWithPoolAndProbeOff) {
    ASSERT_NO_FATAL_FAILURE(start(256, 3, 1500, false, false));
    const auto original = data;
    ASSERT_NO_FATAL_FAILURE(transfer(request(0, 513)));
    std::fill_n(data.begin(), 513, 0);
    ASSERT_NO_FATAL_FAILURE(transfer(request(0, 513, Request::READ)));
    EXPECT_TRUE(
        std::equal(original.begin(), original.begin() + 513, data.begin()));
    EXPECT_TRUE(posts(true).empty());
}

TEST_F(UbBlackBox, IncompatiblePeerCannotSilentlyFallback) {
    ASSERT_NO_FATAL_FAILURE(start());
    ASSERT_NO_FATAL_FAILURE(addPeer(false, false));
    const auto before = peers[0]->bytes;
    auto r = remote(0, 0, 64);
    r.deadline_ns = request(0, 64, Request::WRITE, 400).deadline_ns;
    const auto st = wait(submit({r}));
    EXPECT_TRUE(st.s == FAILED || st.s == TIMEOUT);
    EXPECT_EQ(st.transferred_bytes, 0u);
    EXPECT_EQ(peers[0]->bytes, before);
    EXPECT_TRUE(posts().empty());
}

// S10. A data/length error has a different scope from a link failure.
TEST_F(UbBlackBox, MemoryErrorDoesNotIsolateNetwork) {
    inject = [this](const Post& p, const auto&) {
        return !p.probe && p.src == addr() ? Reply{0, URMA_CR_LOC_LEN_ERR}
                                           : Reply{};
    };
    ASSERT_NO_FATAL_FAILURE(start());
    const auto result = wait(submit({request()}));
    EXPECT_EQ(result.s, FAILED);
    EXPECT_EQ(result.transferred_bytes, 0u);
    ASSERT_EQ(posts().size(), 1u);
    transfer(request(512, 2048));
    EXPECT_TRUE(posts(true).empty());
    const auto v = posts();
    EXPECT_EQ(v.size(), 9u);
}

TEST_F(UbBlackBox, PeerFailureIsScopedToTarget) {
    // Keep the first peer down. Occupy both independent credits on the
    // second peer, so the test doesn't depend on a low-load routing choice.
    inject = [this](const Post& p, const auto&) {
        if (p.probe || p.src == addr()) return Reply{0, URMA_CR_LOC_ACCESS_ERR};
        return Reply{0, URMA_CR_SUCCESS,
                     p.src == addr(128) || p.src == addr(256)};
    };
    ASSERT_NO_FATAL_FAILURE(start(256, 0, 1500, true, true, 1));
    ASSERT_NO_FATAL_FAILURE(addPeer());
    ASSERT_NO_FATAL_FAILURE(addPeer());
    ASSERT_NE(peers[0]->id, peers[1]->id);
    const auto before = peers[0]->bytes;
    const auto result = wait(submit({remote(0, 0, 64)}));
    ASSERT_EQ(result.s, FAILED);
    ASSERT_TRUE(until([&] { return !posts(true).empty(); }));
    auto a = remote(1, 128, 64), b = remote(1, 256, 64);
    auto second = submit({a, b});
    ASSERT_TRUE(until([&] { return posts().size() == 3; }));
    const auto calls = posts();
    EXPECT_NE(calls[1].rail, calls[2].rail);
    EXPECT_TRUE(calls[1].rail == calls[0].rail ||
                calls[2].rail == calls[0].rail);
    fake::state.finish(calls[1].index, 64);
    fake::state.finish(calls[2].index, 64);
    verify(second, 0, a);
    verify(second, 1, b);
    std::fill_n(data.begin() + 128, 64, 0);
    transfer(remote(1, 128, 64, Request::READ));
    EXPECT_EQ(peers[0]->bytes, before);
}

// S11. Hold both exclusive pool members until an independent request waits.
TEST_F(UbBlackBox, FullPoolResumesWithoutSpendingRetries) {
    inject = [this](const Post& p, const auto&) {
        return Reply{0, URMA_CR_SUCCESS, !p.probe && p.src < addr(128)};
    };
    ASSERT_NO_FATAL_FAILURE(start(256, 0, 1500, true, true, 1));
    auto first = submit({request(0), request(96)});
    ASSERT_TRUE(until([&] { return posts().size() == 2; }));
    const auto held = posts();
    ASSERT_NE(held[0].rail, held[1].rail);
    auto queued = submit({request(192)});
    EXPECT_EQ(status(queued).s, PENDING);
    EXPECT_EQ(posts().size(), 2u);
    fake::state.finish(held[0].index, 64);
    verify(queued, 0, request(192));
    fake::state.finish(held[1].index, 64);
    verify(first, 0, request(0));
    verify(first, 1, request(96));
    EXPECT_EQ(posts().size(), 3u);
    EXPECT_TRUE(posts(true).empty());
}

TEST_F(UbBlackBox, RecoveredRailRejoinsBusyPool) {
    inject = [this, remaining = 2](const Post& p, const auto&) mutable {
        if (p.probe) {
            if (remaining > 0) {
                --remaining;
                return Reply{0, URMA_CR_ACK_TIMEOUT_ERR};
            }
            return Reply{};
        }
        if (p.src == addr()) return Reply{0, URMA_CR_LOC_ACCESS_ERR};
        return Reply{0, URMA_CR_SUCCESS, true};
    };
    ASSERT_NO_FATAL_FAILURE(start(256, 0, 1500, true, true, 1));
    EXPECT_EQ(wait(submit({request()})).s, FAILED);
    const auto first = posts();
    ASSERT_EQ(first.size(), 1u);
    ASSERT_TRUE(until([&] { return posts(true).size() >= 3; }));
    auto b = submit({request(128), request(256)});
    ASSERT_TRUE(until([&] { return posts().size() == 3; }));
    const auto held = posts();
    EXPECT_NE(held[1].rail, held[2].rail);
    fake::state.finish(held[1].index, 64);
    fake::state.finish(held[2].index, 64);
    verify(b, 0, request(128));
    verify(b, 1, request(256));
}

// S12. Cancel work after an explicit refusal, before any bytes were sent.
TEST_F(UbBlackBox, CancelBackpressuredWrite) {
    inject = [this](const Post& p, const auto&) {
        return p.src == addr() && busy ? Reply{EAGAIN} : Reply{};
    };
    ASSERT_NO_FATAL_FAILURE(start());
    auto b = submit({request()});
    ASSERT_TRUE(until([&] { return !posts().empty(); }));
    const auto st = engine->cancelTransfer(b, 0);
    ASSERT_TRUE(st.ok()) << st.ToString();
    const auto result = wait(b);
    EXPECT_EQ(result.s, CANCELED);
    EXPECT_EQ(result.transferred_bytes, 0u);
    const auto before = posts().size();
    busy = false;
    transfer(request(128));
    EXPECT_EQ(posts().size(), before + 1);
    EXPECT_TRUE(std::all_of(data.begin() + span, data.begin() + span + 64,
                            [](auto b) { return b == 0xa5; }));
}

// S12. Leave a rail in recovery and tear down after the failed request.
TEST_F(UbBlackBox, RestartWhileProbing) {
    offline = (1u << 1) | (1u << 2);
    ASSERT_NO_FATAL_FAILURE(start(256, 0));
    EXPECT_EQ(wait(submit({request()})).s, FAILED);
    ASSERT_TRUE(until([&] { return posts(true).size() >= 2; }));
    close();
    fake::state = {};
    offline = 0;
    ASSERT_NO_FATAL_FAILURE(start());
    transfer(request(0, 1024));
    std::fill_n(data.begin(), 1024, 0);
    transfer(request(0, 1024, Request::READ));
}

}  // namespace
}  // namespace mooncake::tent::ub
