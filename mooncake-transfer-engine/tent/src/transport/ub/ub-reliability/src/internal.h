// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "edge_invalid_tracker.h"
#include <array>
#include <algorithm>
#include <tuple>
#include <map>
#include "ub_reliability/device.h"

#include <cstdlib>
#include <deque>
#include <condition_variable>
#include <thread>
#include <unordered_map>

namespace mooncake::ub_reliability {

using Clock = std::chrono::steady_clock;

struct SendSlot {
    urma_jetty_t* jetty{};
    size_t outstanding{};
    bool flushing{};
    bool retired{}, flush_done{}, fenced{}, reset{};
    void beginFlush();
    bool drainSq();
    bool destroyRetired();
    bool quarantined{};
    Clock::time_point retired_at{};
};

// Shared by logical Jettys bound to the same remote path. A failed local
// send slot and a failed path have separate lifetimes.
struct TargetLoad {
    uint64_t wrs{}, bytes{};
};

// The declared topology identifies a connection by local rail and remote
// EID. Rebinding a Jetty must not reset an invalidated connection.
struct DeclaredEdge {
    PathId local;
    std::array<uint8_t, 16> remote;
    bool valid() const { return local != 0; }
    bool operator<(const DeclaredEdge& other) const {
        return std::tie(local, remote) < std::tie(other.local, other.remote);
    }
};

enum class ProbePost { kStarted, kRetry, kRejected };

// Native receive targets belong to the local context, independently of
// endpoint bindings. Explicit release lets close() retry a provider refusal.
struct ImportedTarget {
    urma_target_jetty_t* native{};
    int release() {
        if (!native) return 0;
        const int rc = urma_unimport_jetty(native);
        if (!rc) native = nullptr;
        return rc;
    }
};
using ImportRef = std::shared_ptr<ImportedTarget>;

// Shared by all bindings/generations of one local rail and remote EID.
// Only the device lock protects the counters, including the window rollover.
struct PathTraffic {
    PathId rail{};
    uint32_t device_group{}, eid_index{};
    urma_eid_t local{}, remote{};
    struct {
        uint64_t read_bytes{}, write_bytes{}, completed_wrs{};
        uint64_t retries{}, errors{};
        uint64_t inflight_bytes{}, inflight_wrs{};
        bool bound{}, isolated{}, eligible{};
    } window;
};

struct Edge {
    std::weak_ptr<ImportedTarget> imported;
    std::shared_ptr<TargetLoad> load;
    std::shared_ptr<PathTraffic> traffic;
    Peer peer;
    bool verify{}, isolated{};
    bool versioned{}, retired{};
    uint64_t failures{};
    uint32_t rejections{};
    Clock::time_point next{}, forget_after{};
    Clock::time_point isolated_at{}, verify_at{};
    uint64_t wrs{}, bytes{};
    double bandwidth{-1};
    void reject(ProbePost result, Clock::time_point now,
                const Options& options);
    void observe(urma_cr_status_t status, Clock::time_point now,
                 const Options& options);
};

// One registry per local pool. RM/CTP is fixed for this device. A path's
// remote port is its EID, independent of the native receive Jetty ID.
struct PathKey {
    uint64_t incarnation;
    std::array<uint8_t, 16> eid;
    bool operator<(const PathKey& other) const {
        return std::tie(incarnation, eid) <
               std::tie(other.incarnation, other.eid);
    }
};

struct PathRecord {
    // The current import outlives endpoint eviction. Rebuilding just the
    // cached routing view must not call the provider a second time.
    Peer publication;
    std::weak_ptr<Edge> current;
    ImportRef imported;
};

struct ProbeChannel;

struct Lane {
    Rail rail;
    urma_jfc_t* jfc{};
    urma_jfr_t* jfr{};
    std::vector<SendSlot> slots;
    // The back is the most recently returned send member. Slot zero
    // is the published target and never enters this stack.
    std::vector<size_t> idle;
    size_t deleting{};
    bool creating{};
    size_t drain_cursor{};
    size_t retired{}, quarantined{}, desired{}, serving{};
    struct {
        uint64_t faults{}, retired{}, deleted{}, refilled{}, refill_errors{};
        Clock::time_point deficit_since{};
    } stats;
    Clock::time_point refill_at{};
    std::chrono::milliseconds backoff{};
    bool needsRefill() const { return retired || serving < desired; }
    bool service_edges{};
    std::vector<std::shared_ptr<Edge>> edges;
    std::map<PathKey, PathRecord> paths;
    // Slot zero publishes the receive area. Extra send channels are lazy.
    std::vector<std::unique_ptr<ProbeChannel>> probes;
    bool probing() const;
    std::shared_ptr<Edge> edgeFor(const Peer& peer);

    bool eligible{true};
    bool draining{};
    bool awaiting_peer{};
    uint64_t generation{1};
    bool rx_error{};
    uint64_t epoch{1};
    size_t sends{}, receives{};

    bool create(size_t count);
    int release();
    void flush();
    void marker(const urma_cr_t& cr);
};

// Independent JFC and receive resources. No probe consumes a business
// credit, uses an application address, or appears in the user's CQ.
struct ProbeChannel {
    Lane port;
    std::unique_ptr<void, decltype(&std::free)> memory{nullptr, std::free};
    urma_token_id_t* local_token{};
    urma_target_seg_t* local{};
    urma_target_seg_t* remote{};
    urma_target_jetty_t* target{};
    ImportRef imported;
    std::shared_ptr<Edge> edge;
    uint64_t token{};
    bool in_flight{}, reset{}, ambiguous{};
    Clock::time_point deadline{};
    Clock::time_point posted_at{};
    urma_sge_t src{}, dst{};
    urma_jfs_wr_t wr{};

    bool init(const Rail& rail, const Options& opts);
    ProbePost start(const std::shared_ptr<Edge>& path, Clock::time_point now,
                    const Options& options, urma_target_seg_t* source);
    void poll(Clock::time_point now, const Options& options, bool stopping);
    int releaseRemote();
    int release();
};

template <class T>
struct Mapping {
    T logical{};
    std::vector<T*> physical;
    std::vector<size_t> lanes;
    std::vector<urma_token_id_t*> tokens;
    uint64_t incarnation{};
    int (*destroy)(T*);
    bool closing{};

    int release() {
        closing = true;
        while (!physical.empty()) {
            // A routed segment can have slots that were never selected.
            int rc = physical.back() ? destroy(physical.back()) : 0;
            if (rc) return rc;
            physical.pop_back();
        }
        while (!tokens.empty()) {
            if (urma_free_token_id(tokens.back()) != URMA_SUCCESS) return EBUSY;
            tokens.pop_back();
        }
        return 0;
    }
};

struct Target;
// A logical segment already scopes the peer and buffer generation. Bindings
// are append-only. The cached graph owns only ordinals, never provider handles.
struct ReadyPaths {
    std::weak_ptr<Target> binding;
    std::vector<size_t> slots;
};

struct Segment : Mapping<urma_target_seg_t> {
    // Indexed by the segment publication, not the Jetty publication.
    // The logical segment pins the native descriptors and all cached imports.
    std::vector<RemoteSegment> remote;
    ReadyPaths ready;
    const ReadyPaths& readyPaths(const std::shared_ptr<Target>& target);
};
struct Target : Mapping<urma_target_jetty_t> {
    std::vector<std::shared_ptr<Edge>> edges;
    // Pooled entries borrow physical[] from the registry. A Pending pins
    // this Target until its WR completes or is fenced.
    std::vector<ImportRef> imports;
    int release() {
        if (!imports.empty()) {
            physical.clear();
            imports.clear();
        }
        return Mapping::release();
    }
};

struct Pending : std::enable_shared_from_this<Pending> {
    bool rejected{};
    bool receive{}, via_jfr{}, notify{}, done{}, routed{}, failed{}, unknown{};
    size_t route{};
    size_t slot{};
    size_t index{};
    AttemptToken token{};
    uint64_t cookie{};
    uint64_t bytes{};
    Clock::time_point posted{};
    urma_jfs_wr_t tx{};
    urma_jfr_wr_t rx{};
    urma_cr_t cr{};
    std::vector<urma_sge_t> src, dst;
    std::shared_ptr<Target> target;
    std::vector<std::shared_ptr<Segment>> segments;
    int result{};
};

struct Device::Impl final : PooledHost, PooledLanePool {
    // Control operations acquire this before lock. Posting and polling
    // never wait on a provider import through this mutex.
    std::mutex import_lock;
    mutable std::mutex lock;
    Options options;
    std::vector<PathTiming> timings;
    size_t timing_limit{};
    std::map<DeclaredEdge, std::shared_ptr<PathTraffic>> traffic;
    Clock::time_point stats_since{};
    void trackPath(const Lane& lane, Edge& edge);
    void reportPaths(std::unique_lock<std::mutex>& guard, bool final);
    std::unique_ptr<ParamErrorEdgeTracker<DeclaredEdge>> param_errors;
    static DeclaredEdge key(PathId local, const Edge& edge) {
        DeclaredEdge result{local, {}};
        const auto& bytes = edge.peer.jetty.jetty_id.eid.raw;
        static_assert(sizeof(bytes) == sizeof(result.remote));
        std::copy_n(bytes, result.remote.size(), result.remote.begin());
        return result;
    }
    bool blocked(PathId local, const Edge& edge) const {
        return edge.retired || edge.isolated ||
               (param_errors && param_errors->invalid(key(local, edge)));
    }

    std::vector<Lane> lanes;
    size_t active{};
    bool needs_peer_confirmation{};
    bool ordered{}, stopping{}, closed{};
    uint64_t peer_epoch{}, sequence{};
    size_t rotation{};
    size_t probe_cursor{};
    // Valid only while chain() holds the device lock.
    const std::vector<uint8_t>* posting_ranks{};
    size_t send_capacity{};
    size_t businessDepth(const Lane& l) const {
        return l.rail.jfc.depth -
               (options.pool_enabled ? options.jfc_reserve : 0);
    }
    size_t routed_pending{}, failed_pending{};
    PooledReliability engine;

    std::unordered_map<urma_target_seg_t*, std::shared_ptr<Segment>> segments;
    std::unordered_map<urma_target_jetty_t*, std::shared_ptr<Target>> targets;
    // Superseded targets stay here until every binding and probe drains.
    std::vector<ImportRef> retired_imports;
    void reclaimImports();
    std::unordered_map<AttemptToken, std::shared_ptr<Pending>> pending;
    std::deque<std::shared_ptr<Pending>> sends, receives;
    bool prefer_recv{};

    int release();
    int mapSgl(Pending& p, urma_sg_t& sg, std::vector<urma_sge_t>& copy,
               bool remote, uint64_t& total);
    int prepare(Pending& p, const urma_jfs_wr_t* tx, const urma_jfr_wr_t* rx);
    std::optional<size_t> selectPath(bool peer_handshake) const;
    int chooseReadWritePath(const Target& target, size_t start,
                            const std::vector<size_t>& rejected,
                            const ReadyPaths* ready, size_t& index) const;
    void failAttempt(Pending& p, bool verify);
    void servicePaths(Clock::time_point now);
    int submit(const urma_jfs_wr_t* tx, const urma_jfr_wr_t* rx, bool via_jfr,
               uint64_t deadline_ns);
    template <class Wr>
    int chain(Wr* wr, Wr** bad, bool via_jfr,
              const std::vector<uint8_t>* ranks = nullptr,
              uint64_t deadline_ns = 0);
    void fault(size_t index);
    int pollLane(size_t index);
    void progress();
    void maintain();
    void confirmLane(size_t index);
    void repair(Lane& lane);
    enum class PoolWork { Retire, Refill };
    void runPoolWorker(PoolWork work);
    void retireMembers(Lane& lane, std::unique_lock<std::mutex>* guard);
    void refill(Lane& lane, Clock::time_point now,
                std::unique_lock<std::mutex>* guard);
    bool retire_pending{}, refill_pending{};
    std::condition_variable wake;
    std::thread maintenance, retire_worker, refill_worker;
    void joinWorkers();
    void complete(size_t index, const urma_cr_t& cr);
    void settle(AttemptToken token);
    void stop();

    std::optional<Lease> tryLease(const Candidate&, const Request&) override;
    bool claimPost(const Candidate&, const Lease&) override;
    void releaseUnused(Lease) override;
    bool requestFence(AttemptToken, const Lease&) override;
    PostAcceptance post(AttemptToken, const Candidate&, const Request&,
                        const Lease&) override;
    void abandonAttempt(const Request&) override {}
};

}  // namespace mooncake::ub_reliability
