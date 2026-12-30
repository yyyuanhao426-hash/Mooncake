// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <vector>

#include "ub_reliability/core/post_acceptance.h"

namespace mooncake::ub_reliability::core {

// Host-neutral contract for a physical, non-bonding, pooled send path. The
// host owns its RPC, WR format, poller, business quota and buffer lifetime.
// The reliability core owns path health and per-attempt evidence. No TENT,
// YLT, SPDK or native URMA type crosses this boundary.
using PathId = uint64_t;
using AttemptToken = uint64_t;

enum class PathHealth : uint8_t { kEligible, kFaulted };
enum class Operation : uint8_t { kRead, kWrite, kSend, kReceive };
enum class Execution : uint8_t { kNotExecuted, kSucceeded, kFailed, kUnknown };
// A provider that can still produce a CQE for an ambiguous post may wait
// for its deadline before initiating the drain. Neither policy permits replay.
enum class FencePolicy : uint8_t { kImmediate, kWaitForDeadline };
enum class LeaseDisposition : uint8_t { kReturn, kRetire };
enum class LengthPolicy : uint8_t {
    kRequireExact,
    // Use only when the native protocol/provider contract proves that a
    // successful CQE means the whole command completed without a byte count.
    kSuccessImpliesFullLength,
};

struct PathPublication {
    PathId id{0};
    uint64_t generation{0};
    uint64_t evidence_epoch{0};
    bool verified_physical{false};
    PathHealth health{PathHealth::kFaulted};
};

struct Candidate {
    PathId id{0};
    uint64_t generation{0};
};

struct Request {
    uint64_t host_attempt_id{0};
    uint64_t length{0};
    Operation operation{Operation::kRead};
    // The host retains this cookie and all referenced buffers until the
    // settlement has been applied; the core never dereferences it.
    void* host_cookie{nullptr};
    // Opaque per-attempt binding owned by the pooled lane service; the core
    // only carries it through to PooledLanePool callbacks and never
    // dereferences it.
    void* lane_context{nullptr};
    LengthPolicy length_policy{LengthPolicy::kRequireExact};
};

struct Lease {
    // Pins the host's attempt context (buffers, records and any host-owned
    // references) until the settlement has been applied.
    std::shared_ptr<void> pin;
    // Opaque lane-service state bound to this lease; see Request::lane_context.
    void* lane_context{nullptr};
    uint64_t context_incarnation{0};
    uint64_t lane_generation{0};

    [[nodiscard]] bool valid() const noexcept {
        return pin && context_incarnation != 0 && lane_generation != 0;
    }
};

// Module-owned pooled send-lane service. The physical send Jetty pool, shared
// JFC credit ledger, post-right claim and provider-verifiable async drain are
// reliability-module capabilities; the adapter passes this service with its
// already selected path. Called outside core locks.
class PooledLanePool {
   public:
    virtual ~PooledLanePool() = default;
    // Acquire one send lane (Jetty + JFC credit + lane identity) for the
    // already selected physical path. std::nullopt means it cannot be served.
    virtual std::optional<Lease> tryLease(const Candidate& path,
                                          const Request& request) = 0;
    // Final gate under the pool's synchronization immediately before native
    // post: reject a lease whose lane was stopped, retired or whose path epoch
    // moved after the lease was taken.
    virtual bool claimPost(const Candidate& path, const Lease& lease) = 0;
    // Release a lease for which post was never called, including any credit,
    // permit or pooled-lane reservation it still holds.
    virtual void releaseUnused(Lease lease) = 0;
    // Start a provider-verifiable drain for this leased lane. Return false if
    // scheduling failed so the core can retry; call PooledReliability::onFence
    // only after all native DMA and completion responsibility has ended.
    virtual bool requestFence(AttemptToken token, const Lease& lease) = 0;
};

// What the transport host uniquely owns: constructing and posting the native
// WR, and undoing business reservations when an attempt never posted. All
// callbacks run outside core locks on the thread calling into the core.
// post may deliver a CQE inline through PooledReliability::onCompletion before
// returning its acceptance verdict.
class PooledHost {
   public:
    virtual ~PooledHost() = default;
    // Construct the host WR over the leased module lane, publish the host
    // attempt record and perform the native post. Must not throw; a throwing
    // post is treated as kUnknown acceptance by the core.
    virtual PostAcceptance post(AttemptToken token, const Candidate& path,
                                const Request& request, const Lease& lease) = 0;
    // Undo host-side business reservations (task permit/outstanding/quota,
    // business defer/retry) after the lane service returned an unused lease.
    // The selected path is not retried with the same request after rollback.
    // Must not release the pooled lane itself: the core already called
    // PooledLanePool::releaseUnused().
    virtual void abandonAttempt(const Request& request) = 0;
};

enum class SubmitCode : uint8_t { kSubmitted, kUnavailable, kStopping };

struct SubmitResult {
    SubmitCode code{SubmitCode::kUnavailable};
    AttemptToken token{0};
    PathId path{0};
};

struct Settlement {
    AttemptToken token{0};
    uint64_t host_attempt_id{0};
    PathId path{0};
    Execution execution{Execution::kUnknown};
    LeaseDisposition lease_disposition{LeaseDisposition::kRetire};
    // A fence or terminal CQE has proved that native responsibility ended.
    // The host may release buffers and credit only when this is true.
    bool responsibility_ended{false};
    Lease lease;
};

// Thread-safe. The host applies returned settlements and performs native
// drain/flush for tokens reported by needsFence(). It must keep the core and
// callback dependencies alive until every open token has settled.
class PooledReliability final {
   public:
    bool publishPath(const PathPublication& path);
    // Both adapters use this for local observations. Allocate the next
    // evidence epoch and publish under one lock. Zero indicates rejection.
    uint64_t observePath(Candidate path, PathHealth health);
    SubmitResult submit(const Candidate& selected_path, const Request& request,
                        PooledLanePool& lane_pool, PooledHost& host);

    void onCompletion(AttemptToken token, bool success,
                      std::optional<uint64_t> completed_length);
    void onFence(AttemptToken token);
    void onHandlerEnter(AttemptToken token);
    void onHandlerExit(AttemptToken token);
    void reportFault(AttemptToken token);
    [[nodiscard]] bool needsFence(AttemptToken token) const;
    bool requestFence(AttemptToken token,
                      FencePolicy policy = FencePolicy::kImmediate);
    // Settle once, or schedule a provider fence if more evidence is needed.
    [[nodiscard]] std::optional<Settlement> progress(
        AttemptToken token, bool pool_open,
        FencePolicy policy = FencePolicy::kImmediate);
    // pool_open is a snapshot. When applying kReturn, the host's pool must
    // recheck its own stop/error epoch under the pool lock and retire if stale.
    [[nodiscard]] std::optional<Settlement> tryFinalize(AttemptToken token,
                                                        bool pool_open);
    void beginStop();
    [[nodiscard]] std::vector<AttemptToken> openAttempts() const;
    [[nodiscard]] uint64_t lateCompletions() const;

   private:
    struct Attempt {
        Request request;
        PathId path{0};
        uint64_t path_generation{0};
        Lease lease;
        PooledLanePool* lane_pool{nullptr};
        bool post_returned{false};
        PostAcceptance acceptance{PostAcceptance::kUnknown};
        uint32_t completions{0};
        bool success{false};
        std::optional<uint64_t> completed_length;
        uint32_t handlers{0};
        bool faulted{false};
        bool fenced{false};
        bool fence_requested{false};
    };

    struct PathEntry {
        PathPublication current;
        uint64_t last_fault_epoch{0};
    };
    bool publishLocked(const PathPublication& path);
    [[nodiscard]] bool eligible(const Candidate& path, uint64_t since) const;
    [[nodiscard]] bool needsFenceLocked(const Attempt& attempt) const;

    mutable std::mutex mutex_;
    std::unordered_map<PathId, PathEntry> paths_;
    std::unordered_map<AttemptToken, Attempt> attempts_;
    AttemptToken next_token_{1};
    bool stopping_{false};
    uint64_t late_completions_{0};
};

}  // namespace mooncake::ub_reliability::core
