// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "ub_reliability/core/pooled_host_api.h"

#include <utility>

namespace mooncake::ub_reliability::core {

bool PooledReliability::publishPath(const PathPublication& path) {
    if (path.id == 0 || path.generation == 0 || path.evidence_epoch == 0 ||
        !path.verified_physical) {
        return false;
    }
    std::lock_guard lock(mutex_);
    return publishLocked(path);
}

uint64_t PooledReliability::observePath(Candidate path, PathHealth health) {
    if (!path.id || !path.generation) return 0;
    std::lock_guard lock(mutex_);
    auto it = paths_.find(path.id);
    uint64_t epoch = 1;
    if (it != paths_.end() &&
        it->second.current.generation == path.generation) {
        epoch = it->second.current.evidence_epoch + 1;
        if (!epoch) return 0;
    }
    return publishLocked({path.id, path.generation, epoch, true, health})
               ? epoch
               : 0;
}

bool PooledReliability::publishLocked(const PathPublication& path) {
    if (stopping_) return false;
    auto& entry = paths_[path.id];
    auto& previous = entry.current;
    if (path.generation < previous.generation ||
        (path.generation == previous.generation &&
         path.evidence_epoch <= previous.evidence_epoch))
        return false;

    const bool replaced =
        previous.generation && previous.generation != path.generation;
    if (replaced) entry.last_fault_epoch = 0;
    const bool fault = path.health == PathHealth::kFaulted;
    if (fault) entry.last_fault_epoch = path.evidence_epoch;
    previous = path;
    if (fault || replaced) {
        for (auto& [token, attempt] : attempts_) {
            (void)token;
            if (attempt.path == path.id &&
                (fault || attempt.path_generation != path.generation))
                attempt.faulted = true;
        }
    }
    return true;
}

bool PooledReliability::eligible(const Candidate& path, uint64_t since) const {
    const auto it = paths_.find(path.id);
    if (it == paths_.end()) return false;
    const auto& entry = it->second;
    // Healthy refreshes are harmless. Fault followed by recovery while
    // leasing or claiming must still invalidate the pre-fault reservation.
    return entry.current.health == PathHealth::kEligible &&
           entry.current.generation == path.generation &&
           entry.last_fault_epoch <= since;
}

SubmitResult PooledReliability::submit(const Candidate& path,
                                       const Request& request,
                                       PooledLanePool& lane_pool,
                                       PooledHost& host) {
    if (request.host_attempt_id == 0) return {};
    uint64_t since;
    {
        std::lock_guard lock(mutex_);
        if (stopping_) return {SubmitCode::kStopping, 0, 0};
        if (!eligible(path, UINT64_MAX)) return {};
        since = paths_.at(path.id).current.evidence_epoch;
    }
    auto leased = lane_pool.tryLease(path, request);
    if (!leased) {
        std::lock_guard lock(mutex_);
        return {stopping_ ? SubmitCode::kStopping : SubmitCode::kUnavailable, 0,
                0};
    }
    if (!leased->valid()) {
        lane_pool.releaseUnused(std::move(*leased));
        host.abandonAttempt(request);
        return {SubmitCode::kUnavailable, 0, 0};
    }
    bool still_eligible = false;
    {
        std::lock_guard lock(mutex_);
        still_eligible = !stopping_ && eligible(path, since);
    }
    if (!still_eligible) {
        lane_pool.releaseUnused(std::move(*leased));
        host.abandonAttempt(request);
        return {SubmitCode::kUnavailable, 0, 0};
    }
    if (!lane_pool.claimPost(path, *leased)) {
        lane_pool.releaseUnused(std::move(*leased));
        host.abandonAttempt(request);
        return {SubmitCode::kUnavailable, 0, 0};
    }
    AttemptToken token = 0;
    Lease post_lease;
    {
        std::lock_guard lock(mutex_);
        if (!stopping_ && eligible(path, since)) {
            // Allocate before transferring the lease. Exhaustion must take
            // the same rollback path as a failed claim.
            try {
                if (next_token_ && attempts_.try_emplace(next_token_).second) {
                    token = next_token_++;
                    auto& attempt = attempts_.at(token);
                    attempt.request = request;
                    attempt.path = path.id;
                    attempt.path_generation = path.generation;
                    attempt.lease = std::move(*leased);
                    attempt.lane_pool = &lane_pool;
                    post_lease = attempt.lease;
                }
            } catch (const std::bad_alloc&) {
                token = 0;
            }
        }
    }
    if (token == 0) {
        lane_pool.releaseUnused(std::move(*leased));
        host.abandonAttempt(request);
        return {SubmitCode::kUnavailable, 0, 0};
    }
    // Registration precedes native post, so an inline CQE finds its token.
    PostAcceptance acceptance = PostAcceptance::kUnknown;
    try {
        acceptance = host.post(token, path, request, post_lease);
    } catch (...) {
        // A throwing post gives no trustworthy acceptance evidence.
    }
    {
        std::lock_guard lock(mutex_);
        auto it = attempts_.find(token);
        if (it != attempts_.end()) {
            it->second.post_returned = true;
            it->second.acceptance = acceptance;
        }
    }
    return {SubmitCode::kSubmitted, token, path.id};
}

void PooledReliability::onCompletion(AttemptToken token, bool success,
                                     std::optional<uint64_t> completed_length) {
    std::lock_guard lock(mutex_);
    auto it = attempts_.find(token);
    if (it == attempts_.end()) {
        ++late_completions_;
        return;
    }
    auto& attempt = it->second;
    ++attempt.completions;
    if (attempt.completions == 1) {
        attempt.success = success;
        attempt.completed_length = completed_length;
    }
}

void PooledReliability::onFence(AttemptToken token) {
    std::lock_guard lock(mutex_);
    auto it = attempts_.find(token);
    if (it != attempts_.end()) it->second.fenced = true;
}

void PooledReliability::onHandlerEnter(AttemptToken token) {
    std::lock_guard lock(mutex_);
    auto it = attempts_.find(token);
    if (it != attempts_.end()) ++it->second.handlers;
}

void PooledReliability::onHandlerExit(AttemptToken token) {
    std::lock_guard lock(mutex_);
    auto it = attempts_.find(token);
    if (it != attempts_.end() && it->second.handlers > 0) {
        --it->second.handlers;
    }
}

void PooledReliability::reportFault(AttemptToken token) {
    std::lock_guard lock(mutex_);
    auto it = attempts_.find(token);
    if (it != attempts_.end()) it->second.faulted = true;
}

bool PooledReliability::needsFence(AttemptToken token) const {
    std::lock_guard lock(mutex_);
    auto it = attempts_.find(token);
    if (it == attempts_.end()) return false;
    return needsFenceLocked(it->second);
}

bool PooledReliability::needsFenceLocked(const Attempt& a) const {
    if (!a.post_returned || a.fenced) return false;
    if (a.acceptance == PostAcceptance::kNotAccepted && a.completions == 0)
        return false;
    if (a.acceptance == PostAcceptance::kAccepted && a.completions == 1)
        return false;
    return a.acceptance != PostAcceptance::kAccepted || a.completions > 1 ||
           a.faulted || stopping_;
}

std::optional<Settlement> PooledReliability::progress(AttemptToken token,
                                                      bool pool_open,
                                                      FencePolicy policy) {
    auto result = tryFinalize(token, pool_open);
    if (!result) requestFence(token, policy);
    return result;
}

bool PooledReliability::requestFence(AttemptToken token, FencePolicy policy) {
    Lease lease;
    PooledLanePool* lane_pool = nullptr;
    {
        std::lock_guard lock(mutex_);
        auto it = attempts_.find(token);
        if (it == attempts_.end() || it->second.fence_requested ||
            !needsFenceLocked(it->second) || it->second.lane_pool == nullptr) {
            return false;
        }
        const auto& attempt = it->second;
        if (policy == FencePolicy::kWaitForDeadline && !stopping_ &&
            !attempt.faulted &&
            attempt.acceptance == PostAcceptance::kUnknown &&
            attempt.completions <= 1)
            return false;
        it->second.fence_requested = true;
        lease = it->second.lease;
        lane_pool = it->second.lane_pool;
    }
    bool scheduled = false;
    try {
        scheduled = lane_pool->requestFence(token, lease);
    } catch (...) {
        // The host did not confirm scheduling; allow a later retry.
    }
    if (!scheduled) {
        std::lock_guard lock(mutex_);
        auto it = attempts_.find(token);
        if (it != attempts_.end() && !it->second.fenced) {
            it->second.fence_requested = false;
        }
    }
    return scheduled;
}

std::optional<Settlement> PooledReliability::tryFinalize(AttemptToken token,
                                                         bool pool_open) {
    std::lock_guard lock(mutex_);
    auto it = attempts_.find(token);
    if (it == attempts_.end()) return std::nullopt;
    auto& a = it->second;
    if (!a.post_returned || a.handlers != 0) return std::nullopt;

    Settlement settlement;
    settlement.token = token;
    settlement.host_attempt_id = a.request.host_attempt_id;
    settlement.path = a.path;
    const bool completed_once = a.completions == 1;
    const bool valid_success =
        completed_once && a.success &&
        (a.completed_length ? *a.completed_length == a.request.length
                            : a.request.length_policy ==
                                  LengthPolicy::kSuccessImpliesFullLength);
    if (a.acceptance == PostAcceptance::kNotAccepted && a.completions == 0) {
        settlement.execution = Execution::kNotExecuted;
        settlement.responsibility_ended = true;
        if (!a.faulted && pool_open && !stopping_) {
            settlement.lease_disposition = LeaseDisposition::kReturn;
        }
    } else if (a.acceptance == PostAcceptance::kAccepted && completed_once) {
        settlement.execution =
            valid_success ? Execution::kSucceeded : Execution::kFailed;
        settlement.responsibility_ended = true;
        if (valid_success && !a.faulted && pool_open && !stopping_) {
            settlement.lease_disposition = LeaseDisposition::kReturn;
        }
    } else {
        // Unknown acceptance, duplicate/contradictory CQE, or no CQE while
        // draining all require a provider-proven fence before ownership moves.
        if (!a.fenced) return std::nullopt;
        settlement.execution = Execution::kUnknown;
        settlement.responsibility_ended = true;
    }
    settlement.lease = std::move(a.lease);
    attempts_.erase(it);
    return settlement;
}

void PooledReliability::beginStop() {
    std::lock_guard lock(mutex_);
    stopping_ = true;
}

std::vector<AttemptToken> PooledReliability::openAttempts() const {
    std::lock_guard lock(mutex_);
    std::vector<AttemptToken> tokens;
    tokens.reserve(attempts_.size());
    for (const auto& [token, attempt] : attempts_) {
        (void)attempt;
        tokens.push_back(token);
    }
    return tokens;
}

uint64_t PooledReliability::lateCompletions() const {
    std::lock_guard lock(mutex_);
    return late_completions_;
}

}  // namespace mooncake::ub_reliability::core
