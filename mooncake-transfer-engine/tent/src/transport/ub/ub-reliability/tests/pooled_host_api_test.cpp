// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "ub_reliability/pooled_host_api.h"
#include "ub_reliability/core/lane.h"

#include <memory>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace rel = mooncake::ub_reliability;

namespace {

void expect(bool condition) {
    if (!condition)
        throw std::runtime_error("pooled host API assertion failed");
}

void testStableLocalPortOrder() {
    std::vector<rel::core::LocalPort> ports{
        {1, 2, 0}, {2, 1, 64}, {3, 1, 16}, {4, 1, 16}};
    rel::PathRouter::orderLocalPorts(ports);
    std::vector<int> ordered;
    for (const auto& port : ports) ordered.push_back(port.id);
    expect(ordered == std::vector<int>({3, 4, 2, 1}));
}

void testPressureBeforeBandwidth() {
    rel::core::PathScore a, b;
    a.has_bandwidth_sample = b.has_bandwidth_sample = true;
    a.ewma_bandwidth_bytes_per_second = 100;
    b.ewma_bandwidth_bytes_per_second = 200;
    expect(rel::core::betterPathScore(b, a));
    b.target_inflight_bytes = 8;
    expect(rel::core::betterPathScore(a, b));
    a.path_inflight_bytes = 8;
    expect(rel::core::betterPathScore(b, a));
    b.normalized_quota_wrs = 1.0;
    a.normalized_quota_wrs = 0.5;
    expect(rel::core::betterPathScore(a, b));
    b.quota_available = true;
    expect(rel::core::betterPathScore(b, a));

    a = b;
    a.local_topology_id = 1;
    b.local_topology_id = 2;
    expect(rel::core::betterPathScore(a, b));
    b.local_topology_id = 1;
    a.remote_device_id = 5;
    b.remote_device_id = 3;
    expect(rel::core::betterPathScore(b, a));
    expect(!rel::core::betterPathScore(a, a));
}

void testRouter() {
    std::vector<rel::PathFacts> paths(12);
    for (auto& path : paths) {
        path.reachable = true;
        path.score.quota_available = true;
        path.score.topology_rank = 5;
    }
    paths[0].healthy = false;
    paths[1].stale = true;
    paths[2].leaseable = false;
    paths[3].score.quota_available = false;
    paths[4].reachable = false;
    paths[9].score.topology_rank = 0;
    paths[10].score.topology_rank = 1;
    std::vector<size_t> attempts;
    auto inspect = [&](size_t begin, size_t count, rel::PathFacts* out) {
        expect(count <= rel::PathRouter::kBatch);
        for (size_t i = 0; i < count; ++i) out[i] = paths.at(begin + i);
    };
    bool deny_all = false;
    auto reserve = [&](size_t index) {
        attempts.push_back(index);
        // While acquiring the first choice, the runner-up faults.
        paths[10].healthy = false;
        return !deny_all && index != 9;
    };
    auto decision = rel::PathRouter::select(paths.size(), 0, inspect, reserve);
    expect(decision.index == 5 && decision.stale);
    expect(attempts == std::vector<size_t>({9, 5}));
    expect(decision.blocked == rel::Blocked::kNone);
    deny_all = true;
    attempts.clear();
    decision = rel::PathRouter::select(paths.size(), 0, inspect, reserve);
    expect(!decision.index && decision.blocked == rel::Blocked::kQuota);
    expect(attempts.size() == 6);
    paths[0].healthy = true;
    attempts.clear();
    decision = rel::PathRouter::select(1, 0, inspect, reserve);
    expect(!decision.index && decision.blocked == rel::Blocked::kQuota);
    expect(attempts == std::vector<size_t>({0}));
    paths[0].healthy = false;
    auto forbidden = [](size_t) {
        throw std::logic_error("unusable path");
        return false;
    };
    expect(rel::PathRouter::select(4, 0, inspect, forbidden).blocked ==
           rel::Blocked::kQuota);
    expect(rel::PathRouter::select(3, 0, inspect, forbidden).blocked ==
           rel::Blocked::kPool);
    expect(rel::PathRouter::select(2, 0, inspect, forbidden).blocked ==
           rel::Blocked::kPath);
    expect(!rel::PathRouter::select(0, 0, inspect, forbidden).index);

    // The same retry rotation applies before and after graph compaction.
    paths.erase(paths.begin(), paths.begin() + 5);
    paths.resize(4);
    for (size_t i = 0; i < paths.size(); ++i) {
        paths[i].ordinal = i + 5;
        paths[i].period = 12;
        paths[i].score.local_topology_id = i == 3 ? 2 : 1;
    }
    const auto plan = rel::PathRouter::planResolution(paths, 6, 2, 4);
    expect(plan.order == std::vector<size_t>({1, 3, 2, 0}));
    expect(plan.bootstrap_limit == 2 && plan.ready_limit == 4);
    expect(rel::PathRouter::select(paths.size(), 6, inspect, [](size_t) {
               return true;
           }).index == 1);
    paths[1].healthy = false;
    paths[2].stale = true;
    expect(rel::PathRouter::planResolution(paths, 6, 2, 0).order ==
           std::vector<size_t>({3, 0}));
    paths[3].reachable = false;
    expect(rel::PathRouter::planResolution(paths, 6, 2, 0).order ==
           std::vector<size_t>({0}));
}

struct FakeHost;

// Module-owned lane service stand-in: lease, claim, return and fence live
// here, not on PooledHost.
struct FakeLanePool final : rel::PooledLanePool {
    explicit FakeLanePool(FakeHost& owner) : host(owner) {}

    std::optional<rel::Lease> tryLease(const rel::Candidate& path,
                                       const rel::Request&) override;
    bool claimPost(const rel::Candidate&, const rel::Lease&) override;
    void releaseUnused(rel::Lease lease) override;
    bool requestFence(rel::AttemptToken token,
                      const rel::Lease& lease) override;

    FakeHost& host;
};

struct FakeHost final : rel::PooledHost {
    explicit FakeHost(rel::PooledReliability& owner)
        : owner(owner), lane(*this) {}

    rel::PostAcceptance post(rel::AttemptToken token, const rel::Candidate&,
                             const rel::Request& request,
                             const rel::Lease&) override {
        ++posts;
        if (throw_post) throw std::runtime_error("post failed");
        if (inline_completion) {
            expect(!owner.needsFence(token));
            expect(!owner.tryFinalize(token, true));
            owner.onCompletion(token, true, request.length);
        }
        return acceptance;
    }

    void abandonAttempt(const rel::Request& request) override {
        (void)request;
        ++abandoned_attempts;
    }

    rel::PooledReliability& owner;
    FakeLanePool lane;
    rel::PostAcceptance acceptance{rel::PostAcceptance::kAccepted};
    rel::PathId deny_path{0};
    bool inline_completion{false};
    bool throw_post{}, throw_fence{}, invalid_lease{};
    bool stop_during_lease{}, stop_during_claim{};
    bool fault_during_lease{false};
    bool claim_ok{true};
    bool recover_during_claim{false};
    bool fence_schedules{true};
    int lease_calls{0};
    int posts{0};
    int unused_releases{0};
    int abandoned_attempts{0};
    int fence_requests{0};
};

std::optional<rel::Lease> FakeLanePool::tryLease(const rel::Candidate& path,
                                                 const rel::Request&) {
    ++host.lease_calls;
    if (host.stop_during_lease) host.owner.beginStop();
    if (host.deny_path == path.id) return std::nullopt;
    if (host.fault_during_lease) {
        expect(host.owner.publishPath(
            {path.id, path.generation, 2, true, rel::PathHealth::kFaulted}));
    }
    return rel::Lease{std::make_shared<int>(1), nullptr, 9,
                      host.invalid_lease ? 0u : 1u};
}

bool FakeLanePool::claimPost(const rel::Candidate& path, const rel::Lease&) {
    if (host.stop_during_claim) host.owner.beginStop();
    if (host.recover_during_claim) {
        expect(host.owner.observePath(path, rel::PathHealth::kFaulted) != 0);
        expect(host.owner.observePath(path, rel::PathHealth::kEligible) != 0);
    }
    return host.claim_ok;
}

void FakeLanePool::releaseUnused(rel::Lease lease) {
    expect(lease.pin != nullptr);
    ++host.unused_releases;
}

bool FakeLanePool::requestFence(rel::AttemptToken token,
                                const rel::Lease& lease) {
    expect(lease.valid());
    ++host.fence_requests;
    if (host.throw_fence) throw std::runtime_error("fence failed");
    if (host.fence_schedules) host.owner.onFence(token);
    return host.fence_schedules;
}

rel::Candidate candidate(rel::PathId id, uint64_t generation = 1) {
    rel::Candidate result;
    result.id = id;
    result.generation = generation;
    return result;
}

void testPhysicalGateAndSelectedPath() {
    rel::PooledReliability core;
    expect(!core.publishPath({1, 1, 1, false, rel::PathHealth::kEligible}));
    expect(core.publishPath({1, 1, 1, true, rel::PathHealth::kEligible}));
    expect(core.publishPath({2, 1, 1, true, rel::PathHealth::kEligible}));
    expect(!core.publishPath({2, 1, 1, true, rel::PathHealth::kFaulted}));
    FakeHost host(core);
    host.inline_completion = true;
    auto selected = candidate(2);
    auto result =
        core.submit(selected, {11, 64, rel::Operation::kSend}, host.lane, host);
    expect(result.code == rel::SubmitCode::kSubmitted && result.path == 2);
    auto settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kSucceeded &&
           settled->lease_disposition == rel::LeaseDisposition::kReturn &&
           settled->responsibility_ended);
    expect(host.posts == 1);
    host.deny_path = 2;
    expect(
        core.submit(selected, {23, 64, rel::Operation::kSend}, host.lane, host)
            .code == rel::SubmitCode::kUnavailable);
    expect(host.posts == 1 && host.lease_calls == 2);
    expect(core.submit(candidate(3), {24, 64, rel::Operation::kSend}, host.lane,
                       host)
               .code == rel::SubmitCode::kUnavailable);
    expect(host.lease_calls == 2);
}

void testUnknownAndStopRequireFence() {
    rel::PooledReliability core;
    expect(core.publishPath({7, 1, 1, true, rel::PathHealth::kEligible}));
    FakeHost host(core);
    host.acceptance = rel::PostAcceptance::kUnknown;
    auto path = candidate(7);
    auto result =
        core.submit(path, {12, 512, rel::Operation::kWrite}, host.lane, host);
    expect(result.code == rel::SubmitCode::kSubmitted);
    expect(core.needsFence(result.token));
    expect(!core.tryFinalize(result.token, true));
    core.beginStop();
    expect(core.openAttempts().size() == 1);
    expect(core.requestFence(result.token));
    expect(host.fence_requests == 1);
    auto settled = core.tryFinalize(result.token, false);
    expect(settled && settled->execution == rel::Execution::kUnknown &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire &&
           settled->responsibility_ended);
    expect(core.openAttempts().empty());
    core.onCompletion(result.token, true, 512);
    expect(core.lateCompletions() == 1);
    expect(core.submit(path, {13, 1, rel::Operation::kRead}, host.lane, host)
               .code == rel::SubmitCode::kStopping);
}

void testContradictionAndDuplicate() {
    rel::PooledReliability core;
    expect(core.publishPath({8, 1, 1, true, rel::PathHealth::kEligible}));
    FakeHost host(core);
    host.acceptance = rel::PostAcceptance::kNotAccepted;
    auto path = candidate(8);
    auto result =
        core.submit(path, {14, 8, rel::Operation::kRead}, host.lane, host);
    core.onCompletion(result.token, true, 8);
    expect(core.needsFence(result.token));
    expect(!core.tryFinalize(result.token, true));
    expect(core.requestFence(result.token));
    auto settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kUnknown &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire);

    host.acceptance = rel::PostAcceptance::kAccepted;
    result = core.submit(path, {15, 8, rel::Operation::kRead}, host.lane, host);
    core.onCompletion(result.token, true, 8);
    core.onCompletion(result.token, true, 8);
    expect(core.needsFence(result.token));
    expect(!core.tryFinalize(result.token, true));
    expect(core.requestFence(result.token));
    settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kUnknown &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire);
}

void testRollbackAndPathFault() {
    rel::PooledReliability core;
    expect(core.publishPath({9, 1, 1, true, rel::PathHealth::kEligible}));
    FakeHost host(core);
    auto path = candidate(9);
    host.acceptance = rel::PostAcceptance::kNotAccepted;
    auto result =
        core.submit(path, {16, 32, rel::Operation::kSend}, host.lane, host);
    auto settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kNotExecuted &&
           settled->lease_disposition == rel::LeaseDisposition::kReturn);

    host.acceptance = rel::PostAcceptance::kAccepted;
    host.inline_completion = true;
    result =
        core.submit(path, {17, 32, rel::Operation::kSend}, host.lane, host);
    expect(core.publishPath({9, 1, 2, true, rel::PathHealth::kFaulted}));
    settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kSucceeded &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire);
    expect(core.submit(path, {25, 32, rel::Operation::kSend}, host.lane, host)
               .code == rel::SubmitCode::kUnavailable);
    expect(core.publishPath({9, 2, 3, true, rel::PathHealth::kEligible}));
    expect(core.submit(path, {26, 32, rel::Operation::kSend}, host.lane, host)
               .code == rel::SubmitCode::kUnavailable);
    path.generation = 2;
    result =
        core.submit(path, {27, 32, rel::Operation::kSend}, host.lane, host);
    expect(result.code == rel::SubmitCode::kSubmitted);
    expect(core.tryFinalize(result.token, true).has_value());
}

void testFaultBetweenSelectionAndPost() {
    rel::PooledReliability core;
    expect(core.publishPath({10, 1, 1, true, rel::PathHealth::kEligible}));
    FakeHost host(core);
    host.fault_during_lease = true;
    auto path = candidate(10);
    auto result =
        core.submit(path, {18, 1, rel::Operation::kRead}, host.lane, host);
    expect(result.code == rel::SubmitCode::kUnavailable && host.posts == 0 &&
           host.unused_releases == 1);
}

void testInvalidLeaseAndProviderExceptions() {
    rel::PooledReliability core;
    expect(core.publishPath({1, 1, 1, true, rel::PathHealth::kEligible}));
    FakeHost host(core);
    auto path = candidate(1);
    host.invalid_lease = true;
    auto invalid = core.submit(path, {1, 8}, host.lane, host);
    expect(invalid.code == rel::SubmitCode::kUnavailable && !invalid.token);
    expect(host.unused_releases == 1 && host.abandoned_attempts == 1);
    expect(host.posts == 0 && core.openAttempts().empty());

    host.invalid_lease = false;
    host.throw_post = true;
    host.throw_fence = true;
    auto result =
        core.submit(path, {2, 8, rel::Operation::kWrite}, host.lane, host);
    expect(result.code == rel::SubmitCode::kSubmitted &&
           core.needsFence(result.token));
    expect(!core.requestFence(result.token));
    expect(!core.tryFinalize(result.token, true));
    host.throw_fence = false;
    expect(core.requestFence(result.token));
    auto done = core.tryFinalize(result.token, true);
    expect(done && done->execution == rel::Execution::kUnknown &&
           done->lease_disposition == rel::LeaseDisposition::kRetire);
    expect(host.posts == 1 && host.fence_requests == 2);
}

void testFenceRetryAndHandlerLifetime() {
    rel::PooledReliability core;
    expect(core.publishPath({11, 1, 1, true, rel::PathHealth::kEligible}));
    FakeHost host(core);
    host.acceptance = rel::PostAcceptance::kUnknown;
    host.fence_schedules = false;
    auto path = candidate(11);
    auto result =
        core.submit(path, {19, 4, rel::Operation::kWrite}, host.lane, host);
    core.onHandlerEnter(result.token);
    expect(!core.tryFinalize(result.token, true));
    expect(!core.requestFence(result.token));
    expect(host.fence_requests == 1);
    host.fence_schedules = true;
    expect(core.requestFence(result.token));
    expect(host.fence_requests == 2);
    expect(!core.tryFinalize(result.token, true));
    core.onHandlerExit(result.token);
    auto settled = core.tryFinalize(result.token, true);
    expect(settled && settled->responsibility_ended &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire);
}

void testUnreportedLengthNeedsProviderProof() {
    rel::PooledReliability core;
    expect(core.publishPath({12, 1, 1, true, rel::PathHealth::kEligible}));
    FakeHost host(core);
    auto path = candidate(12);
    auto result =
        core.submit(path, {20, 4096, rel::Operation::kRead}, host.lane, host);
    core.onCompletion(result.token, true, std::nullopt);
    auto settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kFailed &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire);

    rel::Request proven{21, 4096, rel::Operation::kRead};
    proven.length_policy = rel::LengthPolicy::kSuccessImpliesFullLength;
    result = core.submit(path, proven, host.lane, host);
    core.onCompletion(result.token, true, std::nullopt);
    settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kSucceeded &&
           settled->lease_disposition == rel::LeaseDisposition::kReturn);
}

void testClaimFailureReleasesSelectedLane() {
    rel::PooledReliability core;
    expect(core.publishPath({13, 1, 1, true, rel::PathHealth::kEligible}));
    FakeHost host(core);
    host.claim_ok = false;
    const auto result = core.submit(
        candidate(13), {22, 64, rel::Operation::kWrite}, host.lane, host);
    expect(result.code == rel::SubmitCode::kUnavailable);
    expect(host.lease_calls == 1 && host.posts == 0 &&
           host.unused_releases == 1 && host.abandoned_attempts == 1);
}

void testFaultAndRecoveryDuringClaim() {
    rel::PooledReliability core;
    FakeHost host(core);
    const auto path = candidate(17, 2);
    expect(core.observePath(path, rel::PathHealth::kEligible) == 1);
    expect(!core.observePath(candidate(17, 1), rel::PathHealth::kEligible));
    host.recover_during_claim = true;
    auto result = core.submit(path, {1, 8}, host.lane, host);
    expect(result.code == rel::SubmitCode::kUnavailable);
    expect(host.unused_releases == 1 && host.abandoned_attempts == 1);
    expect(host.posts == 0 && core.openAttempts().empty());

    host.recover_during_claim = false;
    result = core.submit(path, {2, 8}, host.lane, host);
    expect(result.code == rel::SubmitCode::kSubmitted);
    core.onCompletion(result.token, true, 8);
    auto done = core.progress(result.token, true);
    expect(done && done->execution == rel::Execution::kSucceeded);
}

void testFencePolicies() {
    rel::PooledReliability core;
    FakeHost host(core);
    const auto path = candidate(23);
    expect(core.observePath(path, rel::PathHealth::kEligible));
    host.acceptance = rel::PostAcceptance::kUnknown;
    const auto token = core.submit(path, {1, 8}, host.lane, host).token;
    const auto wait = rel::FencePolicy::kWaitForDeadline;
    core.onCompletion(token, true, 8);
    expect(!core.progress(token, true, wait) && host.fence_requests == 0);
    core.reportFault(token);
    expect(!core.progress(token, true, wait) && host.fence_requests == 1);
    auto done = core.progress(token, true, wait);
    expect(done && done->execution == rel::Execution::kUnknown);
    expect(!core.progress(token, true) && host.fence_requests == 1);

    host.acceptance = rel::PostAcceptance::kAccepted;
    const auto duplicate = core.submit(path, {2, 8}, host.lane, host).token;
    core.onCompletion(duplicate, true, 8);
    core.onCompletion(duplicate, true, 8);
    expect(!core.progress(duplicate, true, wait) && host.fence_requests == 2);
    done = core.progress(duplicate, true, wait);
    expect(done && done->lease_disposition == rel::LeaseDisposition::kRetire);
}

void testGenerationChangeFencesOnlyAffectedAttempts() {
    using rel::PathHealth;
    rel::PooledReliability core;
    FakeHost host(core);
    expect(!core.publishPath({0, 1, 1, true, PathHealth::kEligible}));
    expect(!core.publishPath({1, 0, 1, true, PathHealth::kEligible}));
    expect(!core.publishPath({1, 1, 0, true, PathHealth::kEligible}));
    expect(!core.observePath({0, 1}, PathHealth::kEligible));
    expect(!core.observePath({1, 0}, PathHealth::kEligible));
    expect(core.observePath({1, 1}, PathHealth::kEligible));
    expect(core.observePath({2, 1}, PathHealth::kEligible));
    expect(core.publishPath({3, 1, UINT64_MAX, true, PathHealth::kEligible}));
    expect(!core.observePath({3, 1}, PathHealth::kFaulted));
    expect(!core.submit(candidate(1), {0, 32}, host.lane, host).token);
    auto a = core.submit(candidate(1), {1, 32}, host.lane, host);
    auto b = core.submit(candidate(2), {2, 32}, host.lane, host);
    expect(a.token && b.token);
    expect(!core.requestFence(b.token));
    expect(core.observePath({1, 2}, PathHealth::kEligible));
    expect(core.needsFence(a.token) && !core.needsFence(b.token));
    expect(core.requestFence(a.token));
    expect(!core.needsFence(a.token) && !core.requestFence(a.token));
    expect(core.tryFinalize(a.token, true).has_value());
    core.onCompletion(b.token, true, 32);
    expect(core.tryFinalize(b.token, false).has_value());
    core.onFence(a.token);
    core.onHandlerEnter(a.token);
    core.onHandlerExit(a.token);
    core.reportFault(a.token);
    expect(!core.needsFence(a.token) && !core.requestFence(a.token));
    expect(!core.progress(b.token, true));
}

void testPostClaimRejectsInvalidLease() {
    using rel::core::checkClaim;
    using rel::core::ClaimClosed;
    expect(checkClaim(true, true, 1, 1, 1, 1) == ClaimClosed::kPoolStopping);
    expect(checkClaim(false, false, 1, 1, 1, 1) == ClaimClosed::kMemberRetired);
    expect(checkClaim(false, true, 2, 1, 1, 1) ==
           ClaimClosed::kGenerationMoved);
    expect(checkClaim(false, true, 1, 1, 2, 1) ==
           ClaimClosed::kErrorEpochMoved);
}

void testStopBetweenLeaseAndSubmission() {
    enum Stage { kDeniedLease, kGrantedLease, kClaim };
    for (auto stage : {kDeniedLease, kGrantedLease, kClaim}) {
        rel::PooledReliability core;
        FakeHost host(core);
        auto path = candidate(1);
        expect(core.observePath(path, rel::PathHealth::kEligible));
        host.stop_during_lease = stage != kClaim;
        host.stop_during_claim = stage == kClaim;
        if (stage == kDeniedLease) host.deny_path = path.id;
        auto result = core.submit(path, {1, 32}, host.lane, host);
        expect(!result.token && host.lease_calls == 1 && !host.posts);
        expect(result.code == (stage == kDeniedLease
                                   ? rel::SubmitCode::kStopping
                                   : rel::SubmitCode::kUnavailable));
        expect(host.unused_releases == (stage == kDeniedLease ? 0 : 1));
        expect(host.abandoned_attempts == host.unused_releases);
        expect(core.openAttempts().empty());
    }
}

void testRetireLeaseWhenPoolClosesOrPathFaults() {
    enum Cause { kFault, kStop, kInvalidLease };
    for (auto result :
         {rel::PostAcceptance::kNotAccepted, rel::PostAcceptance::kAccepted}) {
        for (auto cause : {kFault, kStop, kInvalidLease}) {
            rel::PooledReliability core;
            FakeHost host(core);
            auto path = candidate(3);
            expect(core.observePath(path, rel::PathHealth::kEligible));
            host.acceptance = result;
            auto token = core.submit(path, {1, 8}, host.lane, host).token;
            expect(token);
            core.onHandlerExit(token);
            const bool accepted = result == rel::PostAcceptance::kAccepted;
            if (accepted) core.onCompletion(token, true, 8);
            if (cause == kFault) core.reportFault(token);
            if (cause == kStop) core.beginStop();
            expect(!core.needsFence(token));
            auto done = core.tryFinalize(token, cause != kInvalidLease);
            expect(done &&
                   done->lease_disposition == rel::LeaseDisposition::kRetire);
            expect(done->execution == (accepted
                                           ? rel::Execution::kSucceeded
                                           : rel::Execution::kNotExecuted));
            expect(core.openAttempts().empty());
        }
    }
}

void testAmbiguousPostDoesNotWaitForDeadlineAfterStopOrDuplicate() {
    for (bool stop : {false, true}) {
        rel::PooledReliability core;
        FakeHost host(core);
        auto path = candidate(7);
        expect(core.observePath(path, rel::PathHealth::kEligible));
        host.acceptance = rel::PostAcceptance::kUnknown;
        auto token = core.submit(path, {1, 64}, host.lane, host).token;
        core.onCompletion(token, true, 64);
        const auto wait = rel::FencePolicy::kWaitForDeadline;
        expect(!core.requestFence(token, wait));
        if (stop)
            core.beginStop();
        else
            core.onCompletion(token, true, 64);
        expect(core.requestFence(token, wait));
        expect(!core.requestFence(token, wait) && host.fence_requests == 1);
        auto done = core.tryFinalize(token, true);
        expect(done && done->execution == rel::Execution::kUnknown);
    }
}

}  // namespace

int main() {
    testStopBetweenLeaseAndSubmission();
    testRetireLeaseWhenPoolClosesOrPathFaults();
    testAmbiguousPostDoesNotWaitForDeadlineAfterStopOrDuplicate();
    testGenerationChangeFencesOnlyAffectedAttempts();
    testPostClaimRejectsInvalidLease();
    testInvalidLeaseAndProviderExceptions();
    testStableLocalPortOrder();
    testPressureBeforeBandwidth();
    testRouter();
    testFaultAndRecoveryDuringClaim();
    testFencePolicies();
    testPhysicalGateAndSelectedPath();
    testUnknownAndStopRequireFence();
    testContradictionAndDuplicate();
    testRollbackAndPathFault();
    testFaultBetweenSelectionAndPost();
    testFenceRetryAndHandlerLifetime();
    testUnreportedLengthNeedsProviderProof();
    testClaimFailureReleasesSelectedLane();
}
