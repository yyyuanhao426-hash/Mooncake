// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "ub_reliability/core/path_router.h"

#include <algorithm>
#include <array>

namespace mooncake::ub_reliability::core {
namespace {

struct Ranked {
    size_t index;
    PathScore score;
};

bool better(const Ranked& a, const Ranked& b) {
    return betterPathScore(a.score, b.score);
}

Ranked rank(const PathFacts& facts, size_t index, size_t count,
            uint64_t retry) {
    const size_t period = facts.period ? facts.period : count;
    const size_t ordinal = facts.period ? facts.ordinal % period : index;
    const size_t start = retry % period;
    Ranked ranked{index, facts.score};
    ranked.score.retry_order =
        ordinal >= start ? ordinal - start : period - (start - ordinal);
    return ranked;
}

Blocked blockedBy(const PathFacts& facts) {
    if (!facts.reachable || facts.stale || !facts.healthy)
        return Blocked::kPath;
    if (!facts.leaseable) return Blocked::kPool;
    if (!facts.score.quota_available) return Blocked::kQuota;
    return Blocked::kNone;
}

}  // namespace

RouteDecision PathRouter::route(size_t count, uint64_t retry,
                                Inventory& inventory) {
    RouteDecision decision;
    // Usually the best snapshot succeeds. Only materialize alternatives
    // after a quota race, using fresh facts and excluding the lost entry.
    auto scan = [&](std::optional<size_t> skip, auto&& visit) {
        for (size_t start = 0; start < count; start += kBatch) {
            std::array<PathFacts, kBatch> batch{};
            const size_t n = std::min(count - start, kBatch);
            inventory.inspect(start, n, batch.data());
            for (size_t i = 0; i < n; ++i) {
                const auto& facts = batch[i];
                decision.stale |= facts.stale;
                if (skip == start + i) continue;
                const auto blocked = blockedBy(facts);
                if (blocked != Blocked::kNone) {
                    decision.blocked = std::max(decision.blocked, blocked);
                    continue;
                }
                visit(rank(facts, start + i, count, retry));
            }
        }
    };
    std::optional<Ranked> best;
    scan({}, [&](const Ranked& candidate) {
        if (!best || better(candidate, *best)) best = candidate;
    });
    if (!best) return decision;
    auto reserve = [&](const Ranked& candidate) {
        if (!inventory.tryReserve(candidate.index)) {
            decision.blocked = Blocked::kQuota;
            return false;
        }
        decision.index = candidate.index;
        decision.blocked = Blocked::kNone;
        return true;
    };
    if (reserve(*best) || count == 1) return decision;
    std::vector<Ranked> remaining;
    scan(best->index,
         [&](const Ranked& candidate) { remaining.push_back(candidate); });
    std::stable_sort(remaining.begin(), remaining.end(), better);
    for (const auto& candidate : remaining) {
        if (reserve(candidate)) break;
    }
    return decision;
}

std::vector<size_t> PathRouter::resolutionOrder(const std::vector<int>& ids) {
    std::vector<size_t> order, rest;
    order.reserve(ids.size());
    for (size_t i = 0; i < ids.size(); ++i) {
        if (std::any_of(order.begin(), order.end(),
                        [&](size_t first) { return ids[first] == ids[i]; }))
            rest.push_back(i);
        else
            order.push_back(i);
    }
    order.insert(order.end(), rest.begin(), rest.end());
    return order;
}

void PathRouter::orderLocalPorts(std::vector<LocalPort>& ports) {
    std::stable_sort(ports.begin(), ports.end(),
                     [](const auto& lhs, const auto& rhs) {
                         if (lhs.topology_rank != rhs.topology_rank)
                             return lhs.topology_rank < rhs.topology_rank;
                         return lhs.inflight_bytes < rhs.inflight_bytes;
                     });
}

ResolutionPlan PathRouter::planResolution(const std::vector<PathFacts>& rails,
                                          uint64_t retry, size_t local_count,
                                          size_t cache_limit) {
    std::vector<Ranked> ranked;
    ranked.reserve(rails.size());
    for (size_t i = 0; i < rails.size(); ++i) {
        // Quota pressure affects order here, not discovery of a resource
        // that could become available by the time bootstrap finishes.
        const auto& facts = rails[i];
        if (!facts.reachable || !facts.healthy || facts.stale) continue;
        ranked.push_back(rank(facts, i, rails.size(), retry));
    }
    std::stable_sort(ranked.begin(), ranked.end(), better);
    std::vector<int> ids;
    ids.reserve(ranked.size());
    for (const auto& rail : ranked) ids.push_back(rail.score.local_topology_id);
    ResolutionPlan plan;
    plan.order = resolutionOrder(ids);
    for (auto& index : plan.order) index = ranked[index].index;
    plan.bootstrap_limit = std::max<size_t>(2, local_count);
    plan.ready_limit = std::max(plan.bootstrap_limit, cache_limit);
    return plan;
}

}  // namespace mooncake::ub_reliability::core
