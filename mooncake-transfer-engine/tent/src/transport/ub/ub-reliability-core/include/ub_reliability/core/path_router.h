// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "ub_reliability/core/path_score.h"

#include <optional>
#include <vector>

namespace mooncake::ub_reliability::core {

// Observations only. The adapter supplies facts in inventory order and can
// reserve exactly one requested entry. It never returns a preferred path.
struct PathFacts {
    PathScore score{};
    bool reachable{false};
    bool healthy{true};
    bool leaseable{true};
    bool stale{false};
    // A cached graph retains its ordinal in the original discovery product.
    size_t ordinal{};
    size_t period{};
};

enum class Blocked { kNone, kPath, kPool, kQuota };

struct RouteDecision {
    std::optional<size_t> index;
    Blocked blocked{Blocked::kNone};
    bool stale{};
};

struct ResolutionPlan {
    std::vector<size_t> order;
    size_t bootstrap_limit{};
    size_t ready_limit{};
};

struct LocalPort {
    int id{-1};
    size_t topology_rank{};
    uint64_t inflight_bytes{};
};

class PathRouter final {
   public:
    static constexpr size_t kBatch = 8;

    // The read callback fills up to kBatch facts. The reserve callback
    // atomically acquires the chosen entry or reports a race. Callbacks are
    // synchronous, without allocation or type erasure on the host side.
    template <class Read, class Reserve>
    static RouteDecision select(size_t count, uint64_t retry, const Read& read,
                                const Reserve& reserve) {
        struct Source final : Inventory {
            const Read& sample;
            const Reserve& acquire;
            Source(const Read& r, const Reserve& a) : sample(r), acquire(a) {}
            void inspect(size_t begin, size_t size, PathFacts* out) override {
                sample(begin, size, out);
            }
            bool tryReserve(size_t index) override { return acquire(index); }
        } source(read, reserve);
        return route(count, retry, source);
    }

    // Bootstrap is bounded separately from the number of cached endpoints
    // that may be collected. A slow rail cannot monopolize discovery.
    static void orderLocalPorts(std::vector<LocalPort>& ports);
    static ResolutionPlan planResolution(const std::vector<PathFacts>& rails,
                                         uint64_t retry, size_t local_count,
                                         size_t cache_limit);
    static std::vector<size_t> resolutionOrder(
        const std::vector<int>& local_ids);

   private:
    struct Inventory {
        virtual void inspect(size_t, size_t, PathFacts*) = 0;
        virtual bool tryReserve(size_t) = 0;

       protected:
        ~Inventory() = default;
    };
    static RouteDecision route(size_t count, uint64_t retry,
                               Inventory& inventory);
};

}  // namespace mooncake::ub_reliability::core
