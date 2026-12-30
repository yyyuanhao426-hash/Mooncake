// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>

namespace mooncake::ub_reliability::core {

// Lexicographic path score. Capacity is a hard preference, topology locality
// remains the primary policy choice, and live pressure breaks ties before
// learned bandwidth. The deterministic tail makes concurrent workers agree on
// an order while retry_order rotates otherwise-equivalent rails on retry.
struct PathScore {
    bool quota_available{false};
    size_t topology_rank{std::numeric_limits<size_t>::max()};
    double normalized_inflight{1.0};
    double normalized_quota_wrs{1.0};
    uint64_t path_inflight_wrs{0};
    uint64_t path_inflight_bytes{0};
    bool has_bandwidth_sample{false};
    double ewma_bandwidth_bytes_per_second{-1.0};
    size_t retry_order{0};
    int local_topology_id{-1};
    int remote_device_id{-1};
    uint64_t target_inflight_wrs{0};
    uint64_t target_inflight_bytes{0};
};

[[nodiscard]] inline bool betterPathScore(const PathScore& lhs,
                                          const PathScore& rhs) noexcept {
    if (lhs.quota_available != rhs.quota_available) return lhs.quota_available;
    if (lhs.topology_rank != rhs.topology_rank)
        return lhs.topology_rank < rhs.topology_rank;
    if (lhs.normalized_inflight != rhs.normalized_inflight)
        return lhs.normalized_inflight < rhs.normalized_inflight;
    if (lhs.normalized_quota_wrs != rhs.normalized_quota_wrs)
        return lhs.normalized_quota_wrs < rhs.normalized_quota_wrs;
    if (lhs.path_inflight_wrs != rhs.path_inflight_wrs) {
        return lhs.path_inflight_wrs < rhs.path_inflight_wrs;
    }
    if (lhs.path_inflight_bytes != rhs.path_inflight_bytes) {
        return lhs.path_inflight_bytes < rhs.path_inflight_bytes;
    }
    // C04: aggregate pressure of every path sharing the same imported target,
    // applied after the path's own pressure and before learned bandwidth.
    if (lhs.target_inflight_wrs != rhs.target_inflight_wrs) {
        return lhs.target_inflight_wrs < rhs.target_inflight_wrs;
    }
    if (lhs.target_inflight_bytes != rhs.target_inflight_bytes) {
        return lhs.target_inflight_bytes < rhs.target_inflight_bytes;
    }
    if (lhs.has_bandwidth_sample != rhs.has_bandwidth_sample)
        return lhs.has_bandwidth_sample;
    if (lhs.has_bandwidth_sample && lhs.ewma_bandwidth_bytes_per_second !=
                                        rhs.ewma_bandwidth_bytes_per_second) {
        return lhs.ewma_bandwidth_bytes_per_second >
               rhs.ewma_bandwidth_bytes_per_second;
    }
    if (lhs.retry_order != rhs.retry_order)
        return lhs.retry_order < rhs.retry_order;
    if (lhs.local_topology_id != rhs.local_topology_id)
        return lhs.local_topology_id < rhs.local_topology_id;
    return lhs.remote_device_id < rhs.remote_device_id;
}

}  // namespace mooncake::ub_reliability::core
