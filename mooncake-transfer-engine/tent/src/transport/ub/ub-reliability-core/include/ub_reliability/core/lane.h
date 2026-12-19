// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>

namespace mooncake::ub_reliability::core {

// Probe at most one complete turn while the host holds its pool lock.
// The host supplies the physical credit reservation. Start at zero for
// newest-first pools or at the next slot for round-robin pools.
template <class Reserve>
std::optional<size_t> reserveLane(size_t count, size_t start, Reserve reserve) {
    for (size_t i = 0; i < count; ++i) {
        const size_t index = (start + i) % count;
        if (reserve(index)) return index;
    }
    return std::nullopt;
}

enum class ClaimClosed : uint8_t {
    kNone = 0,
    kPoolStopping,     // beginStop() happened after the lease was taken
    kMemberRetired,    // member is no longer kInUse (retired/quarantined)
    kGenerationMoved,  // lane_generation no longer matches the lease snapshot
    kErrorEpochMoved,  // the member was retired after the lease was taken
};

// The pool owns synchronization. A valid lease must still identify a live
// member in the original generation with no intervening fault.
inline ClaimClosed checkClaim(bool stopping, bool live, uint64_t generation,
                              uint64_t leased_generation, uint64_t epoch,
                              uint64_t leased_epoch) noexcept {
    if (stopping) return ClaimClosed::kPoolStopping;
    if (!live) return ClaimClosed::kMemberRetired;
    if (generation != leased_generation) return ClaimClosed::kGenerationMoved;
    if (epoch != leased_epoch) return ClaimClosed::kErrorEpochMoved;
    return ClaimClosed::kNone;
}

}  // namespace mooncake::ub_reliability::core
