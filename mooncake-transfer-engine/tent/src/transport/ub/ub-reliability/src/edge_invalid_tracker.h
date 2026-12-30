// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <map>
#include <set>

namespace mooncake::ub_reliability {

// Access is serialized by Device::Impl::lock. Keep evidence separate from
// probe health: a malformed declared connection is invalid for this install.
template <class Key>
class ConsecutiveErrorTracker {
   public:
    explicit ConsecutiveErrorTracker(uint32_t threshold)
        : threshold_(threshold) {}
    bool noteError(const Key& key) {
        if (threshold_ <= 1 || !key.valid()) return true;
        auto& n = streak_[key];
        if (n < threshold_) ++n;
        return n >= threshold_;
    }
    void noteSuccess(const Key& key) { streak_.erase(key); }

   private:
    uint32_t threshold_;
    std::map<Key, uint32_t> streak_;
};

template <class Key>
class ParamErrorEdgeTracker {
   public:
    explicit ParamErrorEdgeTracker(uint32_t threshold)
        : enabled_(threshold != 0), streak_(threshold) {}
    bool noteError(const Key& key) {
        if (!enabled_ || !key.valid() || invalid(key) ||
            !streak_.noteError(key))
            return false;
        streak_.noteSuccess(key);
        return invalid_.insert(key).second;
    }
    void noteSuccess(const Key& key) { streak_.noteSuccess(key); }
    bool invalid(const Key& key) const { return invalid_.count(key) != 0; }

   private:
    bool enabled_;
    ConsecutiveErrorTracker<Key> streak_;
    std::set<Key> invalid_;
};

}  // namespace mooncake::ub_reliability
