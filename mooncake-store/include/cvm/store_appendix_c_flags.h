#pragma once

#include <cstdlib>
#include <cstring>

// Kill switches for the Store appendix C fixes (store-appendix-c-fix-design.md
// §6.6). Every gate defaults to true, so the fixed behaviour is the default
// and one env var restores the previous behaviour for an A/B comparison or an
// emergency rollback. Values are resolved once per process on first use.
//
// The one exception is MC_STORE_ALLOW_UNMANAGED_MOUNT: it is a compatibility
// knob for pre-lease clients and defaults to false (the mount is rejected).

namespace mooncake {
namespace cvm {

namespace detail {

// Accepts true/false, 1/0, yes/no and on/off, case-insensitively. Anything
// else falls back to the default so a typo cannot silently disable a fix.
inline bool ReadBoolEnv(const char* name, bool fallback) {
    const char* raw = std::getenv(name);
    if (raw == nullptr || *raw == '\0') return fallback;
    char lowered[8] = {0};
    const size_t len = std::strlen(raw);
    if (len >= sizeof(lowered)) return fallback;
    for (size_t i = 0; i < len; ++i) {
        char c = raw[i];
        lowered[i] = (c >= 'A' && c <= 'Z') ? static_cast<char>(c - 'A' + 'a')
                                            : c;
    }
    if (std::strcmp(lowered, "true") == 0 || std::strcmp(lowered, "1") == 0 ||
        std::strcmp(lowered, "yes") == 0 || std::strcmp(lowered, "on") == 0) {
        return true;
    }
    if (std::strcmp(lowered, "false") == 0 || std::strcmp(lowered, "0") == 0 ||
        std::strcmp(lowered, "no") == 0 || std::strcmp(lowered, "off") == 0) {
        return false;
    }
    return fallback;
}

}  // namespace detail

// C02: create-only endpoint registration, CAS lease swap and the low-frequency
// ownership re-check. false falls back to the unconditional PutWithLease.
inline bool StoreRegCasEnabled() {
    static const bool enabled = detail::ReadBoolEnv("MC_STORE_REG_CAS", true);
    return enabled;
}

// C03: the segment descriptor publication carries the mounting client's
// identity, fences on the registration ModRevision and keeps the segment
// unallocatable until the publication is confirmed.
inline bool StorePublishGateEnabled() {
    static const bool enabled =
        detail::ReadBoolEnv("MC_STORE_PUBLISH_GATE", true);
    return enabled;
}

// C03 compatibility: allow a mount whose endpoint has no Store registration
// (pre-lease clients). Off by default; such a segment stays unmanaged and the
// reconcile loop skips it.
inline bool StoreAllowUnmanagedMount() {
    static const bool enabled =
        detail::ReadBoolEnv("MC_STORE_ALLOW_UNMANAGED_MOUNT", false);
    return enabled;
}

// C08: the lease loop snapshots under the lock and runs every etcd call
// outside it, keeping the keepalive ahead of cleanup and lease replacement.
inline bool StoreLeaseLockFreeEnabled() {
    static const bool enabled =
        detail::ReadBoolEnv("MC_STORE_LEASE_LOCKFREE", true);
    return enabled;
}

// C47: a mount that is definitely refused unregisters the transfer-engine
// memory it just registered; an unknown outcome is verified before any
// compensation.
inline bool StoreMountPairedCleanupEnabled() {
    static const bool enabled =
        detail::ReadBoolEnv("MC_STORE_MOUNT_PAIRED_CLEANUP", true);
    return enabled;
}

// C42: the submaster heartbeat fan-out skips only the address the main ping
// actually covered in this round.
inline bool StoreHeartbeatTargetAwareEnabled() {
    static const bool enabled =
        detail::ReadBoolEnv("MC_STORE_HEARTBEAT_TARGET_AWARE", true);
    return enabled;
}

// C09/C14: isolation is filtered by segment id (plus the store incarnation)
// instead of by endpoint / segment name.
inline bool StoreIsolationByIdEnabled() {
    static const bool enabled =
        detail::ReadBoolEnv("MC_STORE_ISOLATION_BY_ID", true);
    return enabled;
}

// C81: the isolation transaction starts from LeaderCompares (leader key value
// and ModRevision) instead of the member registration alone.
inline bool StoreIsolationLeaderFenceEnabled() {
    static const bool enabled =
        detail::ReadBoolEnv("MC_STORE_ISOLATION_LEADER_FENCE", true);
    return enabled;
}

// C33: segment descriptors and mount entries are deleted as exact keys
// instead of through a PrefixEnd range.
inline bool StoreExactDeleteEnabled() {
    static const bool enabled =
        detail::ReadBoolEnv("MC_STORE_EXACT_DELETE", true);
    return enabled;
}

// C50: the leader's store reconcile scans in bounded batches with a per-round
// time budget and reports progress.
inline bool StoreReconcileBatchedEnabled() {
    static const bool enabled =
        detail::ReadBoolEnv("MC_STORE_RECONCILE_BATCHED", true);
    return enabled;
}

}  // namespace cvm
}  // namespace mooncake
