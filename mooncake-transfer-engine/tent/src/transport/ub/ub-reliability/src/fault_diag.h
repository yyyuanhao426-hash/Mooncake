// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "internal.h"

#include <sstream>

namespace mooncake::ub_reliability::diag {

inline int64_t elapsedUs(Clock::time_point start, Clock::time_point end) {
    return start == Clock::time_point{}
               ? -1
               : std::chrono::duration_cast<std::chrono::microseconds>(end -
                                                                       start)
                     .count();
}

struct Eid {
    const urma_eid_t& id;
};
inline std::ostream& operator<<(std::ostream& os, Eid eid) {
    constexpr char digits[] = "0123456789abcdef";
    for (size_t i = 0; i < sizeof(eid.id.raw); ++i) {
        if (i && i % 2 == 0) os << ':';
        const auto byte = eid.id.raw[i];
        os << digits[byte >> 4] << digits[byte & 15];
    }
    return os;
}

struct Remote {
    const Edge& edge;
};
inline std::ostream& operator<<(std::ostream& os, Remote remote) {
    const auto& peer = remote.edge.peer;
    return os << " remote_eid=" << Eid{peer.jetty.jetty_id.eid}
              << " remote_jetty=" << peer.jetty.jetty_id.id
              << " incarnation=" << peer.incarnation
              << " target_epoch=" << peer.version.target_epoch;
}

template <class... Args>
void log(const Options& options, const Rail& rail, const char* event,
         const Args&... args) noexcept {
    if (!options.fault_log) return;
    try {
        std::ostringstream line;
        line << event << " time_ns="
             << std::chrono::duration_cast<std::chrono::nanoseconds>(
                    Clock::now().time_since_epoch())
                    .count()
             << " rail=" << rail.id << " device_group=" << rail.device_group
             << " eid_index=" << rail.context->eid_index
             << " local_eid=" << Eid{rail.context->eid};
        (line << ... << args);
        options.fault_log(line.str().c_str());
    } catch (...) {
        // Keep allocation and formatting failures out of recovery.
    }
}

inline void pathStats(const Options& options, const PathTraffic& path,
                      Clock::time_point end, std::chrono::nanoseconds elapsed,
                      bool final) noexcept {
    try {
        const auto& w = path.window;
        const auto bytes = w.read_bytes + w.write_bytes;
        std::ostringstream line;
        line << "ub_rm_path_stats end_ns="
             << std::chrono::duration_cast<std::chrono::nanoseconds>(
                    end.time_since_epoch())
                    .count()
             << " interval_ns=" << elapsed.count() << " final=" << final
             << " rail=" << path.rail << " device_group=" << path.device_group
             << " eid_index=" << path.eid_index
             << " local_eid=" << Eid{path.local}
             << " remote_eid=" << Eid{path.remote}
             << " completed_bytes=" << bytes
             << " completed_wrs=" << w.completed_wrs
             << " read_bytes=" << w.read_bytes
             << " write_bytes=" << w.write_bytes << " bandwidth_GBps="
             << static_cast<double>(bytes) / elapsed.count()
             << " inflight_bytes=" << w.inflight_bytes
             << " inflight_wrs=" << w.inflight_wrs
             << " retry_count=" << w.retries << " error_count=" << w.errors
             << " isolated=" << w.isolated << " eligible=" << w.eligible;
        options.path_stats_log(line.str().c_str());
    } catch (...) {
        // Diagnostics must not disrupt maintenance or shutdown.
    }
}

inline void pool(const Options& options, const Lane& lane) {
    if (!options.fault_log) return;
    size_t isolated = 0, verifying = 0;
    for (const auto& e : lane.edges) {
        if (e->retired) continue;
        isolated += e->isolated;
        verifying += e->verify;
    }
    log(options, lane.rail, "ub_rm_pool_stats", " generation=", lane.generation,
        " eligible=", lane.eligible, " probe_enabled=",
        lane.rail.probe_enabled && (options.native_probe || options.probe),
        " desired=", lane.desired, " serving=", lane.serving,
        " idle=", lane.idle.size(), " retired=", lane.retired,
        " quarantined=", lane.quarantined, " verifying=", verifying,
        " isolated=", isolated, " faults_total=", lane.stats.faults,
        " retired_total=", lane.stats.retired,
        " deleted_total=", lane.stats.deleted,
        " refilled_total=", lane.stats.refilled,
        " refill_errors_total=", lane.stats.refill_errors);
}

inline void fault(const Options& options, Lane& lane, const Pending& p,
                  const char* source, int code) {
    if (!options.fault_log || !p.routed) return;
    ++lane.stats.faults;
    const auto* jetty = lane.slots[p.slot].jetty;
    log(options, lane.rail, "ub_rm_fault", Remote{*p.target->edges[p.route]},
        " source=", source, " code=", code,
        " jetty=", jetty ? jetty->jetty_id.id : 0, " token=", p.cookie,
        " attempt=", p.token,
        " post_to_fault_us=", elapsedUs(p.posted, Clock::now()));
}
}  // namespace mooncake::ub_reliability::diag
