// Copyright (c) 2026 Mooncake Authors.
//
// UbHealthReporter: store-side publisher of the UB port health report.
//
// Design: docs/analyze/store-ub-health-isolation-design.md §3.
//
// Pure reporter: it turns the watcher's port table into one health key per
// registered endpoint and nothing else. No judgement (the leader CVM decides),
// no thread (it rides the store lease loop, ~3s), no retry state machine (the
// next cycle overwrites). Reporting runs on the lease thread, so a reporter
// that stalls stops the keepalive too -- liveness and evidence expire together.
//
// Any failure degrades to logging: reporting never fails setup and never
// touches the data path. The etcd writes belong to the lease thread: mount and
// unmount only ask for a report, they never wait for one.

#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "ub/ub_port_watcher.h"

namespace mooncake {

struct UbHealthReporterConfig {
    // MC_UB_HEALTH_REPORT; false is the one-switch rollback to the pure lease
    // path (no key is written).
    bool enabled = true;

    // Environment-driven; an invalid value falls back to the default with a
    // WARNING and never fails startup.
    static UbHealthReporterConfig FromEnvironment();
};

// One etcd write: PutWithLease(key, value, lease_id), true on success.
// Injected so the reporter is testable without etcd; the client installs the
// EtcdHelper-backed version.
using UbHealthPutFn = std::function<bool(
    const std::string& key, const std::string& value, int64_t lease_id)>;

// The watcher's current port table (UbPortWatcher::SnapshotRecords).
using UbPortSnapshotFn = std::function<std::vector<UbPortRecord>()>;

// Conclusion edge of one report, for the fault-chain logs. Pure so the
// decision is testable without a log sink.
enum class UbHealthReportEdge {
    kNone,       // no conclusion change: steady state, or nothing conclusive
    kStarted,    // first conclusive report, at least one port up
    kAllDown,    // up == 0 with at least one down port (degraded counts down)
    kRecovered,  // up > 0 again after an all-down report
};

// prev_up: up-port count of the previous conclusively written report (-1 when
// there is none yet); up / down: this report's counts. A report without any
// conclusion (all unknown, or no ports at all) is never an edge, and it does
// not reset the previous conclusion either.
UbHealthReportEdge UbHealthReportEdgeOf(int prev_up, int up, int down);

// Calls are serialized internally, so a caller may report from any thread.
// The store client still reports only from its lease thread (a reporter that
// stalls must stop the keepalive as well, INV-3); the lock is the safety net
// for the report state, not a license to report from a business thread.
class UbHealthReporter {
   public:
    UbHealthReporter(UbHealthReporterConfig config, UbPortSnapshotFn snapshot,
                     UbHealthPutFn put);

    // One report cycle: one snapshot, then one PutWithLease per endpoint with
    // the same payload. Returns how many keys were written. Never throws.
    //
    // Writes nothing when disabled or when namespace / instance / lease is
    // missing, and while no port has ever been observed (no UB bus or watcher
    // no-op: the leader must keep the pure lease path for such stores). Once
    // ports were seen, an empty port table (every UB device hot-unplugged)
    // publishes an empty report instead of going silent, so the leader stops
    // reading a report that no longer reflects anything.
    size_t ReportOnce(const std::string& cluster_namespace,
                      const std::vector<std::string>& endpoints,
                      const std::string& store_instance_id, int64_t lease_id);

    // Total port state changes observed so far (reported as ports_generation).
    uint64_t ports_generation() const;

    // Up-port count of the last conclusively written report, -1 before the
    // first one. Exposed for tests: the edge logs are driven by this state.
    int last_written_up() const;

   private:
    // Advances generation_ from the per-port state_seq deltas plus hotplug
    // additions/removals. Never seq_max: a change on a low-seq port would not
    // move the maximum and the leader would miss it (§3.2).
    void AdvanceGeneration(const std::vector<UbPortRecord>& records);

    mutable std::mutex mu_;
    UbHealthReporterConfig cfg_;
    UbPortSnapshotFn snapshot_;
    UbHealthPutFn put_;
    uint64_t generation_{0};
    std::map<std::pair<std::string, uint32_t>, uint64_t> last_seq_;
    bool seen_ports_{false};
    bool logged_no_ports_{false};
    bool logged_ports_gone_{false};
    int last_written_up_{-1};
    bool started_logged_{false};
};

}  // namespace mooncake
