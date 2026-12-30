#pragma once

// Store UB health report: the raw per-port facts a store publishes to etcd,
// and the leader-side judgement over them.
//
// Design: docs/analyze/store-ub-health-isolation-design.md
//   §3.2 key contract  — what a store reports (facts only, no conclusion)
//   §4.1/§4.2          — how the leader CVM turns it into an isolation verdict
//
// Layering: this header is deliberately free of etcd, clock and store types so
// both sides share one wire contract and the judgement stays unit-testable.
// The store reports; every decision is taken by the leader CVM.

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace mooncake {
namespace cvm {

// Wire spellings of a port state. "degraded" (phy up, DL down) counts as down
// for the all-down test; "unknown" (sysfs read failed) counts as neither.
inline constexpr std::string_view kUbPortStateUp = "up";
inline constexpr std::string_view kUbPortStateDown = "down";
inline constexpr std::string_view kUbPortStateDegraded = "degraded";
inline constexpr std::string_view kUbPortStateUnknown = "unknown";

// One port: identity + state, nothing else (§3.2). entity+port is the port's
// ID card (port numbers repeat across devices); phy/dl bits and per-port edge
// counters stay in the store's local logs.
struct UbPortReportEntry {
    std::string entity;  // ubus entity name, e.g. "00001"
    uint32_t port{0};    // port<N> index
    std::string state;   // one of the kUbPortState* spellings
};

// Value of /cvm/<ns>/store_ub_health/<te_endpoint>: overwritten every store
// heartbeat (~3s) under the store's registration lease.
struct StoreUbHealthReport {
    // Same source as the stores/<endpoint> registration, so the leader can
    // reject a report left behind by a previous incarnation.
    std::string store_instance_id;
    int64_t report_ts_ms{0};  // store wall clock, diagnostics only
    // Total number of port state changes the store has observed. Never
    // seq_max: a change on a low-seq port would not move the maximum (§3.2).
    uint64_t ports_generation{0};
    uint32_t ports_total{0};
    std::vector<UbPortReportEntry> ports;
};

// One entry of the leader's health view: the parsed report plus the etcd
// ModRevision it was read at. That revision is the CAS token which keeps an
// evidence-based isolation from racing the next heartbeat (§4.3).
struct StoreUbHealthEntry {
    StoreUbHealthReport report;
    int64_t mod_revision{0};
};

// JSON codec for the report value. Parse rejects anything that is not a
// well-formed report (the leader then falls back to the pure lease path).
// Unknown members are ignored so a newer store stays readable by an older
// leader; a malformed port entry fails the whole parse rather than silently
// dropping a port that might be up.
bool SerializeStoreUbHealthReport(const StoreUbHealthReport& report,
                                  std::string& out);
bool ParseStoreUbHealthReport(std::string_view in, StoreUbHealthReport& out);

// What the leader knows about one store's UB ports in a reconcile round (§4.2).
enum class UbHealthState {
    // No usable report: key missing, instance mismatch or parse failure.
    // Treated as healthy so old stores and rolling upgrades keep the pure
    // lease path.
    kNoReport,
    kHealthy,    // up >= 1
    kAllDown,    // up == 0 && down > 0 (degraded counts as down)
    kAmbiguous,  // up == 0 && down == 0: observation failed, not a fault
};

const char* UbHealthStateName(UbHealthState state);

// Truth table over one report (§4.2). Never returns kNoReport; an empty port
// list is ambiguous, not a fault. Unrecognized state spellings count as
// unknown, so a future state can never trigger isolation on its own.
UbHealthState EvaluateStoreUbHealth(const StoreUbHealthReport& report);

// The isolation flag the leader wants for one lease-managed segment (§4.1):
//   lease dead                -> isolate (existing lease path)
//   lease live + all ports down -> isolate on UB evidence
//   lease live + healthy / no report -> recover (existing recovery path)
//   lease live + ambiguous    -> keep the current flag (INV-2: observation
//                                failure must neither isolate nor recover)
// Pure, so the combination is testable without etcd.
bool WantStoreSegmentIsolated(bool lease_live, bool current_isolated,
                              UbHealthState ub);

}  // namespace cvm
}  // namespace mooncake
