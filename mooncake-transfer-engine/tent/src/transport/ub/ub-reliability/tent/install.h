// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <map>
#include <set>
#include <string>
#include <vector>

#include "tent/transport/ub/params.h"
#include "tent/transport/ub/urma_adapter.h"

namespace mooncake::tent::ub {

inline constexpr uint16_t kUrmaTransportModeRm = 0x1;
inline constexpr uint16_t kUrmaTransportModeRc = 0x1 << 1;
inline constexpr uint16_t kUrmaTransportModeUm = 0x1 << 2;
inline constexpr uint16_t kUrmaTransportModeMask =
    kUrmaTransportModeRm | kUrmaTransportModeRc | kUrmaTransportModeUm;
inline constexpr uint8_t kUrmaMaxPriority = 15;
inline constexpr size_t kUrmaPriorityCount = 16;
inline constexpr uint8_t kUrmaTpTypeRtp = 0;
inline constexpr uint8_t kUrmaTpTypeCtp = 1;
inline constexpr uint32_t kUrmaTpTypeRtpMask = 1U << kUrmaTpTypeRtp;
inline constexpr uint32_t kUrmaTpTypeCtpMask = 1U << kUrmaTpTypeCtp;

// LocalSendProfile is derived only from trusted local provider capabilities.
// bind_tp_type_mask is never accepted as a peer-supplied JFS configuration.
struct LocalSendProfile {
    uint16_t trans_mode = kUrmaTransportModeRm;
    uint8_t priority = kUrmaMaxPriority;
    uint32_t bind_tp_type_mask = 0;
    DeviceCapabilities local_capabilities;
};

Status buildLocalSendProfile(const DeviceInfo&, int64_t, LocalSendProfile&);

struct QueueDepths {
    uint32_t jfc, jfr, jfs, probe;
};
QueueDepths queueDepths(const DeviceCapabilities& caps, uint32_t probe_depth);

struct EidScope {
    std::string key;
    bool trusted{};
};
EidScope eidScopeForEid(const std::string& eid, bool only_parallel = true);
bool sameEidScope(const std::string& a, const std::string& b,
                  bool only_parallel = true);

// Host-only deployment inputs. The device never reads Config or JSON.
struct InstallPlan {
    bool pool{}, probe{}, physical_only{}, jetty_reuse{};
    uint32_t members{6}, eids_per_device{1}, interval_ms{1000},
        timeout_ms{1000}, backoff_ms{30000}, refill_ms{50}, retire_interval{8};
    uint32_t max_targets{8}, max_jettys{}, replacement_reserve{2};
    bool require_scope{true}, declared_scope{true}, only_parallel{true},
        claim{true};
    uint32_t credit_reserve{16}, probe_depth{64}, quarantine_budget{64},
        tombstone_budget{1024}, refresh_ms{30000}, retry_ms{1000};
    uint32_t handshake_threads{2}, handshake_timeout_ms{2000},
        withdraw_grace{3};
    bool verbose{}, enforce_adjacency{true}, require_peer_ports{};
    uint32_t source_page_size{}, refill_extra{6}, drain_batch{64},
        cooldown_ms{1000}, stop_ms{1000};
    uint32_t sample_every{}, dump_limit{}, post_rejection_cap{8},
        peer_budget{4};
    uint32_t max_inflight_per_port{1};
    uint32_t param_error_invalidate_threshold{3};
    uint32_t min_members{6}, max_creating_per_key{2};
    std::vector<std::string> probe_filter;
    struct PeerGraph {
        std::set<std::string> eids;
        std::vector<std::vector<std::string>> edges;
    };
    std::vector<PeerGraph> graphs;
    struct Port {
        std::string id, bind, eid;
        std::vector<std::string> remote_eids;
    };
    std::vector<Port> ports;
    std::vector<DeviceInfo> selected;
    bool reliable() const { return pool || probe; }
    bool probes(const DeviceInfo& device) const;
};

Status planInstallation(const Config& config, const UbParams& params,
                        const std::vector<DeviceInfo>& snapshot,
                        const std::set<std::string>& topology,
                        InstallPlan& plan);

// Keep the original adapter alive until all physical contexts close, including
// rollback after partially opening the selected ports.
struct ReliabilityBinding {
    struct TargetReservation;
    InstallPlan plan;
    std::shared_ptr<TargetReservation> targets;
    std::shared_ptr<UrmaAdapter> provider;
    std::vector<ContextPtr> physical;

    // One pooled logical Jetty publishes all per-rail targets. Keep the
    // configured count available for local pool sizing and path quotas.
    [[nodiscard]] uint32_t endpointJettyCount(const UbParams& params) const {
        return plan.pool ? 1u : params.jetty_per_endpoint;
    }

    Status install(const Config& config, UbParams& params,
                   const std::set<std::string>& topology,
                   std::vector<DeviceInfo>& snapshot,
                   std::shared_ptr<UrmaAdapter>& adapter);
    Status release(std::shared_ptr<UrmaAdapter>& adapter);
};

}  // namespace mooncake::tent::ub
