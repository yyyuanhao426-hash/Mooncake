// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "install.h"

#include <algorithm>
#include <cctype>
#include <limits>
#include <tuple>
#include <unistd.h>

#include "tent/transport/ub/device_selection.h"

namespace mooncake::tent::ub {
QueueDepths queueDepths(const DeviceCapabilities& caps, uint32_t probe_depth) {
    // Discovery can omit a limit. Do not turn an unknown depth into a
    // zero-depth request. The provider still validates every create call.
    auto limit = [](uint32_t n, uint32_t cap) {
        return cap ? std::min(n, cap) : n;
    };
    const JfcOptions cq;
    const auto jfc = limit(cq.depth, caps.max_jfc_depth);
    const auto jfr =
        limit(std::min(cq.receiver_depth, jfc), caps.max_jfr_depth);
    const auto jfs = limit(JettyOptions{}.depth, caps.max_jetty_depth);
    // Match the independent RM probe queues. Some providers reject a
    // depth-one send queue even though the probe posts one byte at a time.
    const auto probe =
        limit(limit(std::max(1024u, probe_depth), caps.max_jfc_depth),
              caps.max_jetty_depth);
    return {jfc, jfr, jfs, probe};
}

Status buildLocalSendProfile(const DeviceInfo& device, int64_t priority,
                             LocalSendProfile& output) {
    const auto& capabilities = device.capabilities;
    if (priority < 0 || priority > kUrmaMaxPriority) {
        return Status::InvalidArgument("URMA JFS priority must be in [0, 15]");
    }
    if ((capabilities.transport_modes &
         static_cast<uint16_t>(~kUrmaTransportModeMask)) != 0 ||
        (capabilities.transport_modes & kUrmaTransportModeRm) == 0) {
        return Status::InvalidArgument(
            "URMA device transport_modes must be valid and include RM");
    }
    // Some providers report rm_tp_cap=0 despite exposing CTP in the priority
    // table.
    uint8_t selected_priority = static_cast<uint8_t>(priority);
    uint32_t bind_tp_type_mask =
        capabilities
            .priority_tp_type_masks[static_cast<size_t>(selected_priority)];
    if ((bind_tp_type_mask & kUrmaTpTypeCtpMask) == 0) {
        bool ctp_priority_found = false;
        for (uint8_t candidate = 0; candidate < kUrmaPriorityCount;
             ++candidate) {
            const uint32_t candidate_mask =
                capabilities.priority_tp_type_masks[candidate];
            if ((candidate_mask & kUrmaTpTypeCtpMask) != 0) {
                selected_priority = candidate;
                bind_tp_type_mask = candidate_mask;
                ctp_priority_found = true;
                break;
            }
        }
        if (!ctp_priority_found) {
            return Status::InvalidArgument(
                "URMA JFS priority does not support the remote CTP target");
        }
    }

    LocalSendProfile profile;
    profile.priority = selected_priority;
    profile.bind_tp_type_mask = bind_tp_type_mask;
    profile.local_capabilities = capabilities;
    output = profile;
    return Status::OK();
}

bool InstallPlan::probes(const DeviceInfo& device) const {
    if (!probe) return false;
    if (probe_filter.empty()) return true;
    const auto short_name =
        device.native_device_name + ":eid" + std::to_string(device.eid_index);
    return std::any_of(
        probe_filter.begin(), probe_filter.end(), [&](const auto& name) {
            return name == device.native_device_name ||
                   name == device.topology_name || name == short_name;
        });
}

namespace {
using Json = nlohmann::json;
constexpr uint16_t kRm = 1;

Status invalid(const std::string& why) {
    return Status::InvalidArgument("transports/ub/" + why);
}

bool matches(const DeviceInfo& d, const std::string& name) {
    return d.native_device_name == name || d.topology_name == name;
}

bool canonical(const std::string& eid) {
    if (eid.size() != 39) return false;
    bool nonzero = false;
    for (size_t i = 0; i < eid.size(); ++i) {
        if (i % 5 == 4) {
            if (eid[i] != ':') return false;
        } else {
            if (!std::isxdigit(static_cast<unsigned char>(eid[i])))
                return false;
            nonzero |= eid[i] != '0';
        }
    }
    return nonzero;
}

std::string normalizeEid(std::string eid) {
    for (auto& c : eid) c = std::tolower(static_cast<unsigned char>(c));
    return eid;
}

}  // namespace

// Keep the first two groups and the selected suffix of the third group.
EidScope eidScopeForEid(const std::string& eid, bool only_parallel) {
    if (!canonical(eid)) return {};
    const size_t digits = only_parallel ? 2 : 1;
    return {normalizeEid(eid.substr(0, 10) + eid.substr(14 - digits, digits)),
            true};
}

bool sameEidScope(const std::string& a, const std::string& b,
                  bool only_parallel) {
    const auto left = eidScopeForEid(a, only_parallel);
    const auto right = eidScopeForEid(b, only_parallel);
    return !left.trusted || !right.trusted || left.key == right.key;
}

namespace {
Status readPorts(const Json& probe, InstallPlan& plan) {
    if (!probe.contains("local_ports") && !probe.contains("peers") &&
        !probe.contains("adjacency"))
        return Status::OK();
    if (!plan.probe)
        return invalid("probe/enabled=true required for declared topology");
    const auto& ports = probe.at("local_ports");
    const auto& peers = probe.at("peers");
    const auto& graph = probe.at("adjacency");
    if (!ports.is_array() || ports.empty() || !peers.is_object() ||
        peers.empty() || !graph.is_object() || graph.size() != peers.size())
        return invalid(
            "probe requires local_ports, peers and complete adjacency");
    std::set<std::string> local;
    for (const auto& entry : ports) {
        InstallPlan::Port port;
        if (entry.is_string()) {
            port.id = port.bind = entry.get<std::string>();
        } else {
            port.id = entry.at("id").get<std::string>();
            port.bind = entry.at("bind").get<std::string>();
            port.eid = normalizeEid(entry.value("eid", ""));
        }
        if (port.id.empty() || port.id.size() > 64 || port.bind.empty() ||
            (!port.eid.empty() && !canonical(port.eid)) ||
            !local.insert(port.id).second)
            return invalid("probe/local_ports invalid or duplicate binding");
        plan.ports.push_back(std::move(port));
    }
    for (const auto& [name, peer] : peers.items()) {
        const auto& remote = peer.at("ports");
        const auto& edges = graph.at(name);
        if (name.empty() || !remote.is_array() || remote.empty() ||
            !edges.is_object() || edges.size() != local.size())
            return invalid("probe/adjacency incomplete peer " + name);
        std::map<std::string, std::string> ids;
        std::set<std::string> eids;
        for (const auto& item : remote) {
            auto id = item.at("id").get<std::string>();
            auto eid = normalizeEid(item.at("eid").get<std::string>());
            if (id.empty() || !canonical(eid) || !ids.emplace(id, eid).second ||
                !eids.insert(eid).second)
                return invalid("probe/peers invalid or duplicate port");
        }
        auto& declared = plan.graphs.emplace_back();
        declared.eids = eids;
        for (auto& p : plan.ports) {
            auto& links = declared.edges.emplace_back();
            const auto& adjacent = edges.at(p.id);
            if (!adjacent.is_array() || adjacent.empty())
                return invalid("probe/adjacency missing remote port");
            std::set<std::string> used;
            for (const auto& item : adjacent) {
                auto id = item.get<std::string>();
                if (!ids.count(id) || !used.insert(id).second)
                    return invalid(
                        "probe/adjacency unknown or duplicate remote id");
                p.remote_eids.push_back(ids.at(id));
                links.push_back(ids.at(id));
            }
        }
    }
    return Status::OK();
}

Status settings(const Json& cfg, const UbParams& params, InstallPlan& p) {
    if (!cfg.is_object()) return invalid(" must be an object");
    if (cfg.contains("runtime_profile"))
        return invalid(
            "runtime_profile is obsolete. Use trans_mode and "
            "jetty_pool/enable");
    auto pool = cfg.value("jetty_pool", Json::object());
    auto probe = cfg.value("probe", Json::object());
    auto send = cfg.value("send_pool", Json::object());
    p.pool = pool.value("enable", false);
    p.probe = probe.value("enabled", false);
    if ((p.reliable() || cfg.contains("queue_budget") ||
         cfg.contains("business_queue_budget")) &&
        params.queue_budget < params.max_slices_per_task)
        return invalid("queue_budget below max_slices_per_task");
    p.physical_only = cfg.value("physical_only", p.pool);
    if (p.reliable() && params.bonding.transport_mode != TransportMode::kRm)
        return invalid(
            "jetty_pool/enable and probe/enabled require trans_mode=rm");
    if (p.pool &&
        (!p.physical_only || pool.value("force_disable", false) ||
         !pool.value("async_drain", true) ||
         !send.value("background_refill", true) ||
         !send.value("background_delete", true) ||
         cfg.value("jetty_reuse", Json::object()).value("enable", false)))
        return invalid(
            "jetty_pool/enable conflicts with physical_only, force_disable, "
            "async_drain, background_refill/delete or jetty_reuse");
    auto number = [](const Json& data, const char* key, uint32_t& out,
                     bool zero = false) -> Status {
        if (!data.contains(key)) return Status::OK();
        const auto& n = data.at(key);
        if (!n.is_number_integer() || n < (zero ? 0 : 1) || n > UINT32_MAX)
            return invalid(std::string(key) + " invalid integer");
        out = n.get<uint32_t>();
        return Status::OK();
    };
    // Keep validating the legacy deployment schema for on-demand probes.
    auto protocol =
        cfg.value("bootstrap", Json::object()).value("protocol", "auto");
    if (protocol != "auto" && protocol != "v1" && protocol != "v2")
        return invalid("unknown bootstrap/protocol");
    const auto observable = cfg.value("observability", Json::object());
    p.verbose = observable.value("verbose_events", false);
    CHECK_STATUS(number(observable, "sample_every", p.sample_every, true));
    CHECK_STATUS(number(observable, "topology_dump_limit", p.dump_limit, true));
    uint32_t unused{};
    CHECK_STATUS(number(send, "max_creating_per_key", p.max_creating_per_key));
    CHECK_STATUS(number(pool, "cooldown_ms", p.cooldown_ms));
    CHECK_STATUS(number(pool, "drain_flush_batch", p.drain_batch));
    CHECK_STATUS(number(pool, "stop_timeout_ms", p.stop_ms));
    CHECK_STATUS(number(probe, "source_page_size", p.source_page_size, true));
    if (p.probe && p.source_page_size) {
        const auto page = ::sysconf(_SC_PAGESIZE);
        if (page <= 0 || p.source_page_size % page)
            return invalid(
                "probe/source_page_size must be a multiple of the system page "
                "size");
    }
    for (auto k : {"drain_quarantine_threshold", "retire_timeout_ms"})
        CHECK_STATUS(number(pool, k, unused));
    for (auto k : {"business_fault_grace_ms", "area_reimport_threshold",
                   "credit_reserve"})
        CHECK_STATUS(number(probe, k, unused, true));
    for (auto k : {"failure_threshold", "max_retired_generations_per_port"})
        CHECK_STATUS(number(probe, k, unused));
    CHECK_STATUS(number(probe, "post_rejection_cap", p.post_rejection_cap));
    CHECK_STATUS(number(probe, "peer_budget", p.peer_budget));
    CHECK_STATUS(
        number(probe, "max_inflight_per_port", p.max_inflight_per_port));
    CHECK_STATUS(number(probe.value("adjacency_policy", Json::object()),
                        "param_error_invalidate_threshold",
                        p.param_error_invalidate_threshold, true));
    const auto test = probe.value("test", Json::object());
    CHECK_STATUS(number(test, "interval_ms", unused));
    if (test.value("periodic_all", false) || !test.value("apply_health", true))
        return invalid(
            "probe test overrides require an injected test provider");
    p.enforce_adjacency = probe.value("enforce_adjacency", true);
    if (probe.contains("device_filter")) {
        const auto& filter = probe.at("device_filter");
        if (filter.is_string())
            p.probe_filter.push_back(filter.get<std::string>());
        else
            p.probe_filter = filter.get<std::vector<std::string>>();
        for (auto& name : p.probe_filter)
            if (name.empty()) return invalid("empty probe/device_filter entry");
    }
    const auto auto_import = cfg.value("auto_import", Json::object());
    CHECK_STATUS(number(auto_import, "eids_per_device", p.eids_per_device));
    p.only_parallel = auto_import.value("only_parallel", true);
    p.require_scope = cfg.value("require_same_eid_scope", true);
    p.declared_scope = probe.value("adjacency_policy", Json::object())
                           .value("require_same_eid_scope", true);
    if (probe.contains("local_ports") &&
        (!params.device_filter.empty() ||
         !probe.value("device_filter", Json::array()).empty()))
        return invalid(
            "declared probe ports cannot be combined with device_filter");
    p.jetty_reuse =
        cfg.value("jetty_reuse", Json::object()).value("enable", false);
    if (p.jetty_reuse && params.bonding.transport_mode != TransportMode::kRm)
        return invalid("jetty_reuse requires RM");
    // Validate explicitly supplied values even when the pool is dormant.
    {
        const auto budget = cfg.value("native_budget", Json::object());
        CHECK_STATUS(number(cfg, "max_target_jetties_per_node", p.max_targets));
        CHECK_STATUS(
            number(budget, "max_jetty_per_device", p.max_jettys, true));
        CHECK_STATUS(
            number(budget, "replacement_reserve", p.replacement_reserve, true));
        p.claim = pool.value("claim", Json::object()).value("enabled", true);
        CHECK_STATUS(
            number(send, "jfc_credit_reserve", p.credit_reserve, true));
        CHECK_STATUS(number(cfg, "quarantine_budget", p.quarantine_budget));
        CHECK_STATUS(number(cfg, "tombstone_budget", p.tombstone_budget));
        auto renamed = [&](const char* key, const char* old, uint32_t& val) {
            if (pool.contains(key) && send.contains(old) &&
                pool.at(key) != send.at(old))
                return invalid(std::string("duplicate pool setting ") + key);
            return send.contains(old) ? number(send, old, val)
                                      : number(pool, key, val);
        };
        // Either explicit serving key overrides the per-endpoint default.
        if (p.pool) p.members = params.jetty_per_endpoint;
        CHECK_STATUS(renamed("business_desired_serving", "desired_per_context",
                             p.members));
        p.refill_extra = p.members;
        CHECK_STATUS(
            number(pool, "business_refill_extra_size", p.refill_extra, true));
        p.min_members = p.members;
        if (cfg.contains("jetty_per_endpoint") &&
            (p.pool || pool.contains("business_min_size")))
            p.min_members = params.jetty_per_endpoint;
        CHECK_STATUS(number(pool, "business_min_size", p.min_members));
        if (cfg.contains("jetty_per_endpoint") &&
            pool.contains("business_min_size") &&
            p.min_members != params.jetty_per_endpoint)
            return invalid(
                "business_min_size conflicts with jetty_per_endpoint");
        uint32_t maximum = p.members;
        CHECK_STATUS(number(pool, "business_max_size", maximum));
        if (p.pool && (p.members < p.min_members || p.members > maximum))
            return invalid("business_desired_serving outside pool limits");
        uint32_t initial = p.members;
        CHECK_STATUS(number(pool, "business_initial_size", initial));
        CHECK_STATUS(
            renamed("refill_interval_ms", "refill_interval_ms", p.refill_ms));
        if (p.members > UINT16_MAX || initial != p.members)
            return invalid(
                "jetty_pool requires initial_size equal to desired_serving in "
                "[1,65535]");
    }
    if (!probe.value("stop_on_recovery", true) || probe.contains("target_map"))
        return invalid("invalid probe recovery or obsolete target_map");
    uint32_t successes = 1;
    CHECK_STATUS(number(probe, "recover_success_threshold", successes));
    if (successes != 1)
        return invalid("probe recovery requires a single success");
    if (p.probe) {
        // In automatic discovery the old "pool" default resolved to a
        // standalone probe provider with a dedicated completion queue.
        const auto provider = probe.value("provider", "standalone");
        const bool automatic =
            !probe.contains("local_ports") && provider == "pool";
        if ((!automatic && provider != "standalone") ||
            probe.value("jfc_mode", "dedicated") != "dedicated")
            return invalid(
                "probe requires provider=standalone and jfc_mode=dedicated");
        CHECK_STATUS(number(probe, "jfc_depth", p.probe_depth));
        const auto hs = probe.value("handshake", Json::object());
        CHECK_STATUS(number(hs, "refresh_interval_ms", p.refresh_ms));
        CHECK_STATUS(number(hs, "retry_backoff_ms", p.retry_ms));
        CHECK_STATUS(number(hs, "threads", p.handshake_threads));
        CHECK_STATUS(number(hs, "timeout_ms", p.handshake_timeout_ms));
        CHECK_STATUS(number(hs, "withdraw_grace", p.withdraw_grace));
        p.require_peer_ports = hs.value("require_peer_ports", false);
        if (p.handshake_timeout_ms < 100 || p.handshake_timeout_ms > 30000 ||
            p.handshake_timeout_ms > p.refresh_ms || p.handshake_threads > 4)
            return invalid("invalid probe handshake timeout or thread count");
        if (p.refresh_ms < 1000 || p.refresh_ms > 600000 || p.retry_ms < 100 ||
            p.retry_ms > 60000)
            return invalid("invalid probe handshake interval");
        if (p.probe_depth < 8) return invalid("invalid probe JFC depth");
        CHECK_STATUS(number(probe, "interval_ms", p.interval_ms));
        CHECK_STATUS(number(probe, "timeout_ms", p.timeout_ms));
        CHECK_STATUS(number(probe, "backoff_max_ms", p.backoff_ms));
        CHECK_STATUS(number(probe, "lane_retire_escalation_threshold",
                            p.retire_interval, true));
        if (p.timeout_ms > p.interval_ms || p.interval_ms > p.backoff_ms)
            return invalid(
                "probe requires timeout_ms <= interval_ms <= backoff_max_ms");
    }
    return readPorts(probe, p);
}

// Explicit identities authorize only exact matches from this install's
// snapshot. Automatic import follows the provider EID policy: 34+ first, 0 as
// fallback.
Status selectPorts(const Json& cfg, const UbParams& params,
                   const std::vector<DeviceInfo>& devices,
                   const std::set<std::string>& topology, InstallPlan& p) {
    const auto records = cfg.value("device_identities", Json::array());
    if (!records.is_array())
        return invalid("device_identities must be an array");
    std::set<const DeviceInfo*> trusted, physical;
    for (const auto& record : records) {
        const auto& modes = record.at("transport_modes");
        const auto& idx = record.at("eid_index");
        const auto kind = record.at("kind").get<std::string>();
        if (!modes.is_number_integer() || modes < 1 || modes > 7 ||
            !idx.is_number_integer() || idx < 0 || idx > UINT32_MAX ||
            (kind != "physical" && kind != "bonding" && kind != "virtual" &&
             kind != "aggregate"))
            return invalid(
                "device_identities invalid kind, EID index or modes");
        const DeviceInfo* hit = nullptr;
        for (const auto& d : devices) {
            if (record.at("native_device_name") != d.native_device_name ||
                record.at("native_device_path") != d.native_device_path ||
                record.at("eid") != d.eid || idx != d.eid_index)
                continue;
            if (hit || !canonical(d.eid) || d.native_device_path.empty() ||
                d.native_device_name.empty() ||
                modes != d.capabilities.transport_modes ||
                (kind == "physical" && isBondingDevice(d)))
                return invalid(
                    "device_identities ambiguous or inconsistent with "
                    "provider");
            hit = &d;
        }
        if (!hit || !trusted.insert(hit).second)
            return invalid("device_identities stale or duplicate identity");
        if (kind == "physical") physical.insert(hit);
    }
    if (!p.physical_only && !p.reliable()) return Status::OK();
    if (p.probe && !p.physical_only && params.device_filter.empty() &&
        p.ports.empty() &&
        std::any_of(devices.begin(), devices.end(), isBondingDevice))
        return invalid(
            "probe/enabled selected bonding. Bind physical ports using "
            "device_filter");
    std::vector<const DeviceInfo*> candidates;
    for (const auto& d : devices) {
        if (isBondingDevice(d) || d.native_device_name.empty() ||
            d.native_device_path.empty() || !canonical(d.eid))
            continue;
        if (!records.empty()) {
            if (!physical.count(&d)) continue;
        } else if (d.eid_index && d.eid_index < 34)
            continue;
        candidates.push_back(&d);
    }
    std::sort(candidates.begin(), candidates.end(), [](auto a, auto b) {
        auto key = [](auto d) {
            return std::tie(d->native_device_path, d->eid_index, d->eid);
        };
        if (a->native_device_path == b->native_device_path &&
            (!a->eid_index != !b->eid_index))
            return b->eid_index == 0;
        return key(a) < key(b);
    });
    if (!p.ports.empty()) {
        std::set<const DeviceInfo*> bound;
        for (const auto& port : p.ports) {
            const DeviceInfo* found = nullptr;
            for (auto d : candidates) {
                if (!d->active || !topology.count(d->topology_name)) continue;
                const auto short_name = d->native_device_name + ":eid" +
                                        std::to_string(d->eid_index);
                if ((!matches(*d, port.bind) && short_name != port.bind) ||
                    (!port.eid.empty() && port.eid != normalizeEid(d->eid)))
                    continue;
                if (found)
                    return invalid("probe/local_ports ambiguous binding " +
                                   port.bind);
                found = d;
            }
            if (!found || !bound.insert(found).second)
                return invalid(
                    "probe/local_ports missing or duplicate physical port " +
                    port.bind);
            if (p.declared_scope) {
                const auto local = normalizeEid(found->eid);
                for (const auto& remote : port.remote_eids)
                    if (!sameEidScope(local, remote, p.only_parallel))
                        return invalid("probe/adjacency crosses EID scope: " +
                                       port.bind + " -> " + remote);
            }
            p.selected.push_back(*found);
        }
    } else {
        std::map<std::string, uint32_t> count;
        for (auto d : candidates) {
            if (records.empty() &&
                count[d->native_device_path]++ >= p.eids_per_device)
                continue;
            if (!d->active || !topology.count(d->topology_name)) continue;
            if (!params.device_filter.empty() &&
                std::none_of(params.device_filter.begin(),
                             params.device_filter.end(),
                             [&](const auto& f) { return matches(*d, f); }))
                continue;
            p.selected.push_back(*d);
        }
    }
    // device_filter is an allowlist shared across hosts. Candidates
    // already matched at least one entry. Explicit identities and probe
    // bindings have separate, strict checks above.
    if (p.selected.empty()) {
        if (!params.device_filter.empty())
            return invalid(
                "device_filter matched no active trusted physical "
                "EID in UB topology");
        return invalid("no active trusted physical EID in UB topology");
    }
    if (p.pool && p.selected.size() > p.max_targets)
        return invalid(
            "max_target_jetties_per_node below number of physical ports");
    if (p.probe && std::none_of(p.selected.begin(), p.selected.end(),
                                [&](const auto& d) { return p.probes(d); }))
        return Status::DeviceNotFound(
            "No selected physical device matches probe/device_filter");
    std::map<std::string, uint64_t> per_device, probes;
    for (const auto& d : p.selected) {
        const auto& caps = d.capabilities;
        if (params.bonding.transport_mode == TransportMode::kRm &&
            !(caps.transport_modes & kRm))
            return invalid("missing RM capability on " + d.native_device_name);
        if (!p.reliable()) continue;
        LocalSendProfile profile;
        CHECK_STATUS(
            buildLocalSendProfile(d, JettyOptions{}.priority, profile));
        const auto count = ++per_device[d.native_device_path];
        auto& channels = probes[d.native_device_path];
        if (p.probes(d)) channels += p.max_inflight_per_port;
        const auto needed = count * (1u + (p.pool ? p.members : 0u)) + channels;
        const auto budget = p.max_jettys ? p.max_jettys : caps.max_jetty;
        if (budget > caps.max_jetty ||
            needed + (p.pool ? p.replacement_reserve : 0u) > budget)
            return invalid("insufficient native_budget for " +
                           d.native_device_name);
        if (p.pool && queueDepths(caps, p.probe_depth).jfc <= p.credit_reserve)
            return invalid("no JFC credits left for business WRs");
        if (caps.max_jfc < count + channels || !caps.max_recv_sge ||
            !caps.max_send_sge || !caps.max_remote_sge)
            return invalid("insufficient Jetty/JFC/JFR or SGE capacity on " +
                           d.native_device_name);
    }
    return Status::OK();
}
}  // namespace

Status planInstallation(const Config& config, const UbParams& params,
                        const std::vector<DeviceInfo>& snapshot,
                        const std::set<std::string>& topology,
                        InstallPlan& plan) {
    try {
        auto cfg = config.get<Json>("transports/ub", Json::object());
        // Preserve Config's nested-first lookup for legacy flat JSON keys.
        const std::string prefix = "transports/ub/";
        for (const auto& path : config.paths()) {
            if (path.compare(0, prefix.size(), prefix) ||
                !config.contains(path))
                continue;
            const auto key = path.substr(prefix.size());
            if (key.find('~') != std::string::npos) continue;
            Json::json_pointer ptr("/" + key);
            if (!cfg.contains(ptr)) cfg[ptr] = config.get<Json>(path, Json());
        }
        InstallPlan result;
        CHECK_STATUS(settings(cfg, params, result));
        auto visible = topology;
        const auto allow =
            config.getArray<std::string>("topology/rdma_whitelist");
        const auto deny =
            config.getArray<std::string>("topology/rdma_blacklist");
        for (const auto& dev : snapshot) {
            const auto& key = dev.native_device_name;
            if ((!allow.empty() &&
                 std::find(allow.begin(), allow.end(), key) == allow.end()) ||
                std::find(deny.begin(), deny.end(), key) != deny.end())
                visible.erase(dev.topology_name);
        }
        CHECK_STATUS(selectPorts(cfg, params, snapshot, visible, result));
        plan = std::move(result);
        return Status::OK();
    } catch (const Json::exception& e) {
        return invalid(std::string("invalid reliability settings: ") +
                       e.what());
    }
}
}  // namespace mooncake::tent::ub
