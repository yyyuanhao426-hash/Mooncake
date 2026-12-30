// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "install.h"

#if defined(TENT_HAS_REAL_URMA) && TENT_HAS_REAL_URMA
#include "adapter.h"
#include "node_target_quota.h"
#include <glog/logging.h>
#endif

namespace mooncake::tent::ub {
#if defined(TENT_HAS_REAL_URMA) && TENT_HAS_REAL_URMA
// One advertised target per physical rail. All pooled adapters in this
// process share the limit, including partially installed adapters.
struct ReliabilityBinding::TargetReservation {
    std::shared_ptr<NodeTargetQuota> quota;
    std::vector<TargetQuotaTicket> tickets;

    Status acquire(const InstallPlan& plan) {
        static NodeTargetQuota::Registry registry;
        CHECK_STATUS(registry.acquire(plan.max_targets, quota));
        CHECK_STATUS(quota->validateStaticDemand(plan.selected.size()));
        tickets.reserve(plan.selected.size());
        for (size_t n = 0; n < plan.selected.size(); ++n) {
            auto ticket = quota->tryReserve();
            if (!ticket) {
                rollback();
                return Status::InvalidArgument(
                    "UB max_target_jetties_per_node exhausted");
            }
            tickets.push_back(std::move(*ticket));
        }
        return Status::OK();
    }

    Status activate(size_t opened) {
        while (tickets.size() > opened) {
            CHECK_STATUS(quota->releaseUnallocated(tickets.back()));
            tickets.pop_back();
        }
        for (auto& t : tickets)
            CHECK_STATUS(quota->transition(t, TargetObjectState::kActive));
        return Status::OK();
    }

    Status releaseAfterShutdown() {
        while (!tickets.empty()) {
            auto& t = tickets.back();
            if (t.state() == TargetObjectState::kActive)
                CHECK_STATUS(
                    quota->transition(t, TargetObjectState::kRetiringDeleting));
            CHECK_STATUS(quota->releaseAfterProvenDestruction(t, true));
            tickets.pop_back();
        }
        return Status::OK();
    }

    void rollback() {
        for (auto& t : tickets)
            if (t.valid() && t.state() == TargetObjectState::kCreatingReserved)
                (void)quota->releaseUnallocated(t);
        tickets.clear();
    }

    // Active tickets dropped without a successful shutdown stay charged.
    ~TargetReservation() { rollback(); }
};

// Aliases the provider's owning ContextPtr. Keep all native types inside
// this bridge and the provider implementation.
std::shared_ptr<urma_context_t> borrowRmContext(const ContextPtr&);

namespace {
ub_reliability::Rail makeRail(uint32_t id, const ContextPtr& ctx,
                              uint8_t priority, uint32_t probe_depth) {
    ub_reliability::Rail r;
    r.id = id;
    r.context = borrowRmContext(ctx);
    const auto& caps = ctx->deviceInfo().capabilities;
    const JfcOptions cq;
    const JettyOptions tx;
    const auto depth = queueDepths(caps, probe_depth);
    r.jfc.depth = depth.jfc;
    r.jfr.depth = depth.jfr;
    r.probe_queue_depth = depth.probe;
    r.jfr.trans_mode = URMA_TM_RM;
    r.jfr.token_value.token = cq.token;
    r.jfr.min_rnr_timer = URMA_TYPICAL_MIN_RNR_TIMER;
    r.jfr.max_sge = 1;
    auto& sq = r.jetty.jfs_cfg;
    sq.trans_mode = URMA_TM_RM;
    sq.max_sge = 1;
    sq.max_rsge = 0;
    sq.depth = depth.jfs;
    sq.priority = priority;
    sq.rnr_retry = tx.rnr_retry;
    sq.err_timeout = 0;
    return r;
}
}  // namespace
#endif

Status ReliabilityBinding::install(const Config& config, UbParams& params,
                                   const std::set<std::string>& topology,
                                   std::vector<DeviceInfo>& snapshot,
                                   std::shared_ptr<UrmaAdapter>& adapter) {
    CHECK_STATUS(planInstallation(config, params, snapshot, topology, plan));
    if (!plan.reliable()) {
        if (plan.physical_only) snapshot = std::move(plan.selected);
        return Status::OK();
    }
#if defined(TENT_HAS_REAL_URMA) && TENT_HAS_REAL_URMA
    if (plan.pool) {
        targets = std::make_shared<TargetReservation>();
        CHECK_STATUS(targets->acquire(plan));
    }
    std::vector<ub_reliability::Rail> rails;
    DeviceInfo logical;

    std::map<std::string, uint32_t> groups;
    physical.reserve(plan.selected.size());
    for (const auto& d : plan.selected) {
        physical.emplace_back();
        auto opened = adapter->openContext(d, params.bonding, physical.back());
        if (!opened.ok()) {
            if (!plan.ports.empty() || physical.back()) return opened;
            physical.pop_back();
            LOG(WARNING) << "Disable UB device " << d.topology_name << ": "
                         << opened.ToString();
            continue;
        }
        const auto& ctx = physical.back();
        if (!ctx || !ctx->valid() || !ctx->deviceInfo().active ||
            ctx->deviceInfo().native_device_name != d.native_device_name ||
            ctx->deviceInfo().eid != d.eid ||
            ctx->deviceInfo().eid_index != d.eid_index ||
            ctx->deviceInfo().native_device_path != d.native_device_path ||
            ctx->deviceInfo().capabilities.transport_modes !=
                d.capabilities.transport_modes)
            return Status::DeviceNotFound(
                "Physical RM port changed during installation: " +
                d.topology_name);
        LocalSendProfile business, probe;
        CHECK_STATUS(buildLocalSendProfile(ctx->deviceInfo(),
                                           JettyOptions{}.priority, business));
        CHECK_STATUS(buildLocalSendProfile(ctx->deviceInfo(), 0, probe));
        if (!business.local_capabilities.max_recv_sge)
            return Status::DeviceNotFound(
                "Physical RM port cannot create its JFR");
        auto rail = makeRail(rails.size() + 1, ctx, business.priority,
                             plan.probe_depth);
        rail.probe_priority = probe.priority;
        rail.probe_enabled = plan.probes(d);
        if (!rail.context)
            return Status::InvalidArgument(
                "Expected native physical RM Context");
        rail.device_group =
            groups.emplace(d.native_device_path, groups.size()).first->second;
        if (rails.empty()) logical = d;
        // Publish the most restrictive nonzero native limits. TENT alone
        // owns the slice size and splitting policy.
        auto include_limit = [](uint32_t& limit, uint32_t n) {
            if (n && (!limit || n < limit)) limit = n;
        };
        const auto& caps = ctx->deviceInfo().capabilities;
        include_limit(logical.capabilities.max_read_size, caps.max_read_size);
        include_limit(logical.capabilities.max_write_size, caps.max_write_size);
        if (plan.verbose &&
            (!plan.dump_limit || rails.size() < plan.dump_limit))
            LOG(INFO) << "UB physical port " << d.topology_name
                      << " eid=" << d.eid;
        params.physical_names.push_back(d.topology_name);
        rails.push_back(std::move(rail));
    }
    // Anchor the logical NIC at a real topology entry already visible to
    // TENT. Only this context is advertised; physical ports stay private.
    if (rails.empty())
        return Status::DeviceNotFound("No physical RM Context opened");
    if (plan.probe &&
        std::none_of(rails.begin(), rails.end(),
                     [](const auto& rail) { return rail.probe_enabled; }))
        return Status::DeviceNotFound("No probe port opened");
    // TENT queues are logical fan-in views. Native JFC counts are checked
    // per physical device in selectPorts, never against the first NIC again.
    logical.capabilities.max_jfc = 0;
    params.reliable_device = true;
    if (!plan.pool) params.task_max_inflight_attempts = 0;
    logical.native_device_name = "reliable_dev";
    ub_reliability::Options options;
    options.pool_enabled = plan.pool;
    options.require_same_eid_scope = plan.require_scope;
    options.only_parallel = plan.only_parallel;
    options.native_descriptors = true;
    options.jfc_reserve = plan.pool ? plan.credit_reserve : 0;
    options.probe_depth = plan.probe_depth;
    options.source_page_size = plan.source_page_size;
    options.refill_extra = plan.refill_extra;
    options.replacement_reserve = plan.replacement_reserve;
    options.drain_batch = plan.drain_batch;
    options.refill_backoff_max = std::chrono::milliseconds(plan.cooldown_ms);
    options.stop_timeout = std::chrono::milliseconds(plan.stop_ms);
    options.claim = plan.claim;
    options.require_peer_ports = plan.require_peer_ports;
    options.post_rejection_cap = plan.post_rejection_cap;
    options.peer_budget = plan.peer_budget;
    options.max_inflight_per_port = plan.max_inflight_per_port;
    if (plan.enforce_adjacency && !plan.graphs.empty())
        options.param_error_invalidate_threshold =
            plan.param_error_invalidate_threshold;
    options.background_maintenance = true;
    options.quarantine_budget = plan.quarantine_budget;
    options.tombstone_budget = plan.tombstone_budget;
    options.send_jettys_per_rail = plan.members;
    options.native_probe = plan.probe;
    options.send_timeout = std::chrono::milliseconds(params.slice_timeout_ms);
    options.probe_interval = std::chrono::milliseconds(plan.interval_ms);
    options.probe_timeout = std::chrono::milliseconds(plan.timeout_ms);
    options.probe_backoff_max = std::chrono::milliseconds(plan.backoff_ms);
    options.probe_retire_interval = plan.retire_interval;
    options.refill_interval = std::chrono::milliseconds(plan.refill_ms);
    auto next = ub_reliability::makeTentAdapter(
        logical, std::move(rails), options, {},
        plan.enforce_adjacency ? plan.graphs
                               : std::vector<InstallPlan::PeerGraph>{});
    CHECK_STATUS(next->initialize());
    provider = std::move(adapter);
    adapter = std::move(next);
    if (targets) {
        CHECK_STATUS(targets->activate(physical.size()));
    }
    params.device_filter = {logical.topology_name};
    snapshot = {logical};
    LOG(INFO) << "UB reliable_dev physical_ports=" << physical.size()
              << " jetty_pool=" << plan.pool << " probe=" << plan.probe;
    return Status::OK();
#else
    return Status::NotImplemented(
        "UB reliability requires the native URMA provider with Jetty drain "
        "support");
#endif
}

Status ReliabilityBinding::release(std::shared_ptr<UrmaAdapter>& adapter) {
    if (provider) {
        CHECK_STATUS(adapter->shutdown());
#if defined(TENT_HAS_REAL_URMA) && TENT_HAS_REAL_URMA
        if (targets) {
            CHECK_STATUS(targets->releaseAfterShutdown());
        }
#endif
        adapter = std::move(provider);
    }
    while (!physical.empty()) {
        if (physical.back())
            CHECK_STATUS(adapter->closeContext(physical.back()));
        physical.pop_back();
    }
    targets.reset();
    return adapter->shutdown();
}
}  // namespace mooncake::tent::ub
