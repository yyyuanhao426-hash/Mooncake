// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "internal.h"

#include <system_error>
#include <algorithm>
#include <utility>
#include <numeric>
#include <cstring>

namespace mooncake::ub_reliability {

bool Lane::create(size_t count) {
    slots.reserve(count + 1);
    desired = serving = count;
    idle.clear();
    idle.reserve(count);
    retired = quarantined = 0;
    refill_at = {};
    backoff = {};
    service_edges = false;
    drain_cursor = 0;
    auto* ctx = rail.context.get();
    jfc = urma_create_jfc(ctx, &rail.jfc);
    if (!jfc) return false;
    rail.jfr.jfc = jfc;
    jfr = urma_create_jfr(ctx, &rail.jfr);
    if (!jfr) return false;
    auto& cfg = rail.jetty;
    cfg.flag.bs.share_jfr = 1;
    cfg.shared.jfr = jfr;
    cfg.shared.jfc = jfc;
    cfg.jfs_cfg.jfc = jfc;
    for (size_t i = 0; i <= count; ++i) {
        auto physical = cfg;
        if (i) physical.id = 0;
        auto* jetty = urma_create_jetty(ctx, &physical);
        if (!jetty) return false;
        slots.push_back({jetty});
    }
    for (size_t i = count; i; --i) idle.push_back(i);
    return true;
}

void SendSlot::beginFlush() {
    if (!jetty || flushing) return;
    urma_jetty_attr_t attr{};
    attr.mask = JETTY_STATE;
    attr.state = URMA_JETTY_STATE_ERROR;
    flushing = urma_modify_jetty(jetty, &attr) == URMA_SUCCESS;
}

// Only a retired exclusive member or probe uses this fence. Its sole
// owner has already failed. A software flush record cannot prove success.
bool SendSlot::drainSq() {
    if (fenced) return true;
    if (!flushing || !flush_done) return false;
    urma_cr_t record{};
    if (urma_flush_jetty(jetty, 1, &record) != 0) return false;
    fenced = true;
    return true;
}

bool SendSlot::destroyRetired() {
    if (!jetty) return true;
    beginFlush();
    if (outstanding || !flushing || !drainSq()) return false;
    if (!reset) {
        urma_jetty_attr_t attr{};
        attr.mask = JETTY_STATE;
        attr.state = URMA_JETTY_STATE_RESET;
        if (urma_modify_jetty(jetty, &attr)) return false;
        reset = true;
    }
    if (urma_delete_jetty(jetty)) return false;
    jetty = nullptr;
    return true;
}

void Lane::marker(const urma_cr_t& cr) {
    if (cr.status != URMA_CR_WR_FLUSH_ERR_DONE || cr.flag.bs.s_r) return;
    for (auto& slot : slots)
        if (slot.jetty && slot.flushing &&
            slot.jetty->jetty_id.id == cr.local_id)
            slot.flush_done = true;
}

void Lane::flush() {
    for (auto& slot : slots)
        if (slot.outstanding) slot.beginFlush();
    if (receives && !rx_error) {
        urma_jfr_attr_t attr{};
        attr.mask = JFR_STATE;
        attr.state = URMA_JFR_STATE_ERROR;
        rx_error = urma_modify_jfr(jfr, &attr) == URMA_SUCCESS;
    }
}

int Lane::release() {
    // Release runs only with no business or probe WR remaining. There is
    // no external poller to consume the final retirement markers here.
    // A worker outside the device lock still owns the JFC/JFR.
    if (sends || receives || creating || deleting) return EBUSY;
    bool pending_flush = false;
    for (auto& slot : slots) {
        if (!slot.retired || !slot.jetty || slot.fenced) continue;
        slot.beginFlush();
        pending_flush = true;
    }
    if (pending_flush) {
        urma_cr_t records[32]{};
        int n = urma_poll_jfc(jfc, 32, records);
        for (int i = 0; i < n; ++i) marker(records[i]);
    }
    while (!slots.empty()) {
        if (slots.back().retired && !slots.back().destroyRetired())
            return EBUSY;
        if (slots.back().jetty && urma_delete_jetty(slots.back().jetty))
            return EBUSY;
        slots.pop_back();
    }
    if (jfr && urma_delete_jfr(jfr)) return EBUSY;
    jfr = nullptr;
    if (jfc && urma_delete_jfc(jfc)) return EBUSY;
    jfc = nullptr;
    return 0;
}

void Device::Impl::reclaimImports() {
    auto& retired = retired_imports;
    retired.erase(std::remove_if(retired.begin(), retired.end(),
                                 [](const ImportRef& ref) {
                                     return ref.use_count() == 1 &&
                                            !ref->release();
                                 }),
                  retired.end());
}

int Device::Impl::release() {
    for (auto& lane : lanes) {
        for (auto& channel : lane.probes)
            if (channel->release()) return EBUSY;
        if (lane.release()) return EBUSY;
    }
    for (auto& [key, target] : targets)
        if (target->release()) return EBUSY;
    reclaimImports();
    if (!retired_imports.empty()) return EBUSY;
    for (auto& lane : lanes)
        for (auto& [key, path] : lane.paths)
            if (path.imported->release()) return EBUSY;
    for (auto& [key, seg] : segments)
        if (seg->release()) return EBUSY;
    targets.clear();
    segments.clear();
    lanes.clear();
    closed = true;
    return 0;
}

Device::Device(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

std::unique_ptr<Device> Device::create(std::vector<Rail> rails, Options options,
                                       std::unique_ptr<Device>* rollback) {
    if (rails.empty() || !options.logical_id ||
        (options.native_probe &&
         (!options.max_inflight_per_port || !options.peer_budget)) ||
        (options.pool_enabled && !options.drain_batch) ||
        (options.pool_enabled && !options.send_jettys_per_rail))
        return {};
    if (options.probe_interval.count() < 0 ||
        options.probe_timeout.count() <= 0 ||
        options.probe_backoff_max < options.probe_interval ||
        options.refill_interval.count() < 0)
        return {};
    auto impl = std::make_unique<Impl>();
    impl->options = std::move(options);
    if (impl->options.param_error_invalidate_threshold)
        impl->param_errors =
            std::make_unique<ParamErrorEdgeTracker<DeclaredEdge>>(
                impl->options.param_error_invalidate_threshold);
    auto fail = [&]() -> std::unique_ptr<Device> {
        if (impl->release() && rollback) {
            impl->stopping = true;
            rollback->reset(new Device(std::move(impl)));
        }
        return {};
    };
    impl->lanes.reserve(rails.size());
    for (auto& rail : rails) {
        if (!rail.context || !rail.id || !rail.jfc.depth ||
            (impl->options.pool_enabled &&
             rail.jfc.depth <= impl->options.jfc_reserve) ||
            !rail.jfr.depth || !rail.jetty.jfs_cfg.depth ||
            rail.jetty.jetty_grp || rail.jfr.trans_mode != URMA_TM_RM ||
            rail.jetty.jfs_cfg.trans_mode != URMA_TM_RM ||
            !impl->engine.publishPath(
                {rail.id, 1, 1, true, PathHealth::kEligible})) {
            return fail();
        }
        impl->lanes.emplace_back();
        impl->lanes.back().rail = std::move(rail);
        auto& lane = impl->lanes.back();
        if (impl->options.native_probe && lane.rail.probe_enabled)
            lane.probes.emplace_back(std::make_unique<ProbeChannel>());
        const auto members =
            impl->options.pool_enabled ? impl->options.send_jettys_per_rail : 0;
        impl->send_capacity +=
            members ? members : lane.rail.jetty.jfs_cfg.depth;
        if (!lane.create(members) ||
            (!lane.probes.empty() &&
             !lane.probes.front()->init(lane.rail, impl->options))) {
            return fail();
        }
    }
    const auto initial = impl->selectPath(false);
    if (!initial) {
        return fail();
    }
    impl->active = *initial;
    if (impl->options.path_stats_log) impl->stats_since = Clock::now();
    if (impl->options.background_maintenance) {
        try {
            if (impl->options.pool_enabled) {
                impl->retire_worker = std::thread(
                    &Impl::runPoolWorker, impl.get(), Impl::PoolWork::Retire);
                impl->refill_worker = std::thread(
                    &Impl::runPoolWorker, impl.get(), Impl::PoolWork::Refill);
            }
            impl->maintenance = std::thread(&Impl::maintain, impl.get());
        } catch (const std::system_error&) {
            {
                std::lock_guard guard(impl->lock);
                impl->stopping = true;
                impl->wake.notify_all();
            }
            impl->joinWorkers();
            return fail();
        }
    }
    return std::unique_ptr<Device>(new Device(std::move(impl)));
}

std::vector<urma_jetty_id_t> Device::jettyIds() const {
    std::lock_guard guard(impl_->lock);
    std::vector<urma_jetty_id_t> ids;
    if (!impl_->stopping)
        for (auto& lane : impl_->lanes) {
            if (lane.draining || lane.slots.empty() ||
                !lane.slots.front().jetty)
                return {};
            ids.push_back(lane.slots.front().jetty->jetty_id);
        }
    return ids;
}

namespace {
template <class T, class Handle, class Get, class Put>
Descriptor exportNative(Handle* handle, Get get, Put put) {
    T* raw = nullptr;
    uint32_t bytes = 0;
    auto status = get(handle, &raw, &bytes);
    std::unique_ptr<T, Put> owner(raw, put);
    if (status != URMA_SUCCESS || !raw || bytes < sizeof(T) ||
        bytes > (1u << 20))
        return {};
    auto* start = reinterpret_cast<const uint8_t*>(raw);
    return {start, start + bytes};
}

bool validLanes(const std::vector<size_t>& lanes, size_t count, size_t size) {
    if (lanes.empty()) return count == size;
    return lanes.size() == count &&
           std::all_of(lanes.begin(), lanes.end(),
                       [&](size_t n) { return n < size; });
}

// Record ownership before the first native allocation. A failed cleanup is
// retained for close() to retry and never exposed as a usable handle.
template <class Table, class Destroy, class Create>
auto acquire(Table& table, size_t count, Destroy destroy, Create create) ->
    typename Table::key_type {
    using Entry = typename Table::mapped_type::element_type;
    auto entry = std::make_shared<Entry>();
    entry->destroy = destroy;
    entry->physical.reserve(count);
    entry->tokens.reserve(count);
    auto key = &entry->logical;
    table.emplace(key, entry);
    for (size_t i = 0; i < count; ++i) {
        auto* handle = create(i, *entry);
        if (!handle) {
            if (!entry->release()) table.erase(key);
            return nullptr;
        }
        entry->physical.push_back(handle);
    }
    return key;
}

template <class Table>
int drop(Table& table, typename Table::key_type key) {
    auto it = table.find(key);
    if (it == table.end()) return EINVAL;
    if (it->second.use_count() != 1) return EBUSY;
    int rc = it->second->release();
    if (!rc) table.erase(it);
    return rc;
}
}  // namespace

std::vector<Descriptor> Device::exportJettys() const {
    std::vector<uint64_t> epochs;
    return exportJettys(epochs);
}

std::vector<Descriptor> Device::exportJettys(
    std::vector<uint64_t>& epochs) const {
    epochs.clear();
    std::lock_guard guard(impl_->lock);
    std::vector<Descriptor> out;
    if (impl_->stopping) return {};
    for (auto& lane : impl_->lanes) {
        if (lane.draining || lane.slots.empty() || !lane.slots.front().jetty)
            return {};
        auto desc = exportNative<urma_rjetty_t>(
            lane.slots.front().jetty, urma_get_rjetty, urma_put_rjetty);
        if (desc.empty()) return {};
        out.push_back(std::move(desc));
        epochs.push_back(lane.generation);
    }
    return out;
}

std::vector<Descriptor> Device::exportSegments(urma_target_seg_t* local) const {
    std::lock_guard guard(impl_->lock);
    std::vector<Descriptor> out;
    if (impl_->stopping) return {};
    auto add = [&](auto* segment) {
        auto desc = exportNative<urma_seg_t>(segment, urma_get_seg_ctx,
                                             urma_put_seg_ctx);
        if (desc.empty()) return false;
        out.push_back(std::move(desc));
        return true;
    };
    if (!local) {
        for (auto& lane : impl_->lanes) {
            // Preserve the rail order even when only a subset publishes a probe
            // area.
            if (!lane.rail.probe_enabled) {
                out.emplace_back();
                continue;
            }
            if (lane.probes.empty() || !lane.probes.front()->local ||
                !add(lane.probes.front()->local))
                return {};
        }
    } else {
        auto it = impl_->segments.find(local);
        if (it == impl_->segments.end() || it->second->closing ||
            it->second->destroy != urma_unregister_seg)
            return {};
        for (auto* seg : it->second->physical)
            if (!add(seg)) return {};
    }
    return out;
}

namespace {
bool validPeer(const Peer& peer, bool native_probe) {
    if (peer.jetty.type != URMA_JETTY || peer.jetty.trans_mode != URMA_TM_RM ||
        (!peer.jetty_context.empty() &&
         peer.jetty_context.size() < sizeof(urma_rjetty_t)) ||
        (!peer.probe_context.empty() &&
         peer.probe_context.size() < sizeof(urma_seg_t)))
        return false;
    // TENT business peers may omit the probe area.
    if (!native_probe ||
        (peer.incarnation && peer.probe_context.empty() &&
         !peer.probe_segment.ubva.va && !peer.probe_segment.len))
        return true;
    return peer.probe_segment.ubva.va && peer.probe_segment.len;
}

bool sameTarget(const Peer& a, const Peer& b) {
    const auto& x = a.jetty.jetty_id;
    const auto& y = b.jetty.jetty_id;
    return a.version.target_epoch == b.version.target_epoch && x.id == y.id &&
           x.uasid == y.uasid && a.token.token == b.token.token &&
           a.jetty.tp_type == b.jetty.tp_type;
}

// Only a newer (topology, target) tuple can replace an existing publication.
// Compare the full native context, including provider extension bytes.
int checkPublication(const Peer& old, const Peer& peer) {
    auto epoch = [](const Peer& p) {
        return std::make_pair(p.version.topology_epoch, p.version.target_epoch);
    };
    if (epoch(peer) < epoch(old)) return ESTALE;
    if (epoch(old) < epoch(peer)) return 0;
    if (!sameTarget(old, peer) || old.jetty_context != peer.jetty_context ||
        old.probe_context != peer.probe_context ||
        old.probe_segment.ubva.va != peer.probe_segment.ubva.va ||
        old.probe_segment.token_id != peer.probe_segment.token_id)
        return EEXIST;
    return 0;
}

void addEdge(Target& target, Lane& lane, const Peer& peer) {
    auto edge = lane.edgeFor(peer);
    // Paths to the same remote receive Jetty share its pressure.
    for (auto& prev : target.edges) {
        const auto& a = prev->peer.jetty.jetty_id;
        const auto& b = peer.jetty.jetty_id;
        if (a.id == b.id && a.uasid == b.uasid &&
            !std::memcmp(&a.eid, &b.eid, sizeof(a.eid))) {
            edge->load = prev->load;
            break;
        }
    }
    target.edges.push_back(std::move(edge));
}
}  // namespace

void Device::Impl::confirmLane(size_t index) {
    // Ordered clients still use activate().
    auto& lane = lanes[index];
    if (!options.background_maintenance || ordered || !lane.awaiting_peer)
        return;
    lane.epoch = engine.observePath({lane.rail.id, lane.generation},
                                    PathHealth::kEligible);
    if (lane.epoch) {
        lane.awaiting_peer = false;
        lane.eligible = true;
    }
}

int Device::bindPath(urma_target_jetty_t*& handle, size_t index, Peer peer) {
    std::lock_guard control(impl_->import_lock);
    std::unique_lock guard(impl_->lock);
    if (impl_->stopping || impl_->ordered || !impl_->options.pool_enabled ||
        !impl_->options.unordered_pool_completions ||
        index >= impl_->lanes.size() || !peer.incarnation ||
        !validPeer(peer, impl_->options.native_probe))
        return EINVAL;
    auto it = impl_->targets.find(handle);
    if (handle && (it == impl_->targets.end() || it->second->closing ||
                   it->second->incarnation != peer.incarnation))
        return ESTALE;
    auto& lane = impl_->lanes[index];
    if (lane.draining) return ENETDOWN;
    if (!peer.version.topology_epoch || !peer.version.target_epoch)
        return EINVAL;
    PathKey key{peer.incarnation, {}};
    std::copy_n(peer.jetty.jetty_id.eid.raw, key.eid.size(), key.eid.begin());
    auto current = lane.paths.find(key);
    std::shared_ptr<Edge> previous, edge;
    ImportRef imported;
    if (current != lane.paths.end()) {
        const auto& old = current->second.publication;
        if (int rc = checkPublication(old, peer)) return rc;
        // Lane, peer incarnation and EID are already in the path key.
        // Target epochs advance independently of topology-only refreshes.
        if (peer.version.target_epoch < old.version.target_epoch) return ESTALE;
        if (peer.version.target_epoch == old.version.target_epoch) {
            if (!sameTarget(old, peer) ||
                old.jetty_context != peer.jetty_context)
                return EEXIST;
            imported = current->second.imported;
        }
        previous = current->second.current.lock();
        if (old.version.topology_epoch == peer.version.topology_epoch &&
            old.version.target_epoch == peer.version.target_epoch)
            edge = previous;
    }
    if (edge && handle) {
        const auto& bound = it->second->edges;
        if (std::find(bound.begin(), bound.end(), edge) != bound.end()) {
            impl_->confirmLane(index);
            return 0;
        }
    }
    // Stage all allocations before native import. Failed imports cannot
    // supersede a usable version or reset the target's in-flight counters.
    const bool replacing = !imported && current != lane.paths.end();
    if (!imported)
        impl_->retired_imports.reserve(impl_->retired_imports.size() + 1);
    if (!imported) imported = std::make_shared<ImportedTarget>();
    std::map<PathKey, PathRecord> staged;
    if (!edge) {
        edge = std::make_shared<Edge>();
        edge->versioned = true;
        edge->peer = peer;
        impl_->trackPath(lane, *edge);
        for (const auto& other : impl_->lanes) {
            auto path = other.paths.find(key);
            if (path == other.paths.end() ||
                !sameTarget(path->second.publication, peer))
                continue;
            if (auto shared = path->second.current.lock()) {
                edge->load = shared->load;
                break;
            }
        }
        if (!edge->load) edge->load = std::make_shared<TargetLoad>();
        lane.edges.reserve(lane.edges.size() + 1);
        edge->imported = imported;
        staged.emplace(key, PathRecord{peer, edge, imported});
    }
    if (!handle) {
        auto entry = std::make_shared<Target>();
        entry->destroy = urma_unimport_jetty;
        entry->incarnation = peer.incarnation;
        entry->logical.id = peer.jetty.jetty_id;
        entry->logical.trans_mode = URMA_TM_RM;
        entry->logical.type = URMA_JETTY;
        it = impl_->targets.emplace(&entry->logical, entry).first;
    }
    auto& target = *it->second;
    // Append only. Outstanding WRs retain their original route indices.
    target.physical.reserve(target.physical.size() + 1);
    target.lanes.reserve(target.lanes.size() + 1);
    target.edges.reserve(target.edges.size() + 1);
    target.imports.reserve(target.imports.size() + 1);
    // Device serialization gives one creator per scope. A failed import
    // cannot advance the published epoch or retire its predecessor.
    if (!imported->native) {
        auto context = lane.rail.context;
        const auto generation = lane.generation;
        guard.unlock();
        errno = 0;
        imported->native =
            urma_import_jetty(context.get(), peer.nativeJetty(), &peer.token);
        const int error = errno ? errno : EIO;
        guard.lock();
        // A concurrent fault, repair or shutdown can invalidate the
        // reservation. Never publish a result against a different rail.
        if (!imported->native || impl_->stopping || impl_->ordered ||
            lane.draining || generation != lane.generation) {
            if (!handle) impl_->targets.erase(it);
            if (!imported->native) return error;
            if (imported->release())
                impl_->retired_imports.push_back(std::move(imported));
            return impl_->stopping ? ESHUTDOWN : ESTALE;
        }
    }
    target.imports.push_back(imported);
    target.physical.push_back(imported->native);
    target.lanes.push_back(index);
    if (!staged.empty()) {
        if (previous) {
            previous->retired = true;
            lane.service_edges = true;
        }
        if (replacing)
            impl_->retired_imports.push_back(
                std::move(current->second.imported));
        if (current != lane.paths.end()) lane.paths.erase(current);
        lane.paths.merge(staged);
        lane.edges.push_back(edge);
    }
    edge->forget_after = {};
    target.edges.push_back(std::move(edge));
    handle = &target.logical;
    impl_->confirmLane(index);
    if (replacing) impl_->reclaimImports();
    return 0;
}

urma_target_jetty_t* Device::importJetty(std::vector<Peer> peers,
                                         std::vector<size_t> local_indices) {
    std::lock_guard control(impl_->import_lock);
    std::lock_guard guard(impl_->lock);
    if (impl_->stopping ||
        !validLanes(local_indices, peers.size(), impl_->lanes.size()))
        return nullptr;
    if (local_indices.empty()) {
        local_indices.resize(peers.size());
        std::iota(local_indices.begin(), local_indices.end(), 0);
    }
    for (const auto& peer : peers)
        if (!validPeer(peer, impl_->options.native_probe)) return nullptr;
    auto* handle =
        acquire(impl_->targets, peers.size(), urma_unimport_jetty,
                [&](size_t i, Target&) -> urma_target_jetty_t* {
                    auto& peer = peers[i];
                    return urma_import_jetty(
                        impl_->lanes[local_indices[i]].rail.context.get(),
                        peer.nativeJetty(), &peer.token);
                });
    if (handle) {
        auto& target = *impl_->targets.at(handle);
        target.lanes = std::move(local_indices);
        target.incarnation = peers.front().incarnation;
        for (size_t i = 0; i < peers.size(); ++i) {
            auto index = target.lanes[i];
            addEdge(target, impl_->lanes[index], peers[i]);
            impl_->trackPath(impl_->lanes[index], *target.edges.back());
            impl_->confirmLane(index);
        }
        handle->id = peers.front().jetty.jetty_id;
        handle->trans_mode = URMA_TM_RM;
        handle->type = URMA_JETTY;
    }
    return handle;
}

std::vector<PathSnapshot> Device::pathRegistrySnapshot() const {
    std::lock_guard guard(impl_->lock);
    std::vector<PathSnapshot> out;
    for (const auto& lane : impl_->lanes) {
        for (const auto& edge : lane.edges) {
            if (!edge->versioned || edge.use_count() == 1 ||
                (edge->retired && !edge->wrs))
                continue;
            const auto& peer = edge->peer;
            const auto state =
                edge->retired        ? PathState::kRetired
                : lane.draining      ? PathState::kDraining
                : lane.awaiting_peer ? PathState::kAwaitingPeer
                : !lane.eligible || impl_->blocked(lane.rail.id, *edge)
                    ? PathState::kFaulted
                    : PathState::kReady;
            out.push_back({lane.rail.id, peer.incarnation, peer.jetty.jetty_id,
                           peer.version, state, edge->wrs, edge->bytes,
                           edge->load->wrs, edge->load->bytes});
        }
    }
    return out;
}

int Device::unimportJetty(urma_target_jetty_t* target) {
    std::lock_guard control(impl_->import_lock);
    std::lock_guard guard(impl_->lock);
    int rc = drop(impl_->targets, target);
    if (!rc) {
        for (auto& lane : impl_->lanes) lane.service_edges = true;
        impl_->reclaimImports();
    }
    return rc;
}

urma_target_seg_t* Device::registerSegment(
    std::vector<urma_seg_cfg_t> configs) {
    std::lock_guard guard(impl_->lock);
    if (impl_->stopping || configs.size() != impl_->lanes.size())
        return nullptr;
    auto* handle = acquire(impl_->segments, configs.size(), urma_unregister_seg,
                           [&](size_t i, Segment& entry) -> urma_target_seg_t* {
                               auto& cfg = configs[i];
                               if (!cfg.len || cfg.va != configs.front().va ||
                                   cfg.len != configs.front().len)
                                   return nullptr;
                               if (impl_->options.native_descriptors) {
                                   auto* token = urma_alloc_token_id(
                                       impl_->lanes[i].rail.context.get());
                                   if (!token) return nullptr;
                                   entry.tokens.push_back(token);
                                   cfg.token_id = token;
                                   cfg.flag.bs.token_id_valid = 1;
                               }
                               return urma_register_seg(
                                   impl_->lanes[i].rail.context.get(), &cfg);
                           });
    if (handle) handle->seg = impl_->segments.at(handle)->physical.front()->seg;
    return handle;
}

std::vector<urma_seg_t> Device::descriptors(urma_target_seg_t* local) const {
    std::lock_guard guard(impl_->lock);
    std::vector<urma_seg_t> out;
    auto it = impl_->segments.find(local);
    if (it != impl_->segments.end() && !it->second->closing &&
        it->second->destroy == urma_unregister_seg) {
        for (auto* seg : it->second->physical) out.push_back(seg->seg);
    }
    return out;
}

urma_target_seg_t* Device::importSegment(std::vector<RemoteSegment> remote,
                                         std::vector<size_t> local_indices) {
    std::lock_guard guard(impl_->lock);
    if (impl_->stopping ||
        !validLanes(local_indices, remote.size(), impl_->lanes.size()))
        return nullptr;
    auto* handle = acquire(
        impl_->segments, remote.size(), urma_unimport_seg,
        [&](size_t i, Segment&) -> urma_target_seg_t* {
            auto& r = remote[i];
            if (!r.segment.len || r.segment.len != remote.front().segment.len)
                return nullptr;
            if (!r.context.empty() && r.context.size() < sizeof(urma_seg_t))
                return nullptr;
            auto index = local_indices.empty() ? i : local_indices[i];
            auto* native =
                r.context.empty()
                    ? &r.segment
                    : reinterpret_cast<urma_seg_t*>(r.context.data());
            return urma_import_seg(impl_->lanes[index].rail.context.get(),
                                   native, &r.token, r.address, r.flag);
        });
    if (handle) {
        handle->seg = remote.front().segment;
        auto& entry = *impl_->segments.at(handle);
        entry.lanes = std::move(local_indices);
        entry.incarnation = remote.front().incarnation;
    }
    return handle;
}

urma_target_seg_t* Device::preparePooledSegment(
    std::vector<RemoteSegment> remote, std::vector<size_t> local_indices) {
    std::lock_guard guard(impl_->lock);
    if (impl_->stopping || impl_->ordered || !impl_->options.pool_enabled ||
        !impl_->options.unordered_pool_completions || local_indices.empty() ||
        !validLanes(local_indices, remote.size(), impl_->lanes.size()))
        return nullptr;
    const auto& first = remote.front();
    for (const auto& r : remote) {
        if (!r.incarnation || r.incarnation != first.incarnation ||
            !r.segment.len || r.segment.len != first.segment.len ||
            r.segment.len > UINT64_MAX - r.segment.ubva.va ||
            r.context.size() < sizeof(urma_seg_t) ||
            std::memcmp(r.context.data(), &r.segment, sizeof(urma_seg_t)))
            return nullptr;
    }
    auto entry = std::make_shared<Segment>();
    entry->logical.seg = first.segment;
    entry->incarnation = first.incarnation;
    entry->destroy = urma_unimport_seg;
    entry->physical.resize(remote.size(), nullptr);
    entry->remote = std::move(remote);
    entry->lanes = std::move(local_indices);
    auto* handle = &entry->logical;
    impl_->segments.emplace(handle, std::move(entry));
    return handle;
}

int Device::releaseSegment(urma_target_seg_t* segment) {
    std::lock_guard guard(impl_->lock);
    return drop(impl_->segments, segment);
}

}  // namespace mooncake::ub_reliability
