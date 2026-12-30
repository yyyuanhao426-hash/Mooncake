// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "fault_diag.h"
#include "internal.h"

#include <algorithm>
#include <cstring>
#include <unistd.h>

namespace mooncake::ub_reliability {
namespace {
using Time = Clock::time_point;
static_assert(URMA_CR_LOC_ACCESS_ERR == 4 && URMA_CR_ACK_TIMEOUT_ERR == 9);

bool samePeer(const Peer& a, const Peer& b) {
    const auto& x = a.jetty.jetty_id;
    const auto& y = b.jetty.jetty_id;
    return a.incarnation == b.incarnation && a.token.token == b.token.token &&
           x.id == y.id && x.uasid == y.uasid &&
           std::memcmp(x.eid.raw, y.eid.raw, sizeof(x.eid.raw)) == 0 &&
           a.probe_segment.ubva.va == b.probe_segment.ubva.va &&
           a.probe_segment.token_id == b.probe_segment.token_id;
}

// A probe result describes one local/peer edge. It does not change a
// rail's administrative state or clear independent parameter errors.
void observeProbe(Edge& edge, urma_cr_status_t status, Time now,
                  const Options& options, const Rail& rail, uint32_t jetty,
                  uint64_t token, Time posted) {
    const bool was_isolated = edge.isolated;
    edge.observe(status, now, options);
    if (!options.fault_log) return;
    const auto observed = Clock::now();
    const char* result = status == URMA_CR_SUCCESS           ? "SUCCESS"
                         : status == URMA_CR_LOC_ACCESS_ERR  ? "LOC_ACCESS_ERR"
                         : status == URMA_CR_ACK_TIMEOUT_ERR ? "ACK_TIMEOUT_ERR"
                                                             : "OTHER";
    diag::log(options, rail, "ub_rm_probe", diag::Remote{edge},
              " event=result probe_jetty=", jetty, " probe_token=", token,
              " status=", int(status), " result=", result,
              " elapsed_us=", diag::elapsedUs(posted, observed),
              " failures=", edge.failures, " isolated=", edge.isolated,
              " retired=", edge.retired, " retry_ms=",
              edge.isolated
                  ? std::chrono::duration_cast<std::chrono::milliseconds>(
                        edge.next - now)
                        .count()
                  : -1);
    if (!edge.retired && was_isolated != edge.isolated) {
        const auto start = was_isolated ? edge.isolated_at : edge.verify_at;
        diag::log(options, rail, "ub_rm_probe", diag::Remote{edge},
                  " event=state probe_jetty=", jetty, " probe_token=", token,
                  " from=", was_isolated ? "ISOLATED" : "HEALTHY",
                  " to=", edge.isolated ? "ISOLATED" : "HEALTHY",
                  " status=", int(status),
                  edge.isolated ? " verify_to_isolate_us=" : " isolated_us=",
                  diag::elapsedUs(start, observed));
        edge.isolated_at = edge.isolated ? observed : Time{};
    }
}

}  // namespace

// Only a *probe* completion may change edge eligibility. The native status
// must not first be collapsed into TENT's broader error categories.
void Edge::observe(urma_cr_status_t status, Time now, const Options& options) {
    verify = false;
    auto delay = options.probe_interval;
    if (status == URMA_CR_SUCCESS) {
        isolated = false;
        failures = 0;
    } else if (status == URMA_CR_LOC_ACCESS_ERR ||
               status == URMA_CR_ACK_TIMEOUT_ERR) {
        isolated = true;
        ++failures;
        // Local access errors use a steady cadence to detect link-up.
        // Repeated ACK timeouts back off, capped without overflowing.
        if (status == URMA_CR_ACK_TIMEOUT_ERR && delay.count()) {
            const auto cap = options.probe_backoff_max;
            for (uint64_t i = 1; i < failures && delay < cap; ++i)
                delay += std::min(delay, cap - delay);
        }
    }
    next = now + delay;
}

void Edge::reject(ProbePost result, Time now, const Options& options) {
    // The cap counts retries after the initial attempt. A rejection is
    // never evidence of link failure or recovery.
    auto delay = options.probe_interval;
    if (result == ProbePost::kRejected ||
        rejections >= options.post_rejection_cap) {
        verify = false;
        if (isolated) delay = options.probe_backoff_max;
    } else {
        ++rejections;
        for (uint32_t i = 0; i < std::min(rejections, 4u); ++i)
            delay += std::min(delay, options.probe_backoff_max - delay);
    }
    next = now + delay;
}

std::shared_ptr<Edge> Lane::edgeFor(const Peer& peer) {
    for (auto& e : edges)
        if (!e->versioned && samePeer(e->peer, peer)) {
            e->forget_after = {};
            return e;
        }
    auto e = std::make_shared<Edge>();
    e->peer = peer;
    e->load = std::make_shared<TargetLoad>();
    edges.push_back(e);
    return e;
}

bool Lane::probing() const {
    return std::any_of(probes.begin(), probes.end(),
                       [](const auto& channel) { return channel->in_flight; });
}

// Slots keep their native ID and generation until the provider confirms
// destruction. An outstanding WR keeps its original index through refill.
void Device::Impl::retireMembers(Lane& lane,
                                 std::unique_lock<std::mutex>* guard) {
    auto& slots = lane.slots;
    size_t batch = options.drain_batch;
    // A member waiting for its flush marker must not consume the first
    // drain credit on every pass. Slot zero is the published receive Jetty.
    const size_t members = slots.empty() ? 0 : slots.size() - 1;
    for (size_t seen = 0; seen < members && batch && lane.retired; ++seen) {
        const size_t pos = 1 + lane.drain_cursor;
        lane.drain_cursor = (lane.drain_cursor + 1) % members;
        if (!slots[pos].retired || slots[pos].outstanding) continue;
        --batch;
        slots[pos].beginFlush();
        if (!slots[pos].drainSq()) continue;

        // Keep the native budget charged and pin this slot through RESET
        // and delete. Refill may grow the vector while the lock is dropped.
        const auto id = slots[pos].jetty->jetty_id.id;
        if (options.fault_log && !slots[pos].quarantined)
            diag::log(options, lane.rail, "ub_rm_drain",
                      " event=fenced jetty=", id,
                      " flush_done=", slots[pos].flush_done, " drain_us=",
                      diag::elapsedUs(slots[pos].retired_at, Clock::now()));
        lane.deleting = pos;
        auto member = slots[pos];
        slots[pos] = {};
        if (guard) guard->unlock();
        const bool deleted = member.destroyRetired();
        if (guard) guard->lock();
        lane.deleting = 0;
        if (!deleted) {
            if (!member.quarantined) {
                member.quarantined = true;
                ++lane.quarantined;
                diag::log(options, lane.rail, "ub_rm_drain",
                          " event=quarantined jetty=", id,
                          " failed_step=", member.reset ? "delete" : "reset");
            }
            slots[pos] = member;
        } else {
            if (member.quarantined) --lane.quarantined;
            --lane.retired;
            if (options.fault_log) {
                ++lane.stats.deleted;
                diag::log(options, lane.rail, "ub_rm_drain",
                          " event=deleted jetty=", id,
                          " retired=", lane.retired, " retire_to_delete_us=",
                          diag::elapsedUs(member.retired_at, Clock::now()));
            }
            if (guard && lane.serving < lane.desired) {
                refill_pending = true;
                wake.notify_all();
            }
        }
        if (stopping || lane.draining) return;
    }
}

void Device::Impl::refill(Lane& lane, Time now,
                          std::unique_lock<std::mutex>* guard) {
    auto& slots = lane.slots;
    if (lane.serving >= lane.desired || now < lane.refill_at) return;
    // Initial serving capacity is reserved per EID. Only extra members
    // consume replacement capacity shared across EIDs of the same NIC.
    if (lane.serving + lane.retired >= lane.desired) {
        if (lane.serving + lane.retired - lane.desired >= options.refill_extra)
            return;
        size_t used = 0;
        for (const auto& l : lanes)
            if (l.rail.device_group == lane.rail.device_group &&
                l.serving + l.retired > l.desired)
                used += l.serving + l.retired - l.desired;
        if (used >= options.replacement_reserve) return;
    }
    size_t pos = 1;
    while (pos < slots.size() && (pos == lane.deleting || slots[pos].jetty))
        ++pos;
    if (pos == slots.size()) slots.emplace_back();
    auto cfg = lane.rail.jetty;
    cfg.id = 0;
    // Only one refill worker reserves replacements. Keep the parent
    // resources alive until the provider returns, even on stop or repair.
    lane.creating = true;
    if (guard) guard->unlock();
    auto* replacement = urma_create_jetty(lane.rail.context.get(), &cfg);
    if (guard) guard->lock();
    lane.creating = false;
    if (!replacement) {
        lane.backoff =
            lane.backoff.count()
                ? std::min(lane.backoff * 2, options.refill_backoff_max)
                : options.refill_interval;
        lane.refill_at = now + lane.backoff;
        if (options.fault_log) {
            ++lane.stats.refill_errors;
            diag::log(options, lane.rail, "ub_rm_refill",
                      " event=create_failed retry_ms=", lane.backoff.count(),
                      " serving=", lane.serving, " desired=", lane.desired);
        }
        return;
    }
    lane.backoff = {};
    slots[pos] = SendSlot{replacement};
    ++lane.serving;
    // Fresh capacity follows all returned members in the LIFO order.
    lane.idle.insert(lane.idle.begin(), pos);
    if (options.fault_log) {
        ++lane.stats.refilled;
        diag::log(options, lane.rail, "ub_rm_refill",
                  " event=created jetty=", replacement->jetty_id.id,
                  " serving=", lane.serving, " desired=", lane.desired,
                  " full=", lane.serving == lane.desired, " deficit_us=",
                  diag::elapsedUs(lane.stats.deficit_since, Clock::now()));
        if (lane.serving == lane.desired) lane.stats.deficit_since = {};
    }
}

void Device::Impl::failAttempt(Pending& p, bool verify) {
    if (p.failed) return;
    p.failed = true;
    auto& lane = lanes[p.index];
    if (!p.routed) {
        // The ordered Jetty is visible to the peer and cannot be replaced
        // without a handshake. Retain the ordered connection drain protocol.
        fault(p.index);
        return;
    }
    ++failed_pending;
    if (p.slot) {
        ++lane.retired;
        --lane.serving;
        lane.slots[p.slot].retired = true;
        if (options.fault_log) {
            ++lane.stats.retired;
            lane.slots[p.slot].retired_at = Clock::now();
            if (lane.serving + 1 == lane.desired)
                lane.stats.deficit_since = lane.slots[p.slot].retired_at;
        }
        lane.slots[p.slot].beginFlush();
        if (options.fault_log) {
            const auto& slot = lane.slots[p.slot];
            diag::log(options, lane.rail, "ub_rm_retire",
                      diag::Remote{*p.target->edges[p.route]},
                      " jetty=", slot.jetty->jetty_id.id, " token=", p.cookie,
                      " attempt=", p.token, " flush_started=", slot.flushing,
                      " serving=", lane.serving, " desired=", lane.desired,
                      " retired=", lane.retired, " stopping=", stopping);
        }
        if (options.background_maintenance) {
            refill_pending = retire_pending = true;
            wake.notify_all();
        }
    }
    if (stopping || !verify) return;
    if (!lane.rail.probe_enabled || (!options.probe && lane.probes.empty())) {
        diag::log(options, lane.rail, "ub_rm_probe",
                  diag::Remote{*p.target->edges[p.route]},
                  " event=skipped reason=disabled token=", p.cookie);
        return;
    }
    auto& e = *p.target->edges[p.route];
    if (!lane.probes.empty() && !e.peer.probe_segment.len) {
        diag::log(options, lane.rail, "ub_rm_probe", diag::Remote{e},
                  " event=skipped reason=missing_peer_area token=", p.cookie);
        return;
    }
    if (e.retired || e.verify || e.isolated) return;
    lane.service_edges = true;
    e.verify = true;
    if (options.fault_log) {
        e.verify_at = Clock::now();
        diag::log(options, lane.rail, "ub_rm_probe", diag::Remote{e},
                  " event=verify_requested token=", p.cookie);
    }
    e.rejections = 0;
    e.next = {};
}

void Device::Impl::servicePaths(Time now) {
    // A TENT peer advertises one incarnation across all its physical rails.
    // Reap every completion before charging its remaining in-flight probes.
    std::unordered_map<uint64_t, size_t> outstanding;
    for (auto& lane : lanes) {
        for (auto& channel : lane.probes) {
            if (!channel->in_flight) continue;
            channel->poll(now, options, stopping);
            if (!channel->in_flight && !retired_imports.empty())
                reclaimImports();
            if (channel->in_flight)
                ++outstanding[channel->edge->peer.incarnation];
        }
    }
    // A recovering port must not take the same peer's last slot on every
    // pass while another port is waiting for its first verification.
    const size_t start = probe_cursor;
    for (size_t n = 0; n < lanes.size(); ++n) {
        size_t index = (start + n) % lanes.size();
        auto& lane = lanes[index];
        if (stopping || lane.draining || lane.awaiting_peer) continue;
        if (!lane.eligible) continue;
        if (lane.needsRefill() && !options.background_maintenance) {
            retireMembers(lane, nullptr);
            refill(lane, now, nullptr);
        }
        if (!lane.service_edges) continue;
        lane.service_edges = false;
        for (auto it = lane.edges.begin(); it != lane.edges.end();) {
            auto& edge = **it;
            if (edge.retired) {
                // A late CQE can only settle the old charge. Do not start
                // another probe against a superseded receive target.
                if (it->use_count() == 1)
                    it = lane.edges.erase(it);
                else
                    ++it;
                continue;
            }
            const bool check = edge.verify || edge.isolated;
            if (it->use_count() == 1) {
                // Cache a failed edge through a short endpoint rebind, but
                // never keep probing a peer after its last binding is gone.
                if (edge.forget_after == Time{})
                    edge.forget_after =
                        now + options.probe_interval + options.probe_timeout;
                if (!check || now >= edge.forget_after) {
                    it = lane.edges.erase(it);
                    continue;
                }
            } else if (check && now >= edge.next) {
                if (options.probe) {
                    observeProbe(edge, options.probe(lane.rail.id), now,
                                 options, lane.rail, 0, 0, {});
                } else if (!lane.probes.empty()) {
                    auto& channels = lane.probes;
                    auto& used = outstanding[edge.peer.incarnation];
                    if (used >= options.peer_budget ||
                        std::any_of(
                            channels.begin(), channels.end(),
                            [&](const auto& ch) { return ch->edge == *it; })) {
                        lane.service_edges = true;
                        ++it;
                        continue;
                    }
                    auto available = std::find_if(
                        channels.begin(), channels.end(),
                        [](const auto& ch) { return !ch->in_flight; });
                    if (available == channels.end() &&
                        channels.size() < options.max_inflight_per_port) {
                        // An extra sender uses the published channel's
                        // registered source byte. It never owns or unregisters
                        // that page.
                        auto extra = std::make_unique<ProbeChannel>();
                        extra->port.rail = channels.front()->port.rail;
                        channels.push_back(std::move(extra));
                        available = channels.end() - 1;
                    }
                    lane.service_edges = true;
                    if (available == channels.end()) {
                        std::rotate(lane.edges.begin(), it, lane.edges.end());
                        break;
                    }
                    const auto result =
                        (*available)
                            ->start(*it, now, options, channels.front()->local);
                    if (result != ProbePost::kStarted) {
                        edge.reject(result, now, options);
                        diag::log(options, lane.rail, "ub_rm_probe",
                                  diag::Remote{edge},
                                  " event=not_started disposition=",
                                  result == ProbePost::kRejected ? "rejected"
                                                                 : "retry",
                                  " verify=", edge.verify,
                                  " isolated=", edge.isolated,
                                  " rejections=", edge.rejections);
                    } else {
                        edge.rejections = 0;
                        ++used;
                        probe_cursor = (index + 1) % lanes.size();
                    }
                }
            }
            lane.service_edges |= edge.verify || edge.isolated;
            ++it;
        }
    }
    if (!failed_pending) return;
    // A failed exclusive member may be drained independently. Other slots
    // on the same rail must keep their credits and completions.
    for (auto it = pending.begin(); it != pending.end();) {
        auto& p = *it->second;
        ++it;
        auto& l = lanes[p.index];
        if (!p.routed || !p.failed) continue;
        auto& slot = l.slots[p.slot];
        if (!slot.retired) continue;
        slot.beginFlush();
        if (!slot.drainSq()) {
            if (!options.drained ||
                !options.drained(l.rail.id, slot.jetty, l.jfr, l.jfc))
                continue;
            slot.fenced = slot.flushing;
        }
        engine.onFence(p.token);
        settle(p.token);
    }
}

PathState Device::pathState(PathId id, urma_target_jetty_t* target) const {
    std::lock_guard guard(impl_->lock);
    auto it = impl_->targets.find(target);
    if (it == impl_->targets.end() || it->second->closing)
        return PathState::kMissing;
    for (size_t i = 0; i < impl_->lanes.size(); ++i) {
        const auto& l = impl_->lanes[i];
        if (l.rail.id != id) continue;
        if (l.draining)
            return l.sends || l.receives ? PathState::kDraining
                                         : PathState::kRetired;
        if (l.awaiting_peer) return PathState::kAwaitingPeer;
        auto result = PathState::kMissing;
        for (size_t n = 0; n < it->second->lanes.size(); ++n) {
            if (it->second->lanes[n] != i) continue;
            if (it->second->edges[n]->retired) {
                if (result == PathState::kMissing) result = PathState::kRetired;
                continue;
            }
            if (l.eligible && !impl_->blocked(l.rail.id, *it->second->edges[n]))
                return PathState::kReady;
            result = PathState::kFaulted;
        }
        return result;
    }
    return PathState::kMissing;
}

std::vector<urma_seg_t> Device::probeSegments() const {
    std::lock_guard guard(impl_->lock);
    std::vector<urma_seg_t> areas;
    if (impl_->stopping) return areas;
    for (auto& lane : impl_->lanes) {
        if (!lane.rail.probe_enabled) {
            areas.emplace_back();
            continue;
        }
        if (lane.probes.empty() || !lane.probes.front()->local) return {};
        areas.push_back(lane.probes.front()->local->seg);
    }
    return areas;
}

bool ProbeChannel::init(const Rail& rail, const Options& opts) {
    port.rail = rail;
    port.rail.jetty.id = 0;
    port.rail.jetty.shared = {};
    port.rail.jfr.id = 0;
    port.rail.jfc.depth = rail.probe_queue_depth
                              ? rail.probe_queue_depth
                              : std::min(rail.jfc.depth, opts.probe_depth);
    port.rail.jfr.depth = 1;
    port.rail.jfr.token_value = {};
    port.rail.jetty.jfs_cfg.depth =
        rail.probe_queue_depth
            ? rail.probe_queue_depth
            : std::min(port.rail.jfc.depth, rail.jetty.jfs_cfg.depth);
    if (rail.probe_priority)
        port.rail.jetty.jfs_cfg.priority = *rail.probe_priority;
    urma_seg_cfg_t cfg{};
    const long page = ::sysconf(_SC_PAGESIZE);
    if (page < 2) return false;
    const size_t bytes =
        opts.source_page_size ? opts.source_page_size : size_t(page);
    if (bytes % page) return false;
    memory.reset(std::aligned_alloc(page, bytes));
    if (!memory) return false;
    std::memset(memory.get(), 0, bytes);
    cfg.va = reinterpret_cast<uint64_t>(memory.get());
    cfg.len = bytes;
    cfg.flag.bs.access = URMA_ACCESS_READ | URMA_ACCESS_WRITE;
    cfg.flag.bs.token_policy = URMA_TOKEN_NONE;
    cfg.token_value = rail.jfr.token_value;
    if (opts.native_descriptors) {
        local_token = urma_alloc_token_id(rail.context.get());
        if (!local_token) return false;
        cfg.flag.bs.token_id_valid = 1;
        cfg.token_id = local_token;
    }
    local = urma_register_seg(rail.context.get(), &cfg);
    return local != nullptr;
}

ProbePost ProbeChannel::start(const std::shared_ptr<Edge>& path, Time now,
                              const Options& options,
                              urma_target_seg_t* source) {
    if (!source || source->seg.len < 2 || !path ||
        !path->peer.probe_segment.len)
        return ProbePost::kRejected;
    if (in_flight || releaseRemote()) return ProbePost::kRetry;
    // A probe channel is built lazily after the first business failure.
    if (reset || port.slots.empty()) {
        const auto old = !port.slots.empty() && port.slots.front().jetty
                             ? port.slots.front().jetty->jetty_id.id
                             : 0;
        if (reset && !port.slots.empty()) port.slots.front().retired = true;
        if (port.release()) {
            diag::log(options, port.rail, "ub_rm_probe", diag::Remote{*path},
                      " event=release_pending probe_jetty=", old);
            return ProbePost::kRetry;
        }
        port.rail.jetty.shared = {};
        if (!port.create(0)) {
            diag::log(options, port.rail, "ub_rm_probe", diag::Remote{*path},
                      " event=create_failed");
            return ProbePost::kRetry;
        }
        diag::log(options, port.rail, "ub_rm_probe", diag::Remote{*path},
                  " event=created probe_jetty=",
                  port.slots.front().jetty->jetty_id.id,
                  " previous_jetty=", old);
        reset = false;
    }
    auto peer = path->peer;
    auto* ctx = port.rail.context.get();
    if (path->versioned) {
        // The probe sends to the same receive target on this context. Keep
        // its reference through an ambiguous post and the native fence.
        if (path->retired) return ProbePost::kRejected;
        imported = path->imported.lock();
        if (!imported) return ProbePost::kRejected;
        target = imported->native;
    } else {
        target = urma_import_jetty(ctx, peer.nativeJetty(), &peer.token);
        if (!target) {
            diag::log(options, port.rail, "ub_rm_probe", diag::Remote{*path},
                      " event=target_import_failed");
            return ProbePost::kRetry;
        }
    }
    urma_import_seg_flag_t flags{};
    flags.bs.access = URMA_ACCESS_READ | URMA_ACCESS_WRITE;
    flags.bs.mapping = URMA_SEG_NOMAP;
    remote = urma_import_seg(ctx, peer.nativeArea(), &peer.token, 0, flags);
    if (!remote) {
        releaseRemote();
        diag::log(options, port.rail, "ub_rm_probe", diag::Remote{*path},
                  " event=segment_import_failed");
        return ProbePost::kRetry;
    }
    // Write only to the peer's dedicated probe area. Keep all descriptors
    // pinned until this probe completes or native drain is proved.
    src = {source->seg.ubva.va + 1, 1, source, nullptr};
    dst = {peer.probe_segment.ubva.va, 1, remote, nullptr};
    wr = {};
    wr.opcode = URMA_OPC_WRITE;
    wr.rw.src = {&src, 1};
    wr.rw.dst = {&dst, 1};
    wr.flag.bs.complete_enable = 1;
    wr.tjetty = target;
    wr.user_ctx = ++token;
    urma_jfs_wr_t* bad{};
    if (options.fault_log) posted_at = Clock::now();
    int rc = urma_post_jetty_send_wr(port.slots.front().jetty, &wr, &bad);
    diag::log(options, port.rail, "ub_rm_probe", diag::Remote{*path},
              " event=post probe_jetty=", port.slots.front().jetty->jetty_id.id,
              " probe_token=", token, " bytes=1 rc=", rc, " acceptance=",
              !rc          ? "accepted"
              : bad == &wr ? "rejected"
                           : "unknown",
              " timeout_ms=", options.probe_timeout.count());
    if (rc && bad == &wr) {
        reset = true;
        releaseRemote();
        return rc == EINVAL || rc == EEXIST ? ProbePost::kRejected
                                            : ProbePost::kRetry;
    }
    edge = path;
    ambiguous = rc != 0;
    in_flight = true;
    deadline = now + options.probe_timeout;
    return ProbePost::kStarted;
}

void ProbeChannel::poll(Time now, const Options& options, bool stopping) {
    if (!in_flight) return;
    auto& slot = port.slots.front();
    urma_cr_t records[8]{};
    int count = urma_poll_jfc(port.jfc, 8, records);
    const urma_cr_t* done = nullptr;
    for (int i = 0; i < count; ++i) {
        auto& cr = records[i];
        port.marker(cr);
        if (cr.status == URMA_CR_WR_SUSPEND_DONE ||
            cr.status == URMA_CR_WR_FLUSH_ERR_DONE || cr.flag.bs.s_r)
            continue;
        if (cr.user_ctx != token) {
            diag::log(options, port.rail, "ub_rm_probe", diag::Remote{*edge},
                      " event=ignored reason=token_mismatch probe_jetty=",
                      slot.jetty->jetty_id.id, " probe_token=", token,
                      " received_token=", cr.user_ctx,
                      " status=", int(cr.status));
            continue;
        }
        if (done) ambiguous = true;
        done = &cr;
    }
    if (done && !ambiguous) {
        // Some providers omit WRITE lengths. A nonzero length must
        // match the one-byte probe before it can prove recovery.
        const bool valid =
            done->status != URMA_CR_SUCCESS || done->completion_len <= 1;
        if (!reset && !stopping && now < deadline && valid) {
            observeProbe(*edge, done->status, now, options, port.rail,
                         slot.jetty->jetty_id.id, token, posted_at);
            const auto interval = options.probe_retire_interval;
            reset = done->status == URMA_CR_ACK_TIMEOUT_ERR ||
                    (done->status == URMA_CR_LOC_ACCESS_ERR &&
                     (edge->failures == 1 ||
                      (interval && edge->failures % interval == 0)));
        } else {
            // Stale or malformed evidence can retire only the token.
            diag::log(options, port.rail, "ub_rm_probe", diag::Remote{*edge},
                      " event=ignored reason=",
                      stopping ? "shutdown"
                      : reset  ? "reset"
                      : !valid ? "length"
                               : "late",
                      " probe_jetty=", slot.jetty->jetty_id.id,
                      " probe_token=", token, " status=", int(done->status),
                      " bytes=", done->completion_len);
            reset = true;
        }
    } else {
        if (!reset && !ambiguous && count >= 0 && !stopping && now < deadline)
            return;
        if (!reset)
            diag::log(options, port.rail, "ub_rm_probe", diag::Remote{*edge},
                      " event=unconfirmed reason=",
                      stopping    ? "shutdown"
                      : ambiguous ? "ambiguous"
                      : count < 0 ? "poll_error"
                                  : "deadline",
                      " probe_jetty=", slot.jetty->jetty_id.id,
                      " probe_token=", token, " poll_rc=", count,
                      " isolated=", edge->isolated);
        reset = true;
        slot.beginFlush();
        if (!slot.drainSq()) {
            if (!options.drained ||
                !options.drained(port.rail.id, slot.jetty, port.jfr, port.jfc))
                return;
            slot.fenced = slot.flushing;
        }
    }
    if (reset) {
        slot.beginFlush();
        diag::log(
            options, port.rail, "ub_rm_probe", diag::Remote{*edge},
            " event=reset_requested probe_jetty=", slot.jetty->jetty_id.id,
            " probe_token=", token, " flush_started=", slot.flushing);
        if (edge->next <= now) edge->next = now + options.probe_interval;
    }
    in_flight = false;
    edge.reset();
    releaseRemote();
}

int ProbeChannel::releaseRemote() {
    if (in_flight) return EBUSY;
    if (remote && urma_unimport_seg(remote)) return EBUSY;
    remote = nullptr;
    if (target && !imported && urma_unimport_jetty(target)) return EBUSY;
    imported.reset();
    target = nullptr;
    return 0;
}

int ProbeChannel::release() {
    if (reset && !port.slots.empty()) port.slots.front().retired = true;
    if (releaseRemote() || port.release()) return EBUSY;
    if (local && urma_unregister_seg(local)) return EBUSY;
    local = nullptr;
    if (local_token && urma_free_token_id(local_token) != URMA_SUCCESS)
        return EBUSY;
    local_token = nullptr;
    return 0;
}
}  // namespace mooncake::ub_reliability
