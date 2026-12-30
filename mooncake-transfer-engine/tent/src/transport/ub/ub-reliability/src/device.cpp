// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "fault_diag.h"
#include "internal.h"
#include "ub_reliability/core/lane.h"
#include "ub_reliability/core/path_router.h"

#include <algorithm>
#include <new>
#include <type_traits>

namespace mooncake::ub_reliability {

const ReadyPaths& Segment::readyPaths(const std::shared_ptr<Target>& target) {
    if (ready.binding.lock() == target &&
        ready.slots.size() == target->edges.size())
        return ready;

    // The remote segment and receive Jettys may have different orderings.
    // Resolve this join once, then re-evaluate health, locality and credits
    // on every selection. A recovered pair appends a new binding slot.
    ReadyPaths graph;
    graph.binding = target;
    graph.slots.resize(target->edges.size(), SIZE_MAX);
    for (size_t i = 0; i < target->edges.size(); ++i) {
        const auto& eid = target->edges[i]->peer.jetty.jetty_id.eid;
        for (size_t j = 0; j < remote.size(); ++j) {
            if (target->lanes[i] == lanes[j] &&
                std::equal(std::begin(eid.raw), std::end(eid.raw),
                           remote[j].segment.ubva.eid.raw)) {
                graph.slots[i] = j;
                break;
            }
        }
    }
    ready = std::move(graph);
    return ready;
}

int Device::Impl::mapSgl(Pending& p, urma_sg_t& sg,
                         std::vector<urma_sge_t>& copy, bool remote,
                         uint64_t& total) {
    total = 0;
    if (!sg.num_sge) {
        sg.sge = nullptr;
        return 0;
    }
    auto& rail = lanes[p.index].rail;
    const auto limit =
        p.receive ? rail.jfr.max_sge : rail.jetty.jfs_cfg.max_sge;
    if (!sg.sge || sg.num_sge > (limit ? limit : UINT8_MAX)) return EINVAL;
    copy.assign(sg.sge, sg.sge + sg.num_sge);
    for (auto& s : copy) {
        if (s.user_tseg) return ENOTSUP;
        auto it = segments.find(s.tseg);
        if (it == segments.end() || it->second->closing ||
            (it->second->destroy == urma_unimport_seg) != remote)
            return EINVAL;
        auto& mapping = *it->second;
        size_t route = p.index;
        if (remote && !mapping.remote.empty()) {
            if (!p.routed || p.route >= mapping.ready.slots.size())
                return EINVAL;
            route = mapping.ready.slots[p.route];
            if (route == SIZE_MAX) return ESTALE;
        } else if (remote && !mapping.lanes.empty()) {
            if (!p.target || p.target->incarnation != mapping.incarnation)
                return ESTALE;
            // Segment and Jetty publications can arrive in different orders.
            const auto& eid = p.target->edges[p.route]->peer.jetty.jetty_id.eid;
            route = p.route;
            auto matches = [&](size_t pos) {
                if (pos >= mapping.lanes.size() ||
                    mapping.lanes[pos] != p.index)
                    return false;
                const auto& seg = mapping.physical[pos]->seg;
                return std::equal(std::begin(eid.raw), std::end(eid.raw),
                                  seg.ubva.eid.raw);
            };
            if (!matches(route)) {
                route = 0;
                while (route < mapping.lanes.size() && !matches(route)) ++route;
                if (route == mapping.lanes.size()) return ESTALE;
            }
        }
        const auto base = mapping.remote.empty()
                              ? mapping.physical.front()->seg.ubva.va
                              : mapping.logical.seg.ubva.va;
        const auto offset = s.addr - base;
        auto*& physical = mapping.physical[route];
        if (!physical) {
            if (!remote || !p.routed || mapping.remote.empty()) return EINVAL;
            auto& r = mapping.remote[route];
            if (s.addr < base || offset > r.segment.len ||
                s.len > r.segment.len - offset)
                return EINVAL;
            // chain() holds the device lock. A failed import owns no handle
            // and cannot invalidate a sibling path or an in-flight mapping.
            physical =
                urma_import_seg(rail.context.get(),
                                reinterpret_cast<urma_seg_t*>(r.context.data()),
                                &r.token, r.address, r.flag);
            if (!physical) return ENODATA;
        }
        if (s.addr < base || offset > physical->seg.len ||
            s.len > physical->seg.len - offset ||
            offset > UINT64_MAX - physical->seg.ubva.va)
            return EINVAL;
        s.addr = physical->seg.ubva.va + offset;
        s.tseg = physical;
        p.segments.push_back(it->second);
        total += s.len;
    }
    sg.sge = copy.data();
    return total > UINT32_MAX ? EOVERFLOW : 0;
}

int Device::Impl::prepare(Pending& p, const urma_jfs_wr_t* tx,
                          const urma_jfr_wr_t* rx) {
    if (rx) {
        p.receive = p.notify = true;
        p.rx = *rx;
        p.rx.next = nullptr;
        p.cookie = rx->user_ctx;
        return mapSgl(p, p.rx.src, p.src, false, p.bytes);
    }
    if (tx->flag.bs.has_drv_ext || tx->flag.bs.db_bypass || tx->flag.bs.udf)
        return ENOTSUP;
    auto it = targets.find(tx->tjetty);
    if (it == targets.end() || it->second->closing) return EINVAL;
    p.target = it->second;
    p.tx = *tx;
    p.tx.next = nullptr;
    p.tx.tjetty = p.target->physical[p.route];
    p.cookie = tx->user_ctx;
    p.notify = tx->flag.bs.complete_enable;
    // Track even unsignalled WRs. Hide successful internal CQEs on delivery.
    p.tx.flag.bs.complete_enable = 1;
    switch (tx->opcode) {
        case URMA_OPC_READ:
        case URMA_OPC_WRITE:
        case URMA_OPC_WRITE_IMM: {
            bool read = tx->opcode == URMA_OPC_READ;
            if ((read ? tx->rw.src : tx->rw.dst).num_sge != 1) return EINVAL;
            uint64_t dst_bytes{};
            int rc = mapSgl(p, p.tx.rw.src, p.src, read, p.bytes);
            if (rc) return rc;
            rc = mapSgl(p, p.tx.rw.dst, p.dst, !read, dst_bytes);
            if (rc) return rc;
            return p.bytes && p.bytes == dst_bytes ? 0 : EINVAL;
        }
        case URMA_OPC_SEND_INVALIDATE: {
            auto seg = segments.find(tx->send.tseg);
            if (seg == segments.end() || seg->second->closing ||
                !seg->second->remote.empty() ||
                seg->second->destroy != urma_unimport_seg)
                return EINVAL;
            p.segments.push_back(seg->second);
            p.tx.send.tseg = seg->second->physical[p.index];
            [[fallthrough]];
        }
        case URMA_OPC_SEND:
        case URMA_OPC_SEND_IMM:
            return mapSgl(p, p.tx.send.src, p.src, false, p.bytes);
        default:
            return ENOTSUP;
    }
}

std::optional<Lease> Device::Impl::tryLease(const Candidate& path,
                                            const Request& request) {
    auto* p = static_cast<Pending*>(request.host_cookie);
    auto& lane = lanes[p->index];
    auto& rail = lane.rail;
    if (!lane.eligible || lane.deleting || path.id != rail.id ||
        lane.sends + lane.receives >= businessDepth(lane))
        return {};
    if (p->routed && p->target->edges[p->route]->retired) return {};
    if (p->routed && options.pool_enabled) {
        size_t pending_retire = 0, quarantined = 0;
        for (const auto& l : lanes) {
            pending_retire += l.retired;
            quarantined += l.quarantined;
        }
        if (quarantined >= options.quarantine_budget ||
            pending_retire >= options.tombstone_budget)
            return {};
    }
    if (p->receive) {
        if (lane.receives >= rail.jfr.depth) return {};
        ++lane.receives;
    } else if (p->routed && options.pool_enabled) {
        if (lane.idle.empty()) return {};
        p->slot = lane.idle.back();
        lane.idle.pop_back();
        ++lane.slots[p->slot].outstanding;
        ++lane.sends;
    } else {
        auto& anchor = lane.slots.front();
        if (anchor.outstanding >= rail.jetty.jfs_cfg.depth) return {};
        ++anchor.outstanding;
        ++lane.sends;
    }
    if (p->routed) {
        ++routed_pending;
        auto& edge = *p->target->edges[p->route];
        ++edge.load->wrs;
        edge.load->bytes += p->bytes;
        ++edge.wrs;
        edge.bytes += p->bytes;
    }
    return Lease{p->shared_from_this(), p, path.generation, lane.epoch};
}

bool Device::Impl::claimPost(const Candidate& path, const Lease& lease) {
    const auto& p = *static_cast<Pending*>(lease.lane_context);
    const auto& lane = lanes[p.index];
    if (p.routed && !options.claim) return !stopping;
    if (p.routed && (lane.slots[p.slot].retired ||
                     blocked(lane.rail.id, *p.target->edges[p.route])))
        return false;
    return core::checkClaim(stopping, lane.eligible && lane.rail.id == path.id,
                            lane.generation, lease.context_incarnation,
                            lane.epoch,
                            lease.lane_generation) == core::ClaimClosed::kNone;
}

void Device::Impl::releaseUnused(Lease lease) {
    auto* p = static_cast<Pending*>(lease.lane_context);
    auto& lane = lanes[p->index];
    if (p->routed) {
        --routed_pending;
        if (p->failed) --failed_pending;
        auto& edge = *p->target->edges[p->route];
        --edge.load->wrs;
        edge.load->bytes -= p->bytes;
        --edge.wrs;
        edge.bytes -= p->bytes;
    }
    if (!p->receive) {
        auto& member = lane.slots[p->slot];
        --member.outstanding;
        if (p->slot && !member.retired) lane.idle.push_back(p->slot);
        if (p->slot && member.retired && options.background_maintenance) {
            retire_pending = true;
            wake.notify_all();
        }
    }
    --(p->receive ? lane.receives : lane.sends);
}

bool Device::Impl::requestFence(AttemptToken, const Lease& lease) {
    auto* p = static_cast<Pending*>(lease.lane_context);
    failAttempt(*p, !p->rejected);
    if (p->routed && !p->slot) fault(p->index);
    return true;
}

PostAcceptance Device::Impl::post(AttemptToken token, const Candidate&,
                                  const Request&, const Lease& lease) {
    auto* p = static_cast<Pending*>(lease.lane_context);
    auto& lane = lanes[p->index];
    // Publish both indexes before calling URMA. After acceptance the host
    // must never see an allocation failure for this WR and retry it.
    try {
        auto entry = p->shared_from_this();
        pending.emplace(token, entry);
        (p->receive ? receives : sends).push_back(entry);
    } catch (const std::bad_alloc&) {
        pending.erase(token);
        p->result = ENOMEM;
        return PostAcceptance::kNotAccepted;
    }
    p->token = token;
    p->posted = Clock::now();
    bool rejected;
    if (p->receive) {
        p->rx.user_ctx = token;
        urma_jfr_wr_t* bad = nullptr;
        p->result = p->via_jfr ? urma_post_jfr_wr(lane.jfr, &p->rx, &bad)
                               : urma_post_jetty_recv_wr(
                                     lane.slots.front().jetty, &p->rx, &bad);
        rejected = bad == &p->rx;
    } else {
        p->tx.user_ctx = token;
        urma_jfs_wr_t* bad = nullptr;
        p->result =
            urma_post_jetty_send_wr(lane.slots[p->slot].jetty, &p->tx, &bad);
        rejected = bad == &p->tx;
    }
    if (!p->result) return PostAcceptance::kAccepted;
    diag::fault(options, lane, *p, rejected ? "post_rejected" : "post_unknown",
                p->result);
    if (rejected && p->slot) {
        // A bad-WR pointer can contradict an inline CQE. Before permitting
        // replay, process the shared JFC while this token is still registered
        // and its post gate is open. Other tokens must progress normally.
        p->rejected = true;
        size_t remaining = lane.rail.jfc.depth;
        while (remaining) {
            const int n = pollLane(p->index);
            if (n < 0) return PostAcceptance::kUnknown;
            if (!n || size_t(n) >= remaining) break;
            remaining -= n;
        }
    }
    return rejected ? PostAcceptance::kNotAccepted : PostAcceptance::kUnknown;
}

// The native adapter reports queue facts. Only a peer handshake may make
// a rebuilt queue generation eligible.
std::optional<size_t> Device::Impl::selectPath(bool peer_handshake) const {
    const size_t start = lanes[active].eligible || lanes[active].awaiting_peer
                             ? active
                             : active + 1;
    return core::PathRouter::select(
               lanes.size(), start,
               [&](size_t begin, size_t count, core::PathFacts* out) {
                   for (size_t i = 0; i < count; ++i) {
                       const auto& lane = lanes[begin + i];
                       auto& facts = out[i];
                       facts.reachable = !lane.draining;
                       facts.healthy = lane.eligible ||
                                       (peer_handshake && lane.awaiting_peer &&
                                        !targets.empty());
                       // An ordered proposal must be usable by every live
                       // binding that will share this anchor.
                       if (peer_handshake) {
                           for (const auto& item : targets) {
                               const auto& t = *item.second;
                               if (!t.closing &&
                                   (begin + i >= t.edges.size() ||
                                    t.lanes[begin + i] != begin + i ||
                                    blocked(lane.rail.id,
                                            *t.edges[begin + i]))) {
                                   facts.healthy = false;
                                   break;
                               }
                           }
                       }
                       auto& score = facts.score;
                       score.quota_available =
                           lane.sends + lane.receives < lane.rail.jfc.depth;
                       score.topology_rank = lane.rail.topology_rank;
                       score.normalized_inflight =
                           static_cast<double>(lane.sends + lane.receives) /
                           lane.rail.jfc.depth;
                       score.path_inflight_wrs = lane.sends;
                   }
               },
               [](size_t) { return true; })  // Serialized by the device lock.
        .index;
}

// Physical one-sided routing is recomputed on every WR. Ordered traffic
// keeps its peer-confirmed anchor and never borrows an exclusive send slot.
int Device::Impl::chooseReadWritePath(const Target& target, size_t start,
                                      const std::vector<size_t>& rejected,
                                      const ReadyPaths* ready,
                                      size_t& index) const {
    bool reachable = false;
    auto decision = core::PathRouter::select(
        target.edges.size(), start % target.edges.size(),
        [&](size_t begin, size_t n, core::PathFacts* out) {
            for (size_t i = 0; i < n; ++i) {
                const size_t route = begin + i;
                const size_t k = target.lanes[route];
                const auto& l = lanes[k];
                const auto& e = *target.edges[route];
                auto& f = out[i];
                // The binding pins the exact registry version. Reading its
                // counters and charging the lease share the device lock.
                f.stale =
                    e.retired || (ready && ready->slots[route] == SIZE_MAX);
                if (f.stale) continue;
                f.reachable = l.eligible && !l.draining && !l.awaiting_peer &&
                              std::find(rejected.begin(), rejected.end(), k) ==
                                  rejected.end();
                if (!f.reachable) continue;
                f.healthy = !blocked(l.rail.id, e);
                reachable |= f.reachable && f.healthy;
                const auto depth = l.rail.jetty.jfs_cfg.depth;
                f.leaseable = options.pool_enabled
                                  ? !l.deleting && !l.idle.empty()
                                  : l.sends < depth;
                auto& score = f.score;
                score.quota_available = l.sends + l.receives < businessDepth(l);
                score.topology_rank = posting_ranks && k < posting_ranks->size()
                                          ? (*posting_ranks)[k]
                                          : l.rail.topology_rank;
                score.normalized_inflight =
                    double(l.sends + l.receives) / l.rail.jfc.depth;
                score.normalized_quota_wrs =
                    options.pool_enabled
                        ? double(l.desired - l.idle.size()) / l.desired
                        : double(l.sends) / depth;
                score.target_inflight_wrs = e.load->wrs;
                score.target_inflight_bytes = e.load->bytes;
                score.path_inflight_wrs = e.wrs;
                score.path_inflight_bytes = e.bytes;
                score.has_bandwidth_sample = e.bandwidth >= 0;
                score.ewma_bandwidth_bytes_per_second = e.bandwidth;
            }
        },
        [](size_t) {
            return true;
        });  // Selection and lease share the device lock.
    if (!decision.index && !reachable && decision.stale) return ESTALE;
    if (!decision.index) return reachable ? EAGAIN : ENETDOWN;
    index = *decision.index;
    return 0;
}

int Device::Impl::submit(const urma_jfs_wr_t* tx, const urma_jfr_wr_t* rx,
                         bool via_jfr, uint64_t deadline_ns) {
    if (stopping) return ESHUTDOWN;
    const bool message =
        rx || (tx->opcode != URMA_OPC_READ && tx->opcode != URMA_OPC_WRITE);
    const bool needs_order = message || tx->flag.bs.fence ||
                             tx->flag.bs.comp_order || tx->flag.bs.place_order;
    const bool routed = !ordered && !needs_order;
    if (needs_order && routed_pending) return EAGAIN;
    if (needs_order && needs_peer_confirmation) return ENOTCONN;
    const Target* target = nullptr;
    const ReadyPaths* ready = nullptr;
    if (!rx) {
        auto it = targets.find(tx->tjetty);
        if (it == targets.end() || it->second->closing) return EINVAL;
        target = it->second.get();
        if (routed && options.pool_enabled &&
            options.unordered_pool_completions) {
            const auto& sg =
                tx->opcode == URMA_OPC_READ ? tx->rw.src : tx->rw.dst;
            if (sg.num_sge != 1 || !sg.sge) return EINVAL;
            const auto seg = segments.find(sg.sge->tseg);
            if (seg == segments.end() || seg->second->closing) return EINVAL;
            auto& mapping = *seg->second;
            if (!mapping.remote.empty()) {
                if (mapping.incarnation != target->incarnation) return ESTALE;
                ready = &mapping.readyPaths(it->second);
            }
        }
    }
    std::vector<size_t> rejected;
    for (size_t i = 0; i < lanes.size(); ++i) {
        size_t index = active;
        size_t route = active;
        if (routed) {
            int rc =
                chooseReadWritePath(*target, rotation, rejected, ready, route);
            if (rc) return rc;
            index = target->lanes[route];
        } else if (target && (index >= target->lanes.size() ||
                              target->lanes[index] != index)) {
            return ENOTCONN;
        } else if (!lanes[index].eligible ||
                   (target &&
                    blocked(lanes[index].rail.id, *target->edges[index]))) {
            return ENETDOWN;
        }
        auto& lane = lanes[index];
        auto& queue = rx ? receives : sends;
        size_t capacity =
            rx ? lane.rail.jfr.depth
               : (routed ? send_capacity : lane.rail.jetty.jfs_cfg.depth);
        if (routed && options.pool_enabled) capacity += failed_pending;
        if (queue.size() >= capacity) return EAGAIN;
        auto p = std::make_shared<Pending>();
        p->index = index;
        p->route = route;
        p->via_jfr = via_jfr;
        p->routed = routed;
        int rc = prepare(*p, tx, rx);
        if (rc) return rc;
        // Path resolution and the first native segment import can exhaust
        // the request budget. No lease or WR has been issued at this point.
        if (deadline_ns &&
            static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    Clock::now().time_since_epoch())
                    .count()) >= deadline_ns)
            return ETIMEDOUT;
        auto op =
            rx                            ? Operation::kReceive
            : tx->opcode == URMA_OPC_READ ? Operation::kRead
            : tx->opcode == URMA_OPC_WRITE || tx->opcode == URMA_OPC_WRITE_IMM
                ? Operation::kWrite
                : Operation::kSend;
        Request req{++sequence, p->bytes,
                    op,         p.get(),
                    nullptr,    LengthPolicy::kSuccessImpliesFullLength};
        auto result =
            engine.submit({lane.rail.id, lane.generation}, req, *this, *this);
        if (result.code != SubmitCode::kSubmitted) return EAGAIN;
        // Attribute immediate replays to the rail that received the new post.
        if (routed && i && p->token) {
            if (auto& stats = target->edges[route]->traffic)
                ++stats->window.retries;
        }
        if (auto settlement = engine.progress(result.token, true)) {
            if (pending.erase(result.token)) queue.pop_back();
            // A synchronously rejected WR never reaches settle().
            if (routed && p->token && p->result != EAGAIN) {
                if (auto& stats = target->edges[route]->traffic)
                    ++stats->window.errors;
            }
            const bool link_error = p->result == EIO || p->result == ENETDOWN ||
                                    p->result == ENODEV ||
                                    p->result == URMA_FAIL;
            if (link_error) failAttempt(*p, true);
            releaseUnused(std::move(settlement->lease));
            if (!link_error || !routed) return p->result;
            // Zero acceptance is the only safe immediate replay. Try each
            // other rail once; never reuse an errored member.
            rejected.push_back(index);
            continue;
        }
        if (routed) {
            rotation = (route + 1) % target->edges.size();
            if (active != index) needs_peer_confirmation = true;
            active = index;
        }
        ordered |= needs_order;
        return 0;
    }
    return ENETDOWN;
}

template <class Wr>
int Device::Impl::chain(Wr* wr, Wr** bad, bool via_jfr,
                        const std::vector<uint8_t>* ranks,
                        uint64_t deadline_ns) {
    if (!bad) return EINVAL;
    *bad = wr;
    if (!wr) return EINVAL;
    std::lock_guard guard(lock);
    posting_ranks = ranks;
    struct ClearRanks {
        Impl& owner;
        ~ClearRanks() { owner.posting_ranks = nullptr; }
    } clear{*this};
    for (auto *fast = wr, *slow = wr; fast && fast->next;) {
        fast = fast->next->next;
        slow = slow->next;
        if (fast == slow) return ELOOP;
    }
    while (wr) {
        int rc;
        try {
            if constexpr (std::is_same_v<Wr, urma_jfs_wr_t>)
                rc = submit(wr, nullptr, false, deadline_ns);
            else
                rc = submit(nullptr, wr, via_jfr, 0);
        } catch (const std::bad_alloc&) {
            return ENOMEM;
        }
        if (rc) return rc;
        wr = wr->next;
        *bad = wr;
    }
    return 0;
}

int Device::postJettySendWr(urma_jfs_wr_t* wr, urma_jfs_wr_t** bad) {
    return impl_->chain(wr, bad, false);
}

int Device::postJettySendWr(urma_jfs_wr_t* wr, urma_jfs_wr_t** bad,
                            const std::vector<uint8_t>& ranks) {
    return postJettySendWr(wr, bad, ranks, 0);
}

int Device::postJettySendWr(urma_jfs_wr_t* wr, urma_jfs_wr_t** bad,
                            const std::vector<uint8_t>& ranks,
                            uint64_t deadline_ns) {
    return impl_->chain(wr, bad, false, &ranks, deadline_ns);
}

int Device::postJettyRecvWr(urma_jfr_wr_t* wr, urma_jfr_wr_t** bad) {
    return impl_->chain(wr, bad, false);
}

int Device::postJfrWr(urma_jfr_wr_t* wr, urma_jfr_wr_t** bad) {
    return impl_->chain(wr, bad, true);
}

void Device::Impl::fault(size_t index) {
    auto& lane = lanes[index];
    if (lane.awaiting_peer) {
        lane.awaiting_peer = false;
        lane.draining = true;
    }
    if (lane.eligible) {
        lane.eligible = false;
        if (!stopping)
            diag::log(options, lane.rail, "ub_rm_fault",
                      " source=rail_disabled generation=", lane.generation);
        lane.epoch = engine.observePath({lane.rail.id, lane.generation},
                                        PathHealth::kFaulted);
    }
    if (lane.sends || lane.receives) {
        lane.draining = true;
        // A rail failure can precede any per-WR CQE. Enroll each leased
        // member in the native fence path even without a host callback.
        // A local port event provides no evidence against a remote peer.
        for (auto& item : pending) {
            auto& p = *item.second;
            if (!p.routed || p.index != index) continue;
            failAttempt(p, false);
            if (!p.slot) {
                // A shared direct Jetty is fenced as a unit, never refilled.
                auto& anchor = lane.slots.front();
                anchor.retired = true;
                anchor.beginFlush();
            }
        }
    }
}

void Device::Impl::complete(size_t index, const urma_cr_t& cr) {
    lanes[index].marker(cr);
    if (cr.status == URMA_CR_WR_SUSPEND_DONE ||
        cr.status == URMA_CR_WR_FLUSH_ERR_DONE)
        return;
    auto it = pending.find(cr.user_ctx);
    if (it == pending.end()) return;  // Late CQE, never match by host cookie.
    auto& p = *it->second;
    if (p.index != index || p.receive != bool(cr.flag.bs.s_r)) {
        fault(index);
        return;
    }
    p.cr = cr;
    // Only actual provider memory errors count. A synthesized length error
    // from a malformed success CQE is not evidence about the declared edge.
    if (param_errors && p.routed) {
        const auto path = key(lanes[index].rail.id, *p.target->edges[p.route]);
        if (cr.status == URMA_CR_LOC_LEN_ERR ||
            cr.status == URMA_CR_LOC_DATA_POISON)
            param_errors->noteError(path);
        else
            param_errors->noteSuccess(path);
    }
    bool length_ok = p.receive
                         ? cr.completion_len <= p.bytes
                         : !cr.completion_len || cr.completion_len == p.bytes;
    if (!length_ok && cr.status == URMA_CR_SUCCESS)
        p.cr.status = URMA_CR_LOC_LEN_ERR;
    bool success = p.cr.status == URMA_CR_SUCCESS;
    if (!success && !stopping)
        diag::fault(options, lanes[index], p, length_ok ? "cqe" : "cqe_length",
                    int(cr.status));
    engine.onCompletion(p.token, success, std::nullopt);
    if (!success || engine.needsFence(p.token)) {
        // A length/argument error still completes the business request. It
        // is not network evidence and must not request a link probe.
        if (p.cr.status == URMA_CR_LOC_OPERATION_ERR) fault(index);
        bool verify = p.cr.status != URMA_CR_LOC_LEN_ERR &&
                      p.cr.status != URMA_CR_LOC_DATA_POISON &&
                      p.cr.status != URMA_CR_LOC_OPERATION_ERR &&
                      p.cr.status != URMA_CR_UNSUPPORTED_OPCODE_ERR;
        failAttempt(p, verify);
    }
}

void Device::Impl::settle(AttemptToken token) {
    auto it = pending.find(token);
    if (it == pending.end()) return;
    auto& p = *it->second;
    auto& lane = lanes[p.index];
    auto settlement = engine.progress(token, lane.eligible);
    if (!settlement) return;
    if (p.unknown || settlement->execution == Execution::kUnknown) {
        p.unknown = true;
        p.cr = {};
        p.cr.status =
            p.rejected ? URMA_CR_LOC_OPERATION_ERR : URMA_CR_WR_FLUSH_ERR;
        p.cr.flag.bs.s_r = p.receive;
        p.cr.flag.bs.jetty = !p.via_jfr;
    }
    p.cr.local_id = options.logical_id;
    p.cr.user_ctx = p.cookie;
    p.cr.user_data =
        p.via_jfr ? lane.rail.jfr.user_ctx : lane.rail.jetty.user_ctx;
    if (p.receive) {
        for (auto& [key, target] : targets) {
            if (target->closing || p.index >= target->physical.size() ||
                target->lanes[p.index] != p.index)
                continue;
            const auto& id = target->physical[p.index]->id;
            if (id.id == p.cr.remote_id.id &&
                id.uasid == p.cr.remote_id.uasid &&
                std::equal(std::begin(id.eid.raw), std::end(id.eid.raw),
                           p.cr.remote_id.eid.raw)) {
                p.cr.remote_id = key->id;
                break;
            }
        }
    }
    if (p.routed) {
        if (auto& stats = p.target->edges[p.route]->traffic) {
            auto& w = stats->window;
            if (!p.unknown && settlement->execution == Execution::kSucceeded) {
                ++w.completed_wrs;
                (p.tx.opcode == URMA_OPC_READ ? w.read_bytes : w.write_bytes) +=
                    p.bytes;
            } else {
                ++w.errors;
            }
        }
    }
    if (p.routed && settlement->execution == Execution::kSucceeded) {
        const auto settled = Clock::now();
        if (timings.size() < timing_limit) {
            const auto ns = [](Clock::time_point t) {
                return std::chrono::duration_cast<std::chrono::nanoseconds>(
                           t.time_since_epoch())
                    .count();
            };
            const auto& ctx = *lane.rail.context;
            const auto& peer = p.target->edges[p.route]->peer.jetty.jetty_id;
            timings.push_back({p.cookie, p.bytes, ns(p.posted), ns(settled),
                               lane.rail.device_group, ctx.eid_index, ctx.eid,
                               peer.eid, p.tx.opcode == URMA_OPC_READ});
        }
        double dt = std::chrono::duration<double>(settled - p.posted).count();
        auto& rate = p.target->edges[p.route]->bandwidth;
        if (dt > 0) {
            double sample = p.bytes / dt;
            rate = rate < 0 ? sample : 0.875 * rate + 0.125 * sample;
        }
    }
    p.done = true;
    releaseUnused(std::move(settlement->lease));
    pending.erase(it);
}

// TENT only submits unordered one-sided WRs. Rebuild a failed local rail
// after its own outstanding WRs drain, keeping other rails operational.
// The new anchor remains unavailable until a fresh bootstrap imports a peer.
void Device::Impl::repair(Lane& lane) {
    if (ordered || !lane.draining || lane.sends || lane.receives ||
        lane.probing())
        return;
    if (lane.release()) return;
    lane.rail.jetty.shared = {};
    if (!lane.create(options.pool_enabled ? options.send_jettys_per_rail : 0))
        return;
    ++lane.generation;
    lane.rx_error = lane.draining = false;
    lane.awaiting_peer = true;
    lane.service_edges = !lane.edges.empty();
}

void Device::Impl::trackPath(const Lane& lane, Edge& edge) {
    if (!options.path_stats_log || edge.traffic) return;
    // Allocate only at bind time, never on WR submission or completion.
    try {
        const auto id = key(lane.rail.id, edge);
        auto found = traffic.find(id);
        if (found == traffic.end()) {
            auto path = std::make_shared<PathTraffic>();
            path->rail = lane.rail.id;
            path->device_group = lane.rail.device_group;
            path->eid_index = lane.rail.context->eid_index;
            path->local = lane.rail.context->eid;
            path->remote = edge.peer.jetty.jetty_id.eid;
            found = traffic.emplace(id, std::move(path)).first;
        }
        edge.traffic = found->second;
    } catch (const std::bad_alloc&) {
        // Diagnostics must not prevent binding a usable path.
    }
}

void Device::Impl::reportPaths(std::unique_lock<std::mutex>& guard,
                               bool final) {
    const auto now = Clock::now();
    const auto elapsed =
        std::chrono::duration_cast<std::chrono::nanoseconds>(now - stats_since);
    if (elapsed.count() <= 0 || (!final && elapsed < std::chrono::seconds(1)))
        return;
    std::vector<PathTraffic> rows;
    try {
        rows.reserve(traffic.size());
    } catch (const std::bad_alloc&) {
        return;
    }
    stats_since = now;
    for (const auto& lane : lanes) {
        for (const auto& edge : lane.edges) {
            if (!edge->traffic) continue;
            auto& w = edge->traffic->window;
            // A retired binding can still own outstanding operations.
            w.inflight_wrs += edge->wrs;
            w.inflight_bytes += edge->bytes;
            if (edge->retired || edge.use_count() == 1) continue;
            w.bound = true;
            w.isolated |= edge->isolated;
            w.eligible |= lane.eligible && !lane.draining &&
                          !lane.awaiting_peer && !blocked(lane.rail.id, *edge);
        }
    }
    for (auto it = traffic.begin(); it != traffic.end();) {
        auto& path = *it->second;
        auto& w = path.window;
        if ((!final && w.bound) || w.inflight_wrs || w.completed_wrs ||
            w.errors || w.retries)
            rows.push_back(path);
        w = {};
        if (it->second.use_count() == 1)
            it = traffic.erase(it);
        else
            ++it;
    }
    if (rows.empty()) return;
    // The snapshot owns all fields. Formatting and log IO must not block
    // submissions or polling on the device mutex.
    guard.unlock();
    for (const auto& row : rows)
        diag::pathStats(options, row, now, elapsed, final);
    guard.lock();
}

void Device::Impl::maintain() {
    std::unique_lock guard(lock);
    auto tick = std::max(
        std::chrono::milliseconds(1),
        std::min(options.refill_interval, std::chrono::milliseconds(10)));
    Clock::time_point next_stats{};
    while (!stopping) {
        wake.wait_for(guard, tick, [&] { return stopping; });
        if (stopping) break;
        if (options.fault_log && Clock::now() >= next_stats) {
            for (const auto& lane : lanes) diag::pool(options, lane);
            next_stats = Clock::now() + std::chrono::seconds(1);
        }
        if (std::any_of(lanes.begin(), lanes.end(), [](const auto& l) {
                return l.retired || l.draining || l.service_edges ||
                       l.probing();
            }))
            progress();
        for (auto& lane : lanes)
            if (lane.draining) repair(lane);
        if (options.path_stats_log) reportPaths(guard, false);
    }
}

void Device::Impl::runPoolWorker(PoolWork work) {
    std::unique_lock guard(lock);
    const bool retire = work == PoolWork::Retire;
    auto& requested = retire ? retire_pending : refill_pending;
    const auto interval =
        std::max(std::chrono::milliseconds(1), options.refill_interval);
    bool retry = false;
    while (!stopping) {
        auto ready = [&] { return stopping || requested; };
        if (retry)
            wake.wait_for(guard, interval, ready);
        else
            wake.wait(guard, ready);
        if (stopping) break;
        requested = retry = false;
        for (auto& lane : lanes) {
            if (stopping) break;
            if (lane.draining || lane.awaiting_peer) continue;
            if (retire) {
                if (lane.retired) retireMembers(lane, &guard);
                retry |= lane.retired != 0;
            } else {
                if (lane.serving < lane.desired)
                    refill(lane, Clock::now(), &guard);
                retry |= lane.serving < lane.desired;
            }
        }
    }
}

void Device::Impl::joinWorkers() {
    if (maintenance.joinable()) maintenance.join();
    if (retire_worker.joinable()) retire_worker.join();
    if (refill_worker.joinable()) refill_worker.join();
}

int Device::Impl::pollLane(size_t i) {
    auto& lane = lanes[i];
    urma_cr_t records[32]{};
    // Native delete can clean this JFC. Other rails can still progress.
    if (lane.deleting) return 0;
    int n = urma_poll_jfc(lane.jfc, 32, records);
    if (n < 0) {
        if (!stopping && lane.eligible)
            diag::log(options, lane.rail, "ub_rm_fault",
                      " source=poll_jfc code=", n);
        fault(i);
        if (!ordered && lane.retired) lane.draining = true;
    }
    // Observe the entire batch before settling to catch contradictory
    // completions. The common poll path never walks all active WRs.
    for (int j = 0; j < n; ++j) complete(i, records[j]);
    for (int j = 0; j < n; ++j) settle(records[j].user_ctx);
    return n;
}

void Device::Impl::progress() {
    auto now = Clock::now();
    for (size_t i = 0; i < lanes.size(); ++i) {
        auto& lane = lanes[i];
        if (!lane.jfc || (!lane.sends && !lane.receives && !lane.retired))
            continue;
        pollLane(i);
    }
    if (options.send_timeout.count() > 0) {
        for (const auto& p : sends) {
            if (p->done || p->failed) continue;
            if (now - p->posted < options.send_timeout) break;
            // A late CQE can release ownership, but must not turn an
            // expired one-sided operation into success. Ordered SEND keeps
            // its native completion semantics through connection drain.
            if (p->routed) p->unknown = true;
            diag::fault(options, lanes[p->index], *p, "deadline", ETIMEDOUT);
            engine.reportFault(p->token);
            failAttempt(*p, true);
            if (p->routed && !p->slot) fault(p->index);
        }
    }
    servicePaths(now);
    for (auto& lane : lanes) {
        if (!lane.draining || (!lane.sends && !lane.receives)) continue;
        lane.flush();
        if (!options.drained) continue;
        bool fenced = true;
        for (auto& slot : lane.slots) {
            if (slot.jetty &&
                !options.drained(lane.rail.id, slot.jetty, lane.jfr, lane.jfc))
                fenced = false;
        }
        if (!fenced) continue;
        const auto tokens = engine.openAttempts();
        for (auto token : tokens) {
            auto it = pending.find(token);
            if (it == pending.end() || &lanes[it->second->index] != &lane)
                continue;
            engine.onFence(token);
            settle(token);
        }
    }
}

int Device::pollJfc(int count, urma_cr_t* records, bool* unknown) {
    if (count <= 0 || !records) return -EINVAL;
    auto& d = *impl_;
    std::lock_guard guard(d.lock);
    if (d.closed) return -ESHUTDOWN;
    d.progress();
    int out = 0;
    auto emit = [&](const Pending& p) {
        if (!p.notify && p.cr.status == URMA_CR_SUCCESS) return;
        if (unknown) unknown[out] = p.unknown;
        records[out++] = p.cr;
    };
    // TENT matches independent slices by token. A missing CQE on one rail
    // must not delay a completed slice on a different rail. Preserve the
    // native FIFO contract for messages and default standalone callers.
    if (d.options.unordered_pool_completions && !d.ordered) {
        if (d.routed_pending == d.sends.size()) return 0;
        for (auto it = d.sends.begin(); it != d.sends.end() && out < count;) {
            const auto& p = **it;
            if (!p.done) {
                ++it;
                continue;
            }
            emit(p);
            it = d.sends.erase(it);
        }
        return out;
    }
    // A posted receive must never block progress of a completed send.
    while (out < count) {
        auto* first = d.prefer_recv ? &d.receives : &d.sends;
        auto* second = d.prefer_recv ? &d.sends : &d.receives;
        auto& queue =
            !first->empty() && first->front()->done ? *first : *second;
        if (queue.empty() || !queue.front()->done) break;
        auto& p = *queue.front();
        emit(p);
        d.prefer_recv = !p.receive;
        queue.pop_front();
    }
    return out;
}

void Device::capturePathTimings(size_t limit) {
    std::lock_guard guard(impl_->lock);
    impl_->timings.reserve(limit);
    impl_->timings.clear();
    impl_->timing_limit = limit;
}

std::vector<PathTiming> Device::takePathTimings() {
    std::lock_guard guard(impl_->lock);
    impl_->timing_limit = 0;
    return std::move(impl_->timings);
}

PathId Device::activePath() const {
    std::lock_guard guard(impl_->lock);
    return impl_->stopping ? 0 : impl_->lanes[impl_->active].rail.id;
}

PathState Device::pathState(PathId id) const {
    std::lock_guard guard(impl_->lock);
    for (const auto& lane : impl_->lanes) {
        if (lane.rail.id != id) continue;
        if (lane.awaiting_peer) return PathState::kAwaitingPeer;
        if (lane.draining)
            return lane.sends || lane.receives ? PathState::kDraining
                                               : PathState::kRetired;
        return lane.eligible ? PathState::kReady : PathState::kFaulted;
    }
    return PathState::kMissing;
}

int Device::rebuildPath(PathId id) {
    auto& d = *impl_;
    std::lock_guard guard(d.lock);
    if (d.stopping) return ESHUTDOWN;
    if (!d.targets.empty() || !d.sends.empty() || !d.receives.empty())
        return EBUSY;
    for (auto& lane : d.lanes) {
        if (lane.rail.id != id) continue;
        if (!lane.draining) return EINVAL;
        if (lane.probing()) return EBUSY;
        lane.edges.clear();
        if (lane.release()) return EBUSY;
        lane.rail.jetty.shared = {};
        if (!lane.create(d.options.pool_enabled ? d.options.send_jettys_per_rail
                                                : 0)) {
            lane.release();
            return EIO;
        }
        ++lane.generation;
        lane.rx_error = lane.draining = false;
        lane.awaiting_peer = true;
        return 0;
    }
    return ENOENT;
}

int Device::reportFault(PathId id) {
    std::lock_guard guard(impl_->lock);
    if (impl_->stopping) return ESHUTDOWN;
    for (size_t i = 0; i < impl_->lanes.size(); ++i) {
        if (impl_->lanes[i].rail.id != id) continue;
        impl_->fault(i);
        return 0;
    }
    return ENOENT;
}

int Device::reportRecovery(PathId id) {
    std::lock_guard guard(impl_->lock);
    if (impl_->stopping) return ESHUTDOWN;
    for (auto& lane : impl_->lanes) {
        if (lane.rail.id != id) continue;
        if (lane.draining || lane.awaiting_peer) return EBUSY;
        if (lane.eligible) return 0;
        lane.epoch = impl_->engine.observePath({id, lane.generation},
                                               PathHealth::kEligible);
        lane.eligible = lane.epoch != 0;
        return lane.eligible ? 0 : EIO;
    }
    return ENOENT;
}

PathId Device::proposedPath() const {
    auto& d = *impl_;
    std::lock_guard guard(d.lock);
    if (d.stopping || !d.sends.empty() || !d.receives.empty()) return 0;
    const auto path = d.selectPath(true);
    return path ? d.lanes[*path].rail.id : 0;
}

int Device::activate(PathId id, uint64_t peer_epoch) {
    auto& d = *impl_;
    std::lock_guard guard(d.lock);
    if (d.stopping) return ESHUTDOWN;
    if (peer_epoch <= d.peer_epoch) return ESTALE;
    if (!d.sends.empty() || !d.receives.empty()) return EBUSY;
    for (size_t i = 0; i < d.lanes.size(); ++i) {
        if (d.lanes[i].rail.id != id) continue;
        auto& lane = d.lanes[i];
        if (lane.awaiting_peer && d.targets.empty()) return ENOTCONN;
        if (!lane.eligible && !lane.awaiting_peer) return ENETDOWN;
        // The peer echoes the proposal. Revalidate against current evidence
        // under the lock so a stale acknowledgment cannot redirect traffic.
        if (d.selectPath(true) != i) return ESTALE;
        if (lane.awaiting_peer) {
            lane.epoch = d.engine.observePath({id, lane.generation},
                                              PathHealth::kEligible);
            if (!lane.epoch) return EIO;
            lane.awaiting_peer = false;
            lane.eligible = true;
        }
        d.active = i;
        d.needs_peer_confirmation = false;
        d.ordered = true;
        d.peer_epoch = peer_epoch;
        return 0;
    }
    return ENOENT;
}

void Device::Impl::stop() {
    if (stopping) return;
    stopping = true;
    wake.notify_all();
    engine.beginStop();
    for (size_t i = 0; i < lanes.size(); ++i) fault(i);
}

void Device::beginStop() {
    std::lock_guard guard(impl_->lock);
    impl_->stop();
}

int Device::close() {
    std::lock_guard control(impl_->import_lock);
    std::unique_lock guard(impl_->lock);
    impl_->stop();
    // Keep the caller's shutdown deadline even when a provider is slow.
    // After stop no new provider call can start on either pool worker.
    for (const auto& lane : impl_->lanes)
        if (lane.creating || lane.deleting) return EBUSY;
    // import_lock serializes close callers. Join without the device lock.
    guard.unlock();
    impl_->joinWorkers();
    guard.lock();
    if (!impl_->sends.empty() || !impl_->receives.empty()) return EBUSY;
    // A transport may have stopped its pollers after all business records
    // were delivered. Continue progressing the independent probe fence on
    // each close attempt; never tear down a live probe registration.
    for (auto& lane : impl_->lanes) {
        for (auto& channel : lane.probes)
            if (channel->in_flight)
                channel->poll(Clock::now(), impl_->options, true);
        if (lane.probing()) return EBUSY;
    }
    if (impl_->options.path_stats_log && !impl_->closed)
        impl_->reportPaths(guard, true);
    return impl_->release();
}

Device::~Device() {
    // Destroying active native resources can leave a DMA writer targeting
    // freed host memory. Require an explicit drain before destruction.
    if (close() != 0) std::terminate();
}

}  // namespace mooncake::ub_reliability
