// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "fake_urma.h"
#include <cstring>
#include <mutex>
#include <utility>

// Provider calls on different rails and pool workers may overlap. Keep
// the test barriers outside the lock protecting fake handles and queues.
namespace {
std::recursive_mutex provider_lock;
}

namespace fake {
State state;
void State::finish(size_t i, uint32_t bytes, urma_cr_status_t status) {
    std::lock_guard guard(provider_lock);
    const auto& c = calls.at(i);
    urma_cr_t cr{};
    cr.user_ctx = c.token;
    cr.completion_len = bytes;
    cr.status = status;
    cr.flag.bs.s_r = c.receive;
    cr.flag.bs.jetty = !c.jfr;
    cr.remote_id.id = 100 + c.rail;
    cr.imm_data = 123;
    cq[c.jfc].push_back(cr);
}
}  // namespace fake

using fake::Failure;
using fake::state;

namespace {
uint32_t railId(const urma_context_t* ctx) {
    return ctx->dev ? ctx->eid.raw[15] - 1 : ctx->eid_index;
}
template <class T>
T* make(urma_context_t* ctx) {
    std::lock_guard guard(provider_lock);
    auto* p = new T{};
    ++state.live;
    p->urma_ctx = ctx;
    return p;
}
template <class T>
int drop(T* p) {
    std::lock_guard guard(provider_lock);
    delete p;
    --state.live;
    return 0;
}
template <class Wr>
int submit(Wr* wr, Wr** bad) {
    if (state.reject) {
        *bad = wr;
        return std::exchange(state.reject, 0);
    }
    return std::exchange(state.unknown, 0);
}
}  // namespace

extern "C" {
urma_jfc_t* urma_create_jfc(urma_context_t* ctx, urma_jfc_cfg_t*) {
    if (state.consume(Failure::kCreateJfc)) return nullptr;
    return make<urma_jfc_t>(ctx);
}
urma_jfr_t* urma_create_jfr(urma_context_t* ctx, urma_jfr_cfg_t* cfg) {
    std::lock_guard guard(provider_lock);
    if (state.consume(Failure::kCreateJfr)) return nullptr;
    auto* p = make<urma_jfr_t>(ctx);
    state.recv_cq[p] = cfg->jfc;
    return p;
}
urma_jetty_t* urma_create_jetty(urma_context_t* ctx, urma_jetty_cfg_t* cfg) {
    if (state.on_create_jetty) state.on_create_jetty();
    std::lock_guard guard(provider_lock);
    // Native TENT binds a separate receive JFC via the shared JFR. The
    // reliability device supplies a single shared JFC for both directions.
    const auto receiver = state.recv_cq.find(cfg->shared.jfr);
    if (state.fail_create == int(railId(ctx)) || !cfg->jfs_cfg.jfc ||
        receiver == state.recv_cq.end() || !receiver->second ||
        (cfg->shared.jfc && cfg->shared.jfc != cfg->jfs_cfg.jfc) ||
        (!cfg->shared.jfc && receiver->second == cfg->jfs_cfg.jfc))
        return nullptr;
    auto* p = make<urma_jetty_t>(ctx);
    p->jetty_id.id = ++state.next_id;
    p->jetty_id.eid = ctx->eid;
    state.send_cq[p] = cfg->jfs_cfg.jfc;
    return p;
}
int urma_modify_jfr(urma_jfr_t*, urma_jfr_attr_t* attr) {
    if (attr->state != URMA_JFR_STATE_ERROR) return EINVAL;
    ++state.flushes;
    return 0;
}
int urma_flush_jetty(urma_jetty_t*, int, urma_cr_t*) {
    return std::exchange(state.sq_busy, 0);
}
int urma_modify_jetty(urma_jetty_t* j, urma_jetty_attr_t* attr) {
    std::lock_guard guard(provider_lock);
    if (attr->state == URMA_JETTY_STATE_RESET) {
        if (state.consume(Failure::kResetJetty)) return EBUSY;
        ++state.resets;
        return 0;
    }
    if (attr->state != URMA_JETTY_STATE_ERROR) return EINVAL;
    if (!state.hold_marker) {
        urma_cr_t marker{};
        marker.local_id = j->jetty_id.id;
        marker.status = URMA_CR_WR_FLUSH_ERR_DONE;
        state.cq[state.send_cq.at(j)].push_back(marker);
    }
    ++state.flushes;
    return 0;
}
int urma_delete_jfc(urma_jfc_t* p) {
    if (state.consume(Failure::kDeleteJfc)) return EBUSY;
    std::lock_guard guard(provider_lock);
    state.cq.erase(p);
    return drop(p);
}
int urma_delete_jfr(urma_jfr_t* p) {
    std::lock_guard guard(provider_lock);
    if (state.consume(Failure::kDeleteJfr)) return EBUSY;
    state.recv_cq.erase(p);
    return drop(p);
}
int urma_delete_jetty(urma_jetty_t* p) {
    if (state.consume(Failure::kDeleteJetty)) return EBUSY;
    if (state.on_delete_jetty) state.on_delete_jetty();
    std::lock_guard guard(provider_lock);
    state.send_cq.erase(p);
    return drop(p);
}

urma_target_jetty_t* urma_import_jetty(urma_context_t* ctx, urma_rjetty_t* peer,
                                       urma_token_t*) {
    {
        std::lock_guard guard(provider_lock);
        if (peer->tp_type != URMA_CTP) ++state.non_ctp;
        ++state.import_attempts;
    }
    if (state.on_target_import) state.on_target_import();
    const auto error =
        state.import_errors.find({railId(ctx), peer->jetty_id.eid.raw[15]});
    if (error != state.import_errors.end()) {
        errno = error->second;
        return nullptr;
    }
    auto* p = make<urma_target_jetty_t>(ctx);
    p->id = peer->jetty_id;
    return p;
}
urma_status_t urma_get_rjetty(urma_jetty_t* jetty, urma_rjetty_t** out,
                              uint32_t* size) {
    if (state.consume(Failure::kExportFailed)) return URMA_FAIL;
    if (state.consume(Failure::kExportNull)) {
        *out = nullptr;
        *size = 0;
        return URMA_SUCCESS;
    }
    auto* value = new urma_rjetty_t{};
    value->jetty_id = jetty->jetty_id;
    value->type = URMA_JETTY;
    value->trans_mode = URMA_TM_RM;
    value->tp_type = URMA_CTP;
    *size = sizeof(*value);
    *out = value;
    if (state.consume(Failure::kExportShort)) *size = 1;
    if (state.consume(Failure::kExportOversize)) *size = (1u << 20) + 1;
    return URMA_SUCCESS;
}
void urma_put_rjetty(urma_rjetty_t* desc) { delete desc; }
urma_status_t urma_get_seg_ctx(urma_target_seg_t* seg, urma_seg_t** out,
                               uint32_t* size) {
    if (state.consume(Failure::kExportFailed)) return URMA_FAIL;
    if (state.consume(Failure::kExportNull)) {
        *out = nullptr;
        *size = 0;
        return URMA_SUCCESS;
    }
    if (state.consume(Failure::kExportSegment)) return URMA_FAIL;
    *out = new urma_seg_t(seg->seg);
    *size = sizeof(**out);
    if (state.consume(Failure::kExportShort)) *size = 1;
    if (state.consume(Failure::kExportOversize)) *size = (1u << 20) + 1;
    return URMA_SUCCESS;
}
void urma_put_seg_ctx(urma_seg_t* seg) { delete seg; }
urma_token_id_t* urma_alloc_token_id(urma_context_t*) {
    if (state.consume(Failure::kAllocateToken)) return nullptr;
    std::lock_guard guard(provider_lock);
    ++state.live;
    return new urma_token_id_t{};
}
urma_status_t urma_free_token_id(urma_token_id_t* token) {
    if (state.consume(Failure::kFreeToken)) return URMA_FAIL;
    std::lock_guard guard(provider_lock);
    delete token;
    --state.live;
    return URMA_SUCCESS;
}
int urma_unimport_jetty(urma_target_jetty_t* p) {
    ++state.target_releases;
    if (std::exchange(state.fail_unimport_target, 0)) return EBUSY;
    return drop(p);
}
urma_target_seg_t* urma_register_seg(urma_context_t* ctx, urma_seg_cfg_t* cfg) {
    if (state.fail_registration == int(railId(ctx))) return nullptr;
    auto* p = make<urma_target_seg_t>(ctx);
    p->seg.ubva.va = cfg->va;
    p->seg.len = cfg->len;
    p->seg.token_id = railId(ctx);
    p->seg.ubva.eid = ctx->eid;
    return p;
}
int urma_unregister_seg(urma_target_seg_t* p) {
    if (state.consume(Failure::kUnregisterSegment)) return EBUSY;
    return drop(p);
}
urma_target_seg_t* urma_import_seg(urma_context_t* ctx, urma_seg_t* seg,
                                   urma_token_t*, uint64_t,
                                   urma_import_seg_flag_t) {
    const auto route =
        std::make_pair(railId(ctx), uint8_t(seg->ubva.eid.raw[15]));
    {
        std::lock_guard guard(provider_lock);
        ++state.segment_attempts[route];
    }
    if (state.on_segment_import) state.on_segment_import();
    if (auto it = state.segment_errors.find(route);
        it != state.segment_errors.end()) {
        errno = it->second;
        return nullptr;
    }
    auto* p = make<urma_target_seg_t>(ctx);
    p->seg = *seg;
    return p;
}
int urma_unimport_seg(urma_target_seg_t* p) {
    if (state.consume(Failure::kUnimportSegment)) return EBUSY;
    return drop(p);
}

int urma_post_jetty_send_wr(urma_jetty_t* q, urma_jfs_wr_t* wr,
                            urma_jfs_wr_t** bad) {
    std::lock_guard guard(provider_lock);
    state.calls.push_back({railId(q->urma_ctx),
                           wr->user_ctx,
                           *wr,
                           {},
                           false,
                           false,
                           q,
                           state.send_cq.at(q)});
    // Simulate a contradictory CQE already visible when the provider
    // returns a rejected WR. The caller must not replay this write.
    if (state.reject && std::exchange(state.complete_before_reject, false))
        state.finish(state.calls.size() - 1);
    int rc = submit(wr, bad);
    if (!rc && state.loopback &&
        (wr->opcode == URMA_OPC_READ || wr->opcode == URMA_OPC_WRITE)) {
        const size_t index = state.calls.size() - 1;
        fake::LoopbackReply reply;
        if (state.on_loopback)
            reply = state.on_loopback(state.calls.back(), index);
        if (reply.reject) {
            *bad = wr;
            return reply.reject;
        }
        if (reply.status != URMA_CR_SUCCESS) {
            state.finish(index, 0, reply.status);
            return 0;
        }
        const auto& src = *wr->rw.src.sge;
        const auto& dst = *wr->rw.dst.sge;
        std::memmove(reinterpret_cast<void*>(dst.addr),
                     reinterpret_cast<const void*>(src.addr), src.len);
        state.lengths.push_back(src.len);
        if (!reply.withhold) state.finish(index, src.len);
    }
    return rc;
}
int urma_post_jetty_recv_wr(urma_jetty_t* q, urma_jfr_wr_t* wr,
                            urma_jfr_wr_t** bad) {
    std::lock_guard guard(provider_lock);
    state.calls.push_back({railId(q->urma_ctx),
                           wr->user_ctx,
                           {},
                           *wr,
                           true,
                           false,
                           q,
                           state.send_cq.at(q)});
    return submit(wr, bad);
}
int urma_post_jfr_wr(urma_jfr_t* q, urma_jfr_wr_t* wr, urma_jfr_wr_t** bad) {
    state.calls.push_back({railId(q->urma_ctx),
                           wr->user_ctx,
                           {},
                           *wr,
                           true,
                           true,
                           nullptr,
                           state.recv_cq.at(q)});
    return submit(wr, bad);
}
int urma_poll_jfc(urma_jfc_t* jfc, int count, urma_cr_t* cr) {
    std::lock_guard guard(provider_lock);
    if (state.poll_error) return std::exchange(state.poll_error, 0);
    auto& cq = state.cq[jfc];
    int n = 0;
    while (n < count && !cq.empty()) {
        cr[n++] = cq.front();
        cq.pop_front();
    }
    return n;
}
}
