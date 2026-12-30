// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "adapter.h"
#include "mooncake_logging.h"
#include "peer_control.h"
#include "tent/transport/ub/params.h"
#include "tent/transport/ub/slice.h"

#include <glog/logging.h>
#include <array>
#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <cstring>
#include <random>
#include <set>
#include <deque>
#include <mutex>
#include <thread>
#include <unordered_map>

namespace mooncake::ub_reliability {
namespace {
namespace ub = tent::ub;
using tent::Status;
using Clock = std::chrono::steady_clock;

Status invalid() {
    return Status::InvalidArgument("Invalid reliable UB handle or descriptor");
}
Status busy() { return Status::RdmaError("Reliable UB resource is busy"); }

// The wire carries complete variable-size provider contexts. Path numbers
// are local to the publishing process, never indices into the receiver.
constexpr uint32_t kJetty = 0x55424a03;
// Keep the original encoding for the initial publication (1, 1).
// A reopened context or a rebuilt receive Jetty needs explicit epochs.
constexpr uint32_t kVersionedJetty = 0x55424a04;
constexpr uint32_t kSegment = 0x55425302;
constexpr size_t kMaxContext = 1u << 20;
struct Published {
    PathVersion version{};
    Descriptor native;
    Descriptor area;
    urma_eid_t eid{};
};
uint64_t nextIncarnation() {
    static std::atomic<uint64_t> seed{uint64_t(std::random_device{}()) << 32 |
                                      std::random_device{}()};
    return ++seed;
}

std::string encode(uint32_t kind, uint64_t incarnation,
                   const std::vector<Descriptor>& descriptors,
                   const std::vector<Descriptor>& areas = {},
                   uint64_t topology = 1,
                   const std::vector<uint64_t>& epochs = {}) {
    if (!epochs.empty() && epochs.size() != descriptors.size()) return {};
    const bool versioned =
        kind == kJetty &&
        (topology != 1 || std::any_of(epochs.begin(), epochs.end(),
                                      [](uint64_t v) { return v != 1; }));
    if (versioned && epochs.empty()) return {};
    if (descriptors.empty() ||
        (!areas.empty() && descriptors.size() != areas.size()))
        return {};
    std::string hex;
    auto append = [&](const void* data, size_t n) {
        constexpr char digits[] = "0123456789abcdef";
        auto* bytes = static_cast<const uint8_t*>(data);
        for (size_t i = 0; i < n; ++i) {
            hex.push_back(digits[bytes[i] >> 4]);
            hex.push_back(digits[bytes[i] & 15]);
        }
    };
    auto put = [&](auto value) { append(&value, sizeof(value)); };
    put(versioned ? kVersionedJetty : kind);
    put(uint64_t{URMA_API_VERSION});
    put(incarnation);
    if (versioned) put(topology);
    put(uint32_t(descriptors.size()));
    for (size_t i = 0; i < descriptors.size(); ++i) {
        if (versioned) put(epochs[i]);
        auto& desc = descriptors[i];
        put(uint32_t(desc.size()));
        append(desc.data(), desc.size());
        put(uint32_t(areas.empty() ? 0 : areas[i].size()));
        if (!areas.empty()) append(areas[i].data(), areas[i].size());
    }
    return hex;
}

bool decode(const std::string& hex, uint32_t kind, uint64_t& incarnation,
            std::vector<Published>& values) {
    size_t pos = 0;
    auto digit = [](char c) -> int {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        return -1;
    };
    auto read = [&](void* dst, size_t n) {
        if (n > (hex.size() - pos) / 2) return false;
        for (size_t i = 0; i < n; ++i) {
            int hi = digit(hex[pos++]), lo = digit(hex[pos++]);
            if (hi < 0 || lo < 0) return false;
            static_cast<uint8_t*>(dst)[i] = uint8_t((hi << 4) | lo);
        }
        return true;
    };
    auto get = [&](auto& v) { return read(&v, sizeof(v)); };
    uint32_t tag, count;
    uint64_t api;
    if (!get(tag)) return false;
    const bool versioned = kind == kJetty && tag == kVersionedJetty;
    uint64_t topology = 1;
    if ((tag != kind && !versioned) || !get(api) || api != URMA_API_VERSION ||
        !get(incarnation) || !incarnation ||
        (versioned && (!get(topology) || !topology)) || !get(count) || !count ||
        count > (hex.size() - pos) / (2 * sizeof(uint32_t) * 2))
        return false;
    auto blob = [&](Descriptor& out, size_t min) {
        uint32_t size;
        if (!get(size) || size < min || size > kMaxContext ||
            size > (hex.size() - pos) / 2)
            return false;
        out.resize(size);
        return read(out.data(), size);
    };
    for (uint32_t i = 0; i < count; ++i) {
        Published v;
        v.version.topology_epoch = topology;
        if (versioned &&
            (!get(v.version.target_epoch) || !v.version.target_epoch))
            return false;
        if (!blob(v.native, kind == kJetty ? sizeof(urma_rjetty_t)
                                           : sizeof(urma_seg_t)) ||
            !blob(v.area, 0))
            return false;
        if (kind == kJetty) {
            urma_rjetty_t j;
            std::memcpy(&j, v.native.data(), sizeof(j));
            if (!j.jetty_id.id || j.type != URMA_JETTY ||
                j.trans_mode != URMA_TM_RM)
                return false;
            v.eid = j.jetty_id.eid;
            if (!v.area.empty()) {
                if (v.area.size() < sizeof(urma_seg_t)) return false;
                urma_seg_t area;
                std::memcpy(&area, v.area.data(), sizeof(area));
                if (std::memcmp(&v.eid, &area.ubva.eid, sizeof(v.eid)))
                    return false;
            }
        } else {
            urma_seg_t segment;
            std::memcpy(&segment, v.native.data(), sizeof(segment));
            if (!v.area.empty() || !segment.len ||
                segment.len > UINT64_MAX - segment.ubva.va)
                return false;
            v.eid = segment.ubva.eid;
        }
        values.push_back(std::move(v));
    }
    return pos == hex.size();
}

std::string eidText(const urma_eid_t& eid) {
    constexpr char hex[] = "0123456789abcdef";
    std::string text;
    for (size_t k = 0; k < sizeof(eid.raw); ++k) {
        if (k && !(k % 2)) text.push_back(':');
        text.push_back(hex[eid.raw[k] >> 4]);
        text.push_back(hex[eid.raw[k] & 15]);
    }
    return text;
}

struct Context final : ub::Context {
    ub::DeviceInfo info;
    std::unique_ptr<Device> device;
    bool valid() const noexcept override { return device != nullptr; }
    const ub::DeviceInfo& deviceInfo() const noexcept override { return info; }
    int asyncFd() const noexcept override { return -1; }
};

struct Queue final : ub::Jfc {
    std::shared_ptr<Context> owner;
    std::deque<ub::Completion> ready;
    bool valid() const noexcept override { return owner != nullptr; }
    int eventFd() const noexcept override { return -1; }
};

struct Jetty final : ub::PooledJetty {
    std::shared_ptr<Queue> queue;
    uint32_t number{};
    struct Binding {
        urma_target_jetty_t* target{};
        std::string publication;
        std::set<std::pair<size_t, size_t>> bound;
        Paths paths;
    };
    std::shared_ptr<Binding> binding;
    size_t pending{}, depth{};
    Paths boundRmPaths() const override {
        return binding ? binding->paths : Paths{};
    }
    bool stopped{};
    bool valid() const noexcept override { return queue != nullptr; }
    uint32_t id() const noexcept override { return number; }
    uint32_t uasid() const noexcept override { return 0; }
};

template <class Base>
struct Segment final : Base {
    std::shared_ptr<Context> owner;
    urma_target_seg_t* handle{};
    ub::SegmentDescriptor desc;
    bool valid() const noexcept override { return handle != nullptr; }
    uint64_t address() const noexcept override { return handle->seg.ubva.va; }
    uint64_t length() const noexcept override { return handle->seg.len; }
    const ub::SegmentDescriptor& descriptor() const noexcept override {
        return desc;
    }
};

uint32_t accessMask(uint32_t access) {
    if (access == ub::SEGMENT_ACCESS_LOCAL_ONLY) return URMA_ACCESS_LOCAL_ONLY;
    if (access & ~(ub::SEGMENT_ACCESS_READ | ub::SEGMENT_ACCESS_WRITE |
                   ub::SEGMENT_ACCESS_ATOMIC))
        return 0;
    uint32_t mask = 0;
    if (access & ub::SEGMENT_ACCESS_READ) mask |= URMA_ACCESS_READ;
    if (access & ub::SEGMENT_ACCESS_WRITE) mask |= URMA_ACCESS_WRITE;
    if (access & ub::SEGMENT_ACCESS_ATOMIC) mask |= URMA_ACCESS_ATOMIC;
    return mask;
}

ub::CompletionCategory classify(urma_cr_status_t status) {
    using C = ub::CompletionCategory;
    switch (status) {
        case URMA_CR_SUCCESS:
            return C::SUCCESS;
        case URMA_CR_ACK_TIMEOUT_ERR:
            return C::TIMEOUT;
        // A link-down can surface as local access error. Preserve native
        // status 4 while allowing TENT to use its bounded retry policy.
        case URMA_CR_LOC_ACCESS_ERR:
            return C::REMOTE_PATH_ERROR;
        case URMA_CR_LOC_DATA_POISON:
        case URMA_CR_LOC_LEN_ERR:
            return C::MEMORY_ERROR;
        case URMA_CR_REM_RESP_LEN_ERR:
        case URMA_CR_REM_UNSUPPORTED_REQ_ERR:
        case URMA_CR_REM_OPERATION_ERR:
        case URMA_CR_REM_ACCESS_ABORT_ERR:
        case URMA_CR_RNR_RETRY_CNT_EXC_ERR:
        case URMA_CR_REM_DATA_POISON:
            return C::REMOTE_PATH_ERROR;
        // The device isolates the failed physical rail. Do not mark the
        // entire logical NIC down in TENT on one rail's failure.
        case URMA_CR_LOC_OPERATION_ERR:
        case URMA_CR_WR_FLUSH_ERR:
            return C::ENDPOINT_ERROR;
        default:
            return C::UNKNOWN_ERROR;
    }
}

class Adapter final : public ub::UrmaAdapter {
    ub::DeviceInfo info_;
    std::vector<Rail> rails_;
    Options options_;
    std::vector<std::vector<std::string>> adjacent_;

    std::vector<ub::InstallPlan::PeerGraph> graphs_;
    const uint64_t incarnation_ = nextIncarnation();
    uint64_t topology_epoch_{};
    // A reopened context can reuse native Jetty IDs and resets its local
    // rail counters. Never reuse a target epoch published by this adapter.
    uint64_t target_epoch_base_{}, last_target_epoch_{};

    // Visit the diagonal first, then rotate through all remaining pairs.
    // Use the same predicate for target and memory imports.
    template <class Add>
    bool pair(const std::vector<Published>& remote, Add add) const {
        const auto* edges = &adjacent_;
        if (!graphs_.empty()) {
            const ub::InstallPlan::PeerGraph* matched = nullptr;
            for (const auto& graph : graphs_) {
                const auto hits = std::count_if(
                    graph.eids.begin(), graph.eids.end(), [&](const auto& eid) {
                        return std::any_of(remote.begin(), remote.end(),
                                           [&](const auto& v) {
                                               return eid == eidText(v.eid);
                                           });
                    });
                if (!hits) continue;
                if (options_.require_peer_ports &&
                    size_t(hits) < graph.eids.size())
                    LOG(WARNING)
                        << "UB peer omitted " << (graph.eids.size() - hits)
                        << " declared ports";
                if (matched) return false;
                matched = &graph;
            }
            if (!matched) return false;
            edges = &matched->edges;
        }
        if (!edges->empty() && edges->size() != rails_.size()) return false;
        bool any = false;
        for (size_t j = 0; j < remote.size(); ++j) {
            for (size_t i = 0; i < rails_.size(); ++i) {
                const auto& r = remote[(i + j) % remote.size()];
                const auto& l = rails_[i].context->eid;
                if (!edges->empty()) {
                    const auto& allowed = edges->at(i);
                    if (std::find(allowed.begin(), allowed.end(),
                                  eidText(r.eid)) == allowed.end())
                        continue;
                } else if (options_.require_same_eid_scope) {
                    auto known = [](const auto& eid) {
                        return std::any_of(std::begin(eid.raw),
                                           std::end(eid.raw),
                                           [](auto b) { return b != 0; });
                    };
                    const uint8_t mask = options_.only_parallel ? 0xff : 0x0f;
                    if (known(l) && known(r.eid) &&
                        (std::memcmp(l.raw, r.eid.raw, 4) ||
                         (l.raw[5] & mask) != (r.eid.raw[5] & mask)))
                        continue;
                    // Without an EID key preserve the ordered native mapping.
                    if (!known(l) && !known(r.eid) && (j || i >= remote.size()))
                        continue;
                }
                add(i, r);
                any = true;
            }
        }
        return any;
    }
    std::shared_ptr<Context> context_;
    // Serialize changes to logical Jetty membership separately from data
    // submission. Acquire this before mutex_ when both are needed.
    std::mutex binding_mutex_;
    std::mutex mutex_;
    uint32_t next_id_{};
    std::unordered_map<uint64_t, std::shared_ptr<Jetty>> pending_;
    // Only already formed WRs that could not acquire physical credits.
    // The logical Jetty depth bounds this queue. No accepted WR is retried.
    std::deque<ub::WorkRequest> waiting_;

    std::shared_ptr<Jetty> lookup(const ub::JettyPtr& ptr) const {
        auto j = std::dynamic_pointer_cast<Jetty>(ptr);
        return j && j->queue && j->queue->owner == context_ ? j : nullptr;
    }

   public:
    Adapter(ub::DeviceInfo info, std::vector<Rail> rails, Options options,
            std::vector<std::vector<std::string>> adjacent,
            std::vector<tent::ub::InstallPlan::PeerGraph> graphs)
        : info_(std::move(info)),
          rails_(std::move(rails)),
          options_(std::move(options)),
          adjacent_(std::move(adjacent)),
          graphs_(std::move(graphs)) {}

    bool available() const noexcept override {
        return !rails_.empty() && info_.active &&
               !info_.topology_name.empty() && !info_.eid.empty();
    }
    uint32_t nativeApiVersion() const noexcept override {
        return static_cast<uint32_t>(URMA_API_VERSION);
    }
    size_t nativeSegmentDescriptorSize() const noexcept override {
        return sizeof(urma_seg_t);
    }
    Status initialize() override {
        return available() ? Status::OK() : invalid();
    }
    Status shutdown() override { return context_ ? busy() : Status::OK(); }
    Status discoverDevices(std::vector<ub::DeviceInfo>& out) override {
        out = {info_};
        return Status::OK();
    }
    Status openContext(const ub::DeviceInfo& info,
                       const ub::BondingOptions& opts,
                       ub::ContextPtr& out) override {
        if (context_ || info.topology_name != info_.topology_name ||
            opts.transport_mode != ub::TransportMode::kRm)
            return invalid();
        auto ctx = std::make_shared<Context>();
        ctx->info = info_;
        if (options_.probe) options_.native_probe = false;
        const char* fault_diag = std::getenv("MC_UB_RM_FAULT_DIAG");
        const auto log_event = [](const char* event) noexcept {
            try {
                MC_LOG(INFO) << event;
            } catch (...) {
                // A diagnostic failure must not affect native ownership.
            }
        };
        if (!options_.fault_log && fault_diag && !std::strcmp(fault_diag, "1"))
            options_.fault_log = log_event;
        const char* path_stats = std::getenv("MC_UB_RM_PATH_STATS");
        if (!options_.path_stats_log && path_stats &&
            !std::strcmp(path_stats, "1"))
            options_.path_stats_log = log_event;
        options_.unordered_pool_completions = true;
        // The physical timeout starts on post. The request deadline also
        // covers waiting for a connection or a free send slot.
        if (!options_.send_timeout.count())
            options_.send_timeout =
                std::chrono::milliseconds(ub::UbParams{}.slice_timeout_ms);
        std::unique_ptr<Device> rollback;
        ctx->device = Device::create(rails_, options_, &rollback);
        if (!ctx->device) {
            if (rollback) {
                ctx->device = std::move(rollback);
                out = context_ = ctx;
            }
            return Status::RdmaError("Cannot create RM device");
        }
        const char* diag = std::getenv("MC_UB_RM_PATH_DIAG");
        if (options_.pool_enabled && diag && !std::strcmp(diag, "1"))
            ctx->device->capturePathTimings(2048);
        ++topology_epoch_;
        target_epoch_base_ = last_target_epoch_;
        out = context_ = std::move(ctx);
        return Status::OK();
    }
    Status closeContext(ub::ContextPtr& ctx) override {
        if (!context_ || ctx != context_) return invalid();
        if (context_.use_count() > 2 || !pending_.empty()) return busy();
        const auto deadline = Clock::now() + options_.stop_timeout;
        while (context_->device->close()) {
            if (Clock::now() >= deadline) return busy();
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        // Defer formatting and logging until the device is drained.
        for (const auto& t : context_->device->takePathTimings()) {
            LOG(INFO) << "ub_rm_path token=" << t.cookie
                      << " op=" << (t.read ? "read" : "write")
                      << " bytes=" << t.bytes
                      << " device_group=" << t.device_group
                      << " eid_index=" << t.eid_index
                      << " local_eid=" << eidText(t.local)
                      << " remote_eid=" << eidText(t.remote)
                      << " post_ns=" << t.post_ns
                      << " settle_ns=" << t.settle_ns;
        }
        context_->device.reset();
        context_.reset();
        ctx.reset();
        return Status::OK();
    }
    Status createJfc(const ub::ContextPtr& ctx, const ub::JfcOptions& opts,
                     ub::JfcPtr& out) override {
        if (!context_ || ctx != context_ || opts.enable_completion_events)
            return invalid();
        auto q = std::make_shared<Queue>();
        q->owner = context_;
        out = std::move(q);
        return Status::OK();
    }
    Status deleteJfc(ub::JfcPtr& ptr) override {
        auto q = std::dynamic_pointer_cast<Queue>(ptr);
        if (!q || q->owner != context_) return invalid();
        if (!q->ready.empty() || q.use_count() > 2) return busy();
        q->owner.reset();
        ptr.reset();
        return Status::OK();
    }
    Status registerLocalSegment(const ub::ContextPtr& ctx, uint64_t addr,
                                size_t length, const ub::SegmentOptions& opts,
                                ub::LocalSegmentPtr& out) override {
        if (!context_ || ctx != context_ || !addr || !length ||
            length > UINT64_MAX - addr || !accessMask(opts.access))
            return invalid();
        urma_seg_cfg_t cfg{};
        cfg.va = addr;
        cfg.len = length;
        cfg.token_value.token = opts.token;
        cfg.flag.bs.token_policy = URMA_TOKEN_NONE;
        cfg.flag.bs.access = accessMask(opts.access);
        cfg.flag.bs.cacheable =
            opts.cacheable ? URMA_CACHEABLE : URMA_NON_CACHEABLE;
        auto seg = std::make_shared<Segment<ub::LocalSegment>>();
        seg->owner = context_;
        seg->handle = context_->device->registerSegment(
            std::vector<urma_seg_cfg_t>(rails_.size(), cfg));
        if (!seg->handle) return Status::RdmaError("RM registration failed");
        seg->desc.urma_api_version = nativeApiVersion();
        seg->desc.urma_abi_size = nativeSegmentDescriptorSize();
        seg->desc.hex = encode(kSegment, incarnation_,
                               context_->device->exportSegments(seg->handle));
        if (seg->desc.hex.empty()) {
            out = std::move(seg);
            return Status::RdmaError("urma_get_seg_ctx failed for RM segment");
        }
        out = std::move(seg);
        return Status::OK();
    }
    Status importRemoteSegment(const ub::ContextPtr& ctx,
                               const ub::SegmentDescriptor& desc,
                               const ub::SegmentOptions& opts,
                               ub::RemoteSegmentPtr& out) override {
        std::vector<Published> values;
        uint64_t epoch;
        if (!context_ || ctx != context_ || !accessMask(opts.access) ||
            opts.access == ub::SEGMENT_ACCESS_LOCAL_ONLY ||
            desc.schema_version != ub::SegmentDescriptor::kSchemaVersion ||
            desc.urma_api_version != nativeApiVersion() ||
            desc.urma_abi_size != nativeSegmentDescriptorSize() ||
            !decode(desc.hex, kSegment, epoch, values))
            return invalid();
        std::vector<size_t> lanes;
        std::vector<RemoteSegment> remote;
        if (!pair(values, [&](size_t i, const Published& v) {
                RemoteSegment r{};
                std::memcpy(&r.segment, v.native.data(), sizeof(r.segment));
                r.context = v.native;
                r.incarnation = epoch;
                r.token.token = opts.token;
                r.flag.bs.access = accessMask(opts.access);
                r.flag.bs.cacheable =
                    opts.cacheable ? URMA_CACHEABLE : URMA_NON_CACHEABLE;
                r.flag.bs.mapping = URMA_SEG_NOMAP;
                lanes.push_back(i);
                remote.push_back(std::move(r));
            }))
            return Status::InvalidArgument(
                "No legal remote segment in UB EID scope or adjacency");
        auto seg = std::make_shared<Segment<ub::RemoteSegment>>();
        seg->owner = context_;
        seg->desc = desc;
        seg->handle = options_.pool_enabled
                          ? context_->device->preparePooledSegment(
                                std::move(remote), std::move(lanes))
                          : context_->device->importSegment(std::move(remote),
                                                            std::move(lanes));
        if (!seg->handle) return Status::RdmaError("RM import failed");
        out = std::move(seg);
        return Status::OK();
    }
    template <class Base>
    Status release(std::shared_ptr<Base>& ptr) {
        std::lock_guard lock(mutex_);
        auto s = std::dynamic_pointer_cast<Segment<Base>>(ptr);
        if (!s || !s->handle || s->owner != context_) return invalid();
        for (const auto& w : waiting_)
            if (w.local_segment.get() ==
                    static_cast<ub::OpaqueHandle*>(s.get()) ||
                w.remote_segment.get() ==
                    static_cast<ub::OpaqueHandle*>(s.get()))
                return busy();
        if (context_->device->releaseSegment(s->handle)) return busy();
        s->handle = nullptr;
        s->owner.reset();
        ptr.reset();
        return Status::OK();
    }
    Status unregisterLocalSegment(ub::LocalSegmentPtr& ptr) override {
        return release(ptr);
    }
    Status unimportRemoteSegment(ub::RemoteSegmentPtr& ptr) override {
        return release(ptr);
    }
    Status createJetty(const ub::ContextPtr& ctx, const ub::JfcPtr& ptr,
                       const ub::JettyOptions& opts,
                       ub::JettyPtr& out) override {
        std::lock_guard lock(mutex_);
        auto q = std::dynamic_pointer_cast<Queue>(ptr);
        if (!context_ || ctx != context_ || !q || q->owner != context_ ||
            next_id_ == UINT32_MAX)
            return invalid();
        auto j = std::make_shared<Jetty>();
        j->queue = std::move(q);
        j->number = ++next_id_;
        j->depth = opts.depth;
        out = std::move(j);
        return Status::OK();
    }
    Status exportJettyContext(const ub::JettyPtr& ptr,
                              std::string& out) override {
        std::lock_guard lock(mutex_);
        if (!lookup(ptr)) return invalid();
        std::vector<uint64_t> epochs;
        auto ids = context_->device->exportJettys(epochs);
        std::vector<Descriptor> areas;
        if (options_.native_probe)
            areas = context_->device->exportSegments(nullptr);
        if (ids.size() != rails_.size() ||
            (options_.native_probe && areas.size() != ids.size()))
            return Status::RdmaError("Cannot export RM Jetty or probe area");
        if (options_.pool_enabled) {
            for (auto& epoch : epochs) {
                if (epoch > UINT64_MAX - target_epoch_base_) return invalid();
                epoch += target_epoch_base_;
                last_target_epoch_ = std::max(last_target_epoch_, epoch);
            }
        }
        out = options_.pool_enabled ? encode(kJetty, incarnation_, ids, areas,
                                             topology_epoch_, epochs)
                                    : encode(kJetty, incarnation_, ids, areas);
        return out.empty() ? invalid() : Status::OK();
    }
    Status bindJetty(const ub::JettyPtr& ptr,
                     const ub::RemoteJettyInfo& remote) override {
        return bindPaths(ptr, remote, false);
    }
    Status refreshJetty(const ub::JettyPtr& ptr,
                        const ub::RemoteJettyInfo& remote) override {
        if (!options_.pool_enabled) return Status::OK();
        return bindPaths(ptr, remote, true);
    }

    Status bindPaths(const ub::JettyPtr& ptr, const ub::RemoteJettyInfo& remote,
                     bool refresh) {
        std::lock_guard control(binding_mutex_);
        std::unique_lock lock(mutex_);
        auto j = lookup(ptr);
        std::vector<Published> ids;
        uint64_t epoch;
        if (!j || bool(j->binding) != refresh || (refresh && j->stopped) ||
            remote.transport_mode != ub::TransportMode::kRm)
            return invalid();
        // The send members of a pooled endpoint share one published
        // receive target. Only its first reference resolves physical paths.
        if (options_.pool_enabled && remote.same_target) {
            auto first = lookup(remote.same_target);
            if (!first || !first->binding ||
                (refresh && first->binding != j->binding))
                return invalid();
            j->binding = first->binding;
            j->incomplete_paths.store(first->incomplete_paths.load());
            j->stopped = false;
            return Status::OK();
        }
        if (!decode(remote.context, kJetty, epoch, ids)) return invalid();
        auto binding =
            refresh ? j->binding : std::make_shared<Jetty::Binding>();
        if (refresh && binding->publication != remote.context)
            return Status::NeedsRefreshCache("UB peer publication changed");
        if (!refresh && options_.pool_enabled)
            binding->publication = remote.context;
        std::vector<Peer> peers;
        std::vector<size_t> lanes;
        const std::set<std::pair<std::string, std::string>> accepted(
            remote.rm_paths.begin(), remote.rm_paths.end());
        int first_error = 0;
        size_t candidates = 0;
        bool stale = false;
        if (!pair(ids, [&](size_t i, const Published& v) {
                // The requester may use only pairs accepted by the responder.
                // The remote descriptor order is stable within a generation.
                const size_t remote_index = &v - ids.data();
                ++candidates;
                const bool bound = binding->bound.count({i, remote_index});
                const auto local = eidText(rails_[i].context->eid);
                const auto peer = eidText(v.eid);
                if (!accepted.empty() && !accepted.count({peer, local})) {
                    stale |= bound;
                    return;
                }
                Peer p{};
                p.jetty_context = v.native;
                std::memcpy(&p.jetty, v.native.data(), sizeof(p.jetty));
                p.jetty.tp_type = URMA_CTP;
                std::memcpy(p.jetty_context.data(), &p.jetty, sizeof(p.jetty));
                p.incarnation = epoch;
                p.version = v.version;
                p.probe_context = v.area;
                if (!v.area.empty())
                    std::memcpy(&p.probe_segment, v.area.data(),
                                sizeof(p.probe_segment));
                p.token.token = remote.token;
                if (!options_.pool_enabled) {
                    peers.push_back(std::move(p));
                    lanes.push_back(i);
                    return;
                }
                // As in the per-NIC endpoint resolver, binding failure belongs
                // to this pair. Keep scanning even if errno is unset.
                auto* target = binding->target;
                lock.unlock();
                int rc = context_->device->bindPath(target, i, std::move(p));
                lock.lock();
                if (!rc) binding->target = target;
                if (bound) {
                    // A different endpoint may already have superseded this
                    // version. Never re-advertise its cached path as ready.
                    stale |= rc == ESTALE || rc == EEXIST;
                    return;
                }
                if (rc) {
                    if (!first_error) first_error = rc;
                    LOG_EVERY_N(WARNING, 20)
                        << "UB endpoint bind failed: local_eid=" << local
                        << " remote_eid=" << peer << " error=" << rc;
                    return;
                }
                binding->bound.emplace(i, remote_index);
                binding->paths.emplace_back(local, peer);
            }))
            return Status::InvalidArgument(
                "No legal RM target in UB EID scope or adjacency");
        if (stale) return Status::NeedsRefreshCache("UB path version retired");
        if (!options_.pool_enabled)
            binding->target = context_->device->importJetty(std::move(peers),
                                                            std::move(lanes));
        if (!binding->target)
            return Status::RdmaError("No ready RM endpoint, first error=" +
                                     std::to_string(first_error));
        j->incomplete_paths.store(options_.pool_enabled &&
                                  binding->bound.size() < candidates);
        j->binding = std::move(binding);
        j->stopped = false;
        return Status::OK();
    }
    Status unbindJetty(const ub::JettyPtr& ptr) override {
        std::lock_guard control(binding_mutex_);
        std::lock_guard lock(mutex_);
        auto j = lookup(ptr);
        if (!j) return invalid();
        if (j->pending || (j->binding && j->binding.use_count() == 1 &&
                           context_->device->unimportJetty(j->binding->target)))
            return busy();
        j->binding.reset();
        return Status::OK();
    }
    Status resetJetty(const ub::JettyPtr& ptr) override {
        return unbindJetty(ptr);
    }
    Status deleteJetty(ub::JettyPtr& ptr) override {
        std::lock_guard control(binding_mutex_);
        std::lock_guard lock(mutex_);
        auto j = lookup(ptr);
        if (!j) return invalid();
        if (j->binding || j->pending) return busy();
        j->queue.reset();
        ptr.reset();
        return Status::OK();
    }

    // TENT has already chosen offsets and a completion token. Each accepted
    // WorkRequest maps to exactly one logical WR, even on a multi-rail device.
    Status post(const ub::JettyPtr& ptr,
                const std::vector<ub::WorkRequest>& work,
                size_t& posted) override {
        posted = 0;
        std::lock_guard lock(mutex_);
        auto j = lookup(ptr);
        if (!j || !j->binding || j->stopped) return invalid();
        for (const auto& w : work) {
            auto l = std::dynamic_pointer_cast<Segment<ub::LocalSegment>>(
                w.local_segment);
            auto r = std::dynamic_pointer_cast<Segment<ub::RemoteSegment>>(
                w.remote_segment);
            if (!l || !r || l->owner != context_ || r->owner != context_ ||
                !w.length || w.length > UINT32_MAX || !w.token ||
                (w.operation != ub::Operation::READ &&
                 w.operation != ub::Operation::WRITE))
                return invalid();
            if (j->pending >= j->depth)
                return w.defer_on_pressure
                           ? Status::TooManyRequests("UB Jetty at capacity")
                           : busy();
            if (!pending_.emplace(w.token, j).second) return invalid();
            int rc = submitOne(*j, w, l->handle, r->handle);
            if (rc == ETIMEDOUT || rc == ENODATA) {
                // A failed import on the selected path terminates the slice
                // before native submission. Only ESTALE refreshes metadata.
                const auto category = rc == ENODATA
                                          ? ub::CompletionCategory::MEMORY_ERROR
                                          : ub::CompletionCategory::TIMEOUT;
                j->queue->ready.push_back(
                    {category, rc, w.token, 0, j->id(), true});
                pending_.erase(w.token);
                ++posted;
                continue;
            }
            if (rc == ESTALE || (rc == EAGAIN && w.defer_on_pressure)) {
                pending_.erase(w.token);
                return rc == ESTALE
                           ? Status::NeedsRefreshCache(
                                 "UB peer publication changed")
                           : Status::TooManyRequests("No RM credit available");
            }
            if (rc == EAGAIN) {
                try {
                    waiting_.push_back(w);
                } catch (const std::bad_alloc&) {
                    pending_.erase(w.token);
                    return busy();
                }
            } else if (rc) {
                pending_.erase(w.token);
                return Status::RdmaError("RM work request rejected");
            }
            ++j->pending;
            ++posted;
        }
        return Status::OK();
    }

    int submitOne(const Jetty& j, const ub::WorkRequest& w,
                  urma_target_seg_t* local_handle,
                  urma_target_seg_t* remote_handle) {
        if (w.deadline_ns && tent::ub::steadyNowNs() >= w.deadline_ns)
            return ETIMEDOUT;
        uint32_t length = static_cast<uint32_t>(w.length);
        urma_sge_t local{w.local_address, length, local_handle, nullptr};
        urma_sge_t remote{w.remote_address, length, remote_handle, nullptr};
        bool read = w.operation == ub::Operation::READ;
        urma_jfs_wr_t wr{}, *bad{};
        wr.opcode = read ? URMA_OPC_READ : URMA_OPC_WRITE;
        wr.rw.src = {read ? &remote : &local, 1};
        wr.rw.dst = {read ? &local : &remote, 1};
        wr.user_ctx = w.token;
        wr.flag.bs.complete_enable = 1;
        wr.tjetty = j.binding->target;
        return context_->device->postJettySendWr(&wr, &bad, w.physical_ranks,
                                                 w.deadline_ns);
    }

    // Retry only proven zero-acceptance pressure, and only once per poll.
    // A quiescing Jetty must never post work that was waiting for credit.
    void progressWaiting() {
        for (size_t i = waiting_.size(); i; --i) {
            const auto& w = waiting_.front();
            auto it = pending_.find(w.token);
            auto& j = *it->second;
            auto* local =
                static_cast<Segment<ub::LocalSegment>*>(w.local_segment.get());
            auto* remote = static_cast<Segment<ub::RemoteSegment>*>(
                w.remote_segment.get());
            const int rc = j.stopped
                               ? ECANCELED
                               : submitOne(j, w, local->handle, remote->handle);
            if (rc == EAGAIN) {
                waiting_.push_back(w);
            } else if (rc) {
                j.queue->ready.push_back(
                    {rc == ETIMEDOUT ? ub::CompletionCategory::TIMEOUT
                     : rc == ENODATA ? ub::CompletionCategory::MEMORY_ERROR
                                     : ub::CompletionCategory::ENDPOINT_ERROR,
                     rc, w.token, 0, j.id(), true});
                --j.pending;
                pending_.erase(it);
            }
            waiting_.pop_front();
        }
    }

    // A single device fans in the physical CQEs. Deliver each logical
    // completion only to the JFC associated with its originating Jetty.
    Status progress() {
        std::array<urma_cr_t, 32> records{};
        std::array<bool, 32> unknown{};
        int n = context_->device->pollJfc(records.size(), records.data(),
                                          unknown.data());
        if (n < 0) return Status::RdmaError("RM poll failed");
        for (int i = 0; i < n; ++i) {
            const auto& cr = records[i];
            auto it = pending_.find(cr.user_ctx);
            if (it == pending_.end()) continue;
            auto& j = *it->second;
            // A provider contradiction is terminal even for reads. An
            // ordinary local operation error can still use another rail.
            const auto category =
                unknown[i] && cr.status == URMA_CR_LOC_OPERATION_ERR
                    ? ub::CompletionCategory::UNKNOWN_ERROR
                    : classify(cr.status);
            j.queue->ready.push_back({category, int(cr.status), cr.user_ctx,
                                      cr.completion_len, j.id(), false,
                                      unknown[i]});
            --j.pending;
            pending_.erase(it);
        }
        progressWaiting();
        return Status::OK();
    }
    Status poll(const ub::JfcPtr& ptr, size_t limit,
                std::vector<ub::Completion>& out) override {
        std::lock_guard lock(mutex_);
        out.clear();
        auto q = std::dynamic_pointer_cast<Queue>(ptr);
        if (!context_ || !q || q->owner != context_ || !limit) return invalid();
        if (q->ready.empty()) {
            auto status = progress();
            if (!status.ok()) return status;
        }
        while (out.size() < limit && !q->ready.empty()) {
            out.push_back(q->ready.front());
            q->ready.pop_front();
        }
        return Status::OK();
    }
    Status quiesceJetty(const ub::JettyPtr& ptr, uint32_t timeout_ms,
                        std::vector<ub::Completion>& out) override {
        out.clear();
        auto deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);
        std::unique_lock control(binding_mutex_);
        std::unique_lock lock(mutex_);
        auto j = lookup(ptr);
        if (!j) return invalid();
        j->stopped = true;
        control.unlock();
        // A failed drain leaves the target and segments pinned. A timeout
        // alone is never evidence that the old DMA has finished.
        while (j->pending) {
            auto status = progress();
            if (!status.ok()) return status;
            if (!j->pending) break;
            if (Clock::now() >= deadline) return busy();
            lock.unlock();
            std::this_thread::sleep_for(std::chrono::microseconds(50));
            lock.lock();
            if (!j->queue) return invalid();
        }
        auto& ready = j->queue->ready;
        for (auto it = ready.begin(); it != ready.end();) {
            if (it->local_jetty_id == j->id()) {
                out.push_back(*it);
                it = ready.erase(it);
            } else
                ++it;
        }
        return Status::OK();
    }
};
}  // namespace

std::shared_ptr<tent::ub::UrmaAdapter> makeTentAdapter(
    tent::ub::DeviceInfo logical, std::vector<Rail> rails, Options options,
    std::vector<std::vector<std::string>> adjacent,
    std::vector<tent::ub::InstallPlan::PeerGraph> graphs) {
    return std::make_shared<Adapter>(std::move(logical), std::move(rails),
                                     std::move(options), std::move(adjacent),
                                     std::move(graphs));
}
}  // namespace mooncake::ub_reliability
