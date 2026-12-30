// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cerrno>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <vector>

#include <urma_api.h>
#include "ub_reliability/pooled_host_api.h"

namespace mooncake::ub_reliability {

// One verified physical rail per entry. The context is pinned until close
// succeeds. Routed imports can map multiple peer descriptors to each rail.
struct Rail {
    PathId id{};
    std::shared_ptr<urma_context_t> context;
    urma_jfc_cfg_t jfc{};
    urma_jfr_cfg_t jfr{};
    urma_jetty_cfg_t jetty{};
    // Lower ranks are preferred at bootstrap and during failover.
    size_t topology_rank{};
    bool probe_enabled{true};
    uint32_t device_group{};  // EIDs sharing one native Jetty budget.
    std::optional<uint8_t> probe_priority;
    uint32_t probe_queue_depth{};  // Optional provider-specific JFC/JFS limit.
};

struct Options {
    uint32_t logical_id{1};
    // Per rail, in addition to the stable advertised Jetty for ordered I/O.
    uint16_t send_jettys_per_rail{6};
    std::chrono::milliseconds send_timeout{0};
    std::chrono::milliseconds probe_interval{1000};
    // Optional host probe, called only on verification/recovery. Return the
    // native probe CQE, never a business CQE or a boolean health snapshot.
    std::function<urma_cr_status_t(PathId)> probe;
    // True ONLY after provider proof that no DMA or CQE can follow on either
    // queue. A timer or a successful modify-to-error is not such proof.
    std::function<bool(PathId, urma_jetty_t*, urma_jfr_t*, urma_jfc_t*)>
        drained;
    // Publish a dedicated remote-write probe area. TENT selects this using
    // transports/ub/probe/enabled. Native callers exchange probeSegments() in
    // the same rail order as jettyIds().
    bool native_probe{false};
    std::chrono::milliseconds probe_timeout{1000};
    std::chrono::milliseconds probe_backoff_max{30000};
    uint32_t probe_retire_interval{8};  // Repeated local access failures.
    // For independent, signalled reads and writes with unique cookies.
    // TENT matches tokens individually. Native callers retain FIFO by default.
    bool unordered_pool_completions{false};
    // Probe-only RM sends directly through each rail's advertised Jetty.
    bool pool_enabled{true};
    std::chrono::milliseconds refill_interval{50};
    bool require_same_eid_scope{true};
    bool native_descriptors{};
    bool require_peer_ports{};
    // Match two trailing hex digits of the third EID group, or one if false.
    bool only_parallel{true};
    uint32_t peer_budget{4}, post_rejection_cap{8};
    bool background_maintenance{};
    bool claim{true};
    uint32_t jfc_reserve{};
    uint32_t probe_depth{8};
    uint32_t source_page_size{};
    uint32_t refill_extra{}, replacement_reserve{}, drain_batch{64};
    std::chrono::milliseconds refill_backoff_max{1000}, stop_timeout{0};
    uint32_t quarantine_budget{64}, tombstone_budget{1024};
    uint32_t max_inflight_per_port{1};
    // Zero disables parameter-error invalidation for undeclared paths.
    uint32_t param_error_invalidate_threshold{};
    // Optional event sink. Called under the device lock, never re-enter.
    void (*fault_log)(const char*) noexcept {};
    // Per-second routed READ/WRITE statistics. Called outside the device
    // lock by background maintenance and on close. Do not re-enter.
    void (*path_stats_log)(const char*) noexcept {};
};

enum class PathState {
    kReady,
    kFaulted,
    kDraining,
    kRetired,
    kAwaitingPeer,
    kMissing
};

// Optional provider extension bytes follow the ABI header. Keep the full
// allocation alive through import, including re-import by a probe.
using Descriptor = std::vector<uint8_t>;

struct PathVersion {
    uint64_t topology_epoch{1};
    uint64_t target_epoch{1};
};

// Bounded trace of successful one-sided transfers. Timestamps include
// provider and polling time, measured on the same host steady clock.
struct PathTiming {
    uint64_t cookie, bytes;
    int64_t post_ns, settle_ns;
    uint32_t device_group, eid_index;
    urma_eid_t local, remote;
    bool read;
};

struct PathSnapshot {
    PathId local{};
    uint64_t peer_incarnation{};
    urma_jetty_id_t remote{};
    PathVersion version{};
    PathState state{};
    uint64_t path_wrs{}, path_bytes{}, target_wrs{}, target_bytes{};
};

struct Peer {
    urma_rjetty_t jetty{};
    urma_token_t token{};
    urma_seg_t probe_segment{};
    Descriptor jetty_context{}, probe_context{};
    uint64_t incarnation{};
    PathVersion version{};
    urma_rjetty_t* nativeJetty() {
        return jetty_context.empty()
                   ? &jetty
                   : reinterpret_cast<urma_rjetty_t*>(jetty_context.data());
    }
    urma_seg_t* nativeArea() {
        return probe_context.empty()
                   ? &probe_segment
                   : reinterpret_cast<urma_seg_t*>(probe_context.data());
    }
};

struct RemoteSegment {
    urma_seg_t segment{};
    urma_token_t token{};
    urma_import_seg_flag_t flag{};
    uint64_t address{};
    Descriptor context{};
    uint64_t incarnation{};
};

// One ordered logical RM Jetty, shared receive queue and completion queue.
// Use one instance per independent socket/qpair. The host owns bootstrap and
// buffers. Methods are serialized. Do not destroy before close() succeeds.
class Device final {
   public:
    // A failed install may still own provider resources. A supplied rollback
    // handle lets the host retry close() after a transient provider failure.
    static std::unique_ptr<Device> create(
        std::vector<Rail> rails, Options options = {},
        std::unique_ptr<Device>* rollback = nullptr);
    ~Device();
    Device(const Device&) = delete;
    Device& operator=(const Device&) = delete;

    std::vector<urma_jetty_id_t> jettyIds() const;
    std::vector<urma_seg_t> probeSegments() const;
    // Empty local_indices retains the original one-to-one ordered API.
    // Routed imports carry one local lane index per legal remote descriptor.
    urma_target_jetty_t* importJetty(std::vector<Peer> peers,
                                     std::vector<size_t> local_indices = {});
    // Add one independently resolved physical path to a pooled RM binding.
    // The caller keeps ownership of every earlier path on failure.
    int bindPath(urma_target_jetty_t*& target, size_t lane, Peer peer);
    std::vector<Descriptor> exportJettys() const;
    std::vector<Descriptor> exportJettys(std::vector<uint64_t>& epochs) const;
    std::vector<PathSnapshot> pathRegistrySnapshot() const;
    std::vector<Descriptor> exportSegments(urma_target_seg_t* local) const;
    int unimportJetty(urma_target_jetty_t* target);
    urma_target_seg_t* registerSegment(std::vector<urma_seg_cfg_t> configs);
    std::vector<urma_seg_t> descriptors(urma_target_seg_t* local) const;
    urma_target_seg_t* importSegment(std::vector<RemoteSegment> remote,
                                     std::vector<size_t> local_indices = {});
    // Pooled READ/WRITE only. The physical segment is imported once the
    // endpoint resolver has selected a ready local lane and remote EID.
    urma_target_seg_t* preparePooledSegment(std::vector<RemoteSegment> remote,
                                            std::vector<size_t> local_indices);
    int releaseSegment(urma_target_seg_t* segment);

    // bad_wr points into the caller's chain. Only the prefix before it was
    // consumed. Ambiguous posts are owned by the device until settled.
    int postJettySendWr(urma_jfs_wr_t* wr, urma_jfs_wr_t** bad_wr);
    int postJettySendWr(urma_jfs_wr_t* wr, urma_jfs_wr_t** bad_wr,
                        const std::vector<uint8_t>& ranks);
    // Absolute steady-clock nanoseconds, zero disables the deadline.
    int postJettySendWr(urma_jfs_wr_t* wr, urma_jfs_wr_t** bad_wr,
                        const std::vector<uint8_t>& ranks,
                        uint64_t deadline_ns);
    int postJettyRecvWr(urma_jfr_wr_t* wr, urma_jfr_wr_t** bad_wr);
    int postJfrWr(urma_jfr_wr_t* wr, urma_jfr_wr_t** bad_wr);
    // A fence can end ownership without proving whether a WRITE executed.
    int pollJfc(int count, urma_cr_t* records, bool* unknown = nullptr);

    void capturePathTimings(size_t limit);
    std::vector<PathTiming> takePathTimings();

    PathId activePath() const;
    PathState pathState(PathId id) const;
    // Peer-scoped availability is independent of local queue health.
    PathState pathState(PathId id, urma_target_jetty_t* target) const;
    int reportFault(PathId id);
    // Explicit local availability notifications are distinct from remote
    // path probes. A drained or retired queue requires rebuild/activation.
    int reportRecovery(PathId id);
    // Once drained, release old target handles, rebuild the local queues,
    // exchange jettyIds again and import fresh peer descriptors before
    // activate.
    int rebuildPath(PathId id);
    // Zero while draining or if no path can be proposed. Exchange the
    // module's proposal with the peer before moving an ordered connection.
    PathId proposedPath() const;
    // Confirm the agreed proposal after both sides quiesce the old epoch.
    // Any other healthy ID is rejected with ESTALE. Repost receives once.
    int activate(PathId id, uint64_t peer_epoch);
    void beginStop();
    // EBUSY while completions remain. Continue polling, then retry close.
    int close();

   private:
    struct Impl;
    explicit Device(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake::ub_reliability
