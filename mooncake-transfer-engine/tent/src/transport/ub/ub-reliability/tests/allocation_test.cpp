// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "adapter.h"
#include "fake_urma.h"
#include "install.h"
#include "node_target_quota.h"

#include <gtest/gtest.h>
#include <cerrno>
#include <memory>
#include <new>
#include <optional>

namespace {
// Only this executable wraps operator new. Fail once on the calling thread
// and let stack unwinding and the checks after each attempt allocate normally.
thread_local size_t fail_after{};
thread_local bool skip_json_storage{};

void checkAllocation(size_t bytes) {
    if (!fail_after) return;
    // JSON's noexcept destructor allocates a vector<json> for iterative
    // cleanup. Exclude all possible backing arrays during configuration tests.
    if (skip_json_storage && bytes % sizeof(nlohmann::json) == 0) return;
    if (--fail_after == 0) throw std::bad_alloc();
}
}  // namespace

extern "C" void* __real__Znwm(size_t);
extern "C" void* __real__Znam(size_t);
extern "C" void* __wrap__Znwm(size_t n) {
    checkAllocation(n);
    return __real__Znwm(n);
}
extern "C" void* __wrap__Znam(size_t n) {
    checkAllocation(n);
    return __real__Znam(n);
}

namespace mooncake::tent::ub {
namespace {
struct FailOnAllocation {
    FailOnAllocation(size_t n, bool json) {
        skip_json_storage = json;
        fail_after = n;
    }
    ~FailOnAllocation() {
        fail_after = 0;
        skip_json_storage = false;
    }
};

template <typename Operation, typename Verify>
void exerciseAllocationFailures(Operation op, Verify check, bool json = false) {
    // Stop at the first attempt with no injected failure. Cap retries in
    // case a regression keeps allocating more storage after every failure.
    for (size_t n = 1; n <= 1024; ++n) {
        SCOPED_TRACE(n);
        bool injected = false;
        try {
            FailOnAllocation scope(n, json);
            op();
            injected = fail_after == 0;
        } catch (const std::bad_alloc&) {
            injected = true;
        }
        ASSERT_NO_FATAL_FAILURE(check());
        if (!injected) {
            EXPECT_GT(n, 1u);
            return;
        }
    }
    FAIL() << "Operation did not complete without injection";
}

TEST(AllocationFailure, FailedReservationDoesNotConsumeQuota) {
    NodeTargetQuota::Registry registry;
    std::shared_ptr<NodeTargetQuota> quota;
    ASSERT_TRUE(registry.acquire(1, quota).ok());
    std::optional<TargetQuotaTicket> ticket;
    exerciseAllocationFailures([&] { ticket = quota->tryReserve(); },
                               [&] {
                                   auto snap = quota->snapshot();
                                   EXPECT_EQ(snap.total_occupied,
                                             ticket ? 1u : 0u);
                                   EXPECT_EQ(snap.leaked_tickets, 0u);
                               });
    ASSERT_TRUE(ticket);
    EXPECT_TRUE(quota->releaseUnallocated(*ticket).ok());
}

TEST(AllocationFailure, RejectedChangesKeepTheTicketActive) {
    NodeTargetQuota::Registry registry;
    std::shared_ptr<NodeTargetQuota> quota;
    ASSERT_TRUE(registry.acquire(1, quota).ok());
    auto ticket = quota->tryReserve();
    ASSERT_TRUE(ticket);
    ASSERT_TRUE(quota->transition(*ticket, TargetObjectState::kActive).ok());
    auto reject = [&](auto operation) {
        bool rejected = false;
        exerciseAllocationFailures(
            [&] { rejected = operation().IsInvalidArgument(); },
            [&] {
                EXPECT_EQ(quota->snapshot().active, 1u);
                EXPECT_EQ(ticket->state(), TargetObjectState::kActive);
                EXPECT_EQ(quota->limit(), 1u);
            });
        EXPECT_TRUE(rejected);
    };
    std::shared_ptr<NodeTargetQuota> other;
    reject([&] { return registry.acquire(2, other); });
    EXPECT_FALSE(other);
    reject([&] { return quota->validateStaticDemand(2); });
    reject([&] {
        return quota->transition(*ticket, TargetObjectState::kCreatingReserved);
    });
    reject([&] { return quota->releaseUnallocated(*ticket); });
    reject(
        [&] { return quota->releaseAfterProvenDestruction(*ticket, false); });
    reject([&] { return quota->releaseAfterProvenDestruction(*ticket, true); });
    ASSERT_TRUE(
        quota->transition(*ticket, TargetObjectState::kRetiringDeleting).ok());
    EXPECT_TRUE(quota->releaseAfterProvenDestruction(*ticket, true).ok());
}

ub_reliability::Rail physicalRail() {
    ub_reliability::Rail rail{};
    rail.id = 1;
    rail.context = std::make_shared<urma_context_t>();
    rail.context->eid_index = 1;
    rail.jfc.depth = rail.jfr.depth = rail.jetty.jfs_cfg.depth = 4;
    rail.jfr.max_sge = rail.jetty.jfs_cfg.max_sge = 1;
    rail.jfr.trans_mode = rail.jetty.jfs_cfg.trans_mode = URMA_TM_RM;
    return rail;
}

TEST(AllocationFailure, ReceiveFailureIsRetryableBeforeProviderAcceptance) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    // Keep the fake provider's call recording outside the injection window.
    fake::state.calls.reserve(1);
    auto device = ub_reliability::Device::create({physicalRail()}, {});
    ASSERT_TRUE(device);
    urma_seg_cfg_t cfg{};
    cfg.va = 4096;
    cfg.len = 128;
    auto* local = device->registerSegment({cfg});
    ASSERT_NE(local, nullptr);
    urma_sge_t buffer{4096, 32, local, nullptr};
    urma_jfr_wr_t wr{}, *bad = nullptr;
    wr.src = {&buffer, 1};
    wr.user_ctx = 123;
    int rc = -1;
    exerciseAllocationFailures([&] { rc = device->postJfrWr(&wr, &bad); },
                               [&] {
                                   if (rc) {
                                       EXPECT_TRUE(rc == ENOMEM || rc == EAGAIN)
                                           << rc;
                                       EXPECT_EQ(bad, &wr);
                                       EXPECT_TRUE(fake::state.calls.empty());
                                   }
                               });
    ASSERT_EQ(rc, 0);
    EXPECT_FALSE(bad);
    ASSERT_EQ(fake::state.calls.size(), 1u);
    fake::state.finish(0, 32);
    urma_cr_t completion{};
    EXPECT_EQ(device->pollJfc(1, &completion), 1);
    EXPECT_EQ(completion.user_ctx, wr.user_ctx);
    EXPECT_EQ(completion.status, URMA_CR_SUCCESS);
    EXPECT_EQ(device->releaseSegment(local), 0);
    EXPECT_EQ(device->close(), 0);
    EXPECT_EQ(fake::state.live, 0);
}

TEST(AllocationFailure, FailedRebindKeepsThePreviousTargetUsable) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    ub_reliability::Options options;
    options.unordered_pool_completions = true;
    options.path_stats_log = [](const char*) noexcept {};
    auto device = ub_reliability::Device::create({physicalRail()}, options);
    ASSERT_TRUE(device);
    ub_reliability::Peer first{};
    first.incarnation = 17;
    first.version = {1, 1};
    first.jetty.jetty_id.id = 7;
    first.jetty.type = URMA_JETTY;
    first.jetty.tp_type = URMA_CTP;
    first.jetty.trans_mode = URMA_TM_RM;
    urma_target_jetty_t* target = nullptr;
    ASSERT_EQ(device->bindPath(target, 0, first), 0);
    auto replacement = first;
    ++replacement.version.target_epoch;
    ++replacement.jetty.jetty_id.id;
    auto* original = target;
    bool published = false;
    exerciseAllocationFailures(
        [&] { published = device->bindPath(target, 0, replacement) == 0; },
        [&] {
            EXPECT_EQ(target, original);
            if (!published) {
                EXPECT_EQ(device->bindPath(target, 0, first), 0);
                EXPECT_EQ(device->pathState(1, target),
                          ub_reliability::PathState::kReady);
            }
        });
    EXPECT_TRUE(published);
    EXPECT_EQ(device->bindPath(target, 0, first), ESTALE);
    EXPECT_EQ(device->unimportJetty(target), 0);
    EXPECT_EQ(device->close(), 0);
    EXPECT_EQ(fake::state.live, 0);
}

TEST(AllocationFailure, AdapterPublishesOnlyCompleteDescriptors) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    DeviceInfo port{};
    port.active = true;
    port.topology_name = "ub:physical-device:eid0";
    port.eid = "0000:0000:0000:0000:0000:0000:0000:0001";
    auto rail = physicalRail();
    rail.context->eid.raw[15] = 1;
    ub_reliability::Options options;
    options.native_probe = true;
    auto api =
        ub_reliability::makeTentAdapter(port, {rail}, options, {{port.eid}});
    ASSERT_TRUE(api->initialize().ok());
    std::vector<DeviceInfo> devices;
    bool discovered = false;
    exerciseAllocationFailures(
        [&] { discovered = api->discoverDevices(devices).ok(); },
        [&] {
            if (!discovered) {
                EXPECT_TRUE(devices.empty());
            }
        });
    ASSERT_TRUE(discovered);
    ASSERT_EQ(devices.size(), 1u);
    EXPECT_EQ(devices.front().eid, port.eid);

    BondingOptions opts;
    opts.transport_mode = TransportMode::kRm;
    ContextPtr ctx;
    JfcPtr queue;
    JettyPtr jetty;
    ASSERT_TRUE(api->openContext(port, opts, ctx).ok());
    ASSERT_TRUE(api->createJfc(ctx, {}, queue).ok());
    ASSERT_TRUE(api->createJetty(ctx, queue, {}, jetty).ok());
    RemoteJettyInfo info;
    info.transport_mode = TransportMode::kRm;
    std::string expected;
    ASSERT_TRUE(api->exportJettyContext(jetty, expected).ok());
    ASSERT_FALSE(expected.empty());
    bool exported = false;
    exerciseAllocationFailures(
        [&] { exported = api->exportJettyContext(jetty, info.context).ok(); },
        [&] { EXPECT_EQ(info.context, exported ? expected : std::string{}); });
    ASSERT_TRUE(exported);
    bool bound = false;
    exerciseAllocationFailures(
        [&] { bound = api->bindJetty(jetty, info).ok(); },
        [&] { EXPECT_EQ(jetty->boundRmPaths().size(), bound ? 1u : 0u); });
    ASSERT_TRUE(bound);
    LocalSegmentPtr local;
    ASSERT_TRUE(api->registerLocalSegment(ctx, 4096, 128, {}, local).ok());
    RemoteSegmentPtr remote;
    bool imported = false;
    exerciseAllocationFailures(
        [&] {
            imported =
                api->importRemoteSegment(ctx, local->descriptor(), {}, remote)
                    .ok();
        },
        [&] { EXPECT_EQ(bool(remote), imported); });
    ASSERT_TRUE(imported);
    EXPECT_TRUE(api->unimportRemoteSegment(remote).ok());
    EXPECT_TRUE(api->unregisterLocalSegment(local).ok());
    EXPECT_TRUE(api->unbindJetty(jetty).ok());
    EXPECT_TRUE(api->deleteJetty(jetty).ok());
    EXPECT_TRUE(api->deleteJfc(queue).ok());
    EXPECT_TRUE(api->closeContext(ctx).ok());
    EXPECT_TRUE(api->shutdown().ok());
    EXPECT_EQ(fake::state.live, 0);
}

DeviceInfo physicalPort() {
    DeviceInfo port{};
    port.active = true;
    port.native_device_name = "udma1";
    port.native_device_path = "/dev/udma1";
    port.topology_name = "ub:udma1:eid0";
    port.eid = "0000:0000:0000:0000:0000:0000:0000:0002";
    auto& caps = port.capabilities;
    caps.max_jfc = 16;
    caps.max_jetty = 128;
    caps.max_jfc_depth = 128;
    caps.max_recv_sge = caps.max_send_sge = caps.max_remote_sge = 1;
    caps.transport_modes = kUrmaTransportModeRm;
    caps.priority_tp_type_masks[0] = kUrmaTpTypeCtpMask;
    return port;
}

TEST(AllocationFailure, InvalidReconfigurationPreservesThePreviousPlan) {
    using Json = nlohmann::json;
    UbParams params;
    Config defaults;
    defaults.set("transports/ub/trans_mode", "rm");
    defaults.set("transports/ub/jetty_pool/enable", true);
    defaults.set("transports/ub/probe/enabled", true);
    ASSERT_TRUE(UbParams::FromConfig(defaults, params).ok());
    const std::vector<DeviceInfo> devices{physicalPort()};
    const std::set<std::string> topology{devices.front().topology_name};
    InstallPlan initial;
    ASSERT_TRUE(
        planInstallation(defaults, params, devices, topology, initial).ok());
    const auto settings = defaults.get<Json>("transports/ub", Json::object());
    for (const auto& [key, value] : std::vector<std::pair<std::string, Json>>{
             {"runtime_profile", "legacy"},
             {"physical_only", false},
             {"bootstrap/protocol", "v0"},
             {"probe/source_page_size", 1},
             {"probe/test/periodic_all", true},
             {"probe/device_filter", ""},
             {"jetty_pool/business_initial_size", 1},
             {"jetty_pool/business_min_size", 8},
             {"probe/stop_on_recovery", false},
             {"probe/recover_success_threshold", 2},
             {"probe/provider", "unknown"},
             {"probe/handshake/threads", -1},
             {"device_identities", Json::object()},
             {"device_identities", Json::array({Json::object()})}}) {
        SCOPED_TRACE(key);
        Config candidate;
        candidate.set("transports/ub", settings);
        candidate.set("transports/ub/" + key, value);
        auto active = initial;
        bool rejected = false;
        exerciseAllocationFailures(
            [&] {
                rejected = planInstallation(candidate, params, devices,
                                            topology, active)
                               .IsInvalidArgument();
            },
            [&] {
                ASSERT_EQ(active.selected.size(), 1u);
                EXPECT_EQ(active.selected.front().eid, devices.front().eid);
                EXPECT_EQ(active.max_targets, initial.max_targets);
                EXPECT_TRUE(active.pool && active.probe);
            },
            true);
        EXPECT_TRUE(rejected);
    }
}

TEST(AllocationFailure, PlanPublicationIsAtomic) {
    Config config;
    config.set("transports/ub/trans_mode", "rm");
    config.set("transports/ub/jetty_pool/enable", true);
    config.set("transports/ub/probe/enabled", true);
    UbParams params;
    ASSERT_TRUE(UbParams::FromConfig(config, params).ok());
    const auto port = physicalPort();
    std::vector<DeviceInfo> devices{port};
    std::set<std::string> topology{port.topology_name};
    auto verify = [&](bool declared) {
        InstallPlan output;
        bool success = false;
        exerciseAllocationFailures(
            [&] {
                success =
                    planInstallation(config, params, devices, topology, output)
                        .ok();
            },
            [&] {
                if (!success) {
                    EXPECT_TRUE(output.selected.empty());
                    EXPECT_TRUE(output.graphs.empty());
                    EXPECT_FALSE(output.reliable());
                } else {
                    EXPECT_TRUE(output.probe && output.pool);
                    EXPECT_EQ(output.selected.size(), 1u);
                    EXPECT_EQ(output.graphs.size(), declared ? 1u : 0u);
                }
            },
            true);
        EXPECT_TRUE(success);
    };
    verify(false);
    using Json = nlohmann::json;
    config.set("transports/ub/probe/local_ports",
               Json::array({port.native_device_name}));
    config.set("transports/ub/probe/peers/peer/ports",
               Json::array(
                   {Json{{"id", "remote"},
                         {"eid", "0000:0000:0000:0000:0000:0000:0000:0003"}}}));
    config.set("transports/ub/probe/adjacency/peer/udma1",
               Json::array({"remote"}));
    verify(true);
}
}  // namespace
}  // namespace mooncake::tent::ub
