// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "install.h"
#include "peer_control.h"
#include "fake_urma.h"
#include "tent/transfer_engine.h"
#include "tent/transport/ub/buffers.h"
#include "tent/transport/ub/device_selection.h"
#include "tent/transport/ub/endpoint.h"
#include <chrono>
#include <cstdlib>
#include <future>
#include <optional>
#include <gtest/gtest.h>
#include <array>
#include <thread>

namespace mooncake::tent::ub {
namespace {
using Json = nlohmann::json;
std::shared_ptr<Config> engineConfig(bool pool, bool probe) {
    auto cfg = std::make_shared<Config>();
    cfg->set("metadata_type", "p2p");
    cfg->set("metadata_servers", "P2PHANDSHAKE");
    for (const auto* name : {"tcp", "rdma", "shm", "io_uring"})
        cfg->set(std::string("transports/") + name + "/enable", false);
    cfg->set("transports/ub/enable", true);
    cfg->set("transports/ub/trans_mode", "rm");
    cfg->set("transports/ub/worker_count", 1);
    cfg->set("transports/ub/poller_count", 1);
    cfg->set("transports/ub/jetty_pool/enable", pool);
    cfg->set("transports/ub/probe/enabled", probe);
    if (!pool && probe)
        cfg->set("transports/ub/device_filter",
                 std::vector<std::string>{"udma1", "udma2"});
    return cfg;
}

TEST(PooledRmConfig, DefaultsToEightAttemptsAndHonorsExplicitLimit) {
    auto cfg = engineConfig(true, false);
    UbParams params;
    ASSERT_TRUE(UbParams::FromConfig(*cfg, params).ok());
    EXPECT_EQ(params.task_max_inflight_attempts, 8u);

    cfg->set("transports/ub/task_max_inflight_attempts", 4);
    ASSERT_TRUE(UbParams::FromConfig(*cfg, params).ok());
    EXPECT_EQ(params.task_max_inflight_attempts, 4u);
}

struct ScopedEnv {
    const char* name;
    std::optional<std::string> saved;
    ScopedEnv(const char* key, const char* value) : name(key) {
        if (auto old = std::getenv(key)) saved = old;
        setenv(key, value, 1);
    }
    ~ScopedEnv() {
        if (saved)
            setenv(name, saved->c_str(), 1);
        else
            unsetenv(name);
    }
};

struct Switches {
    bool pool, probe, declared;
    bool diagnostics{};
};

class DefaultLoader : public ::testing::TestWithParam<Switches> {};

TEST_P(DefaultLoader, DiscoversPhysicalPortsAndTransfersThroughDefaultFactory) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    fake::state.loopback = true;
    auto [pool, probe, declared, diagnostics] = GetParam();
    const char* enabled = diagnostics ? "1" : "0";
    ScopedEnv faults("MC_UB_RM_FAULT_DIAG", enabled);
    ScopedEnv timings("MC_UB_RM_PATH_DIAG", enabled);
    ScopedEnv stats("MC_UB_RM_PATH_STATS", enabled);
    auto cfg = engineConfig(pool, probe);
    if (declared) {
        cfg->set("transports/ub/probe/local_ports",
                 Json::array({"udma1", "udma2"}));
        cfg->set("transports/ub/probe/peers",
                 Json::parse(R"({"remote":{"ports":[
            {"id":"a","eid":"0000:0000:0000:0000:0000:0000:0000:0002"},
            {"id":"b","eid":"0000:0000:0000:0000:0000:0000:0000:0003"}]}})"));
        cfg->set("transports/ub/probe/adjacency",
                 Json::parse(R"({"remote":{"udma1":["b"],"udma2":["a"]}})"));
    }
    {
        // Real loader, topology and native adapter. Only SDK calls are fake.
        TransferEngine engine(cfg);
        ASSERT_TRUE(engine.available());
        ASSERT_TRUE(engine.hasTransport(UB));
        EXPECT_EQ(fake::state.send_cq.size(), pool ? 14u : 2u);
        EXPECT_TRUE(fake::state.calls.empty());
        std::array<uint8_t, 128> data{};
        data[0] = 77;
        ASSERT_TRUE(engine.registerLocalMemory(data.data(), data.size()).ok());
        fake::state.reject = EIO;
        Request req{Request::WRITE,
                    data.data(),
                    LOCAL_SEGMENT_ID,
                    reinterpret_cast<uint64_t>(data.data() + 64),
                    64,
                    PRIO_HIGH,
                    std::nullopt,
                    UB};
        auto batch = engine.allocateBatch(1);
        auto st = engine.submitTransfer(batch, {req});
        ASSERT_TRUE(st.ok()) << st.ToString();
        TransferStatus result{PENDING, 0};
        for (int i = 0; i < 3000 && result.s == PENDING; ++i) {
            ASSERT_TRUE(engine.getTransferStatus(batch, result).ok());
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_EQ(result.s, COMPLETED);
        EXPECT_EQ(data[64], 77);
        EXPECT_TRUE(engine.freeBatch(batch).ok());
        EXPECT_TRUE(
            engine.unregisterLocalMemory(data.data(), data.size()).ok());
    }
    EXPECT_EQ(fake::state.live, 0);
    ASSERT_EQ(fake::state.calls.size(), probe ? 3u : 2u);
    EXPECT_EQ(fake::state.calls.front().rail, 1u);
    EXPECT_EQ(fake::state.calls[1].rail, 2u);
    EXPECT_EQ(fake::state.lengths.front(), 64u);
    if (probe) {
        EXPECT_EQ(fake::state.lengths.back(), 1u);
        EXPECT_NE(fake::state.calls.back().jfc, fake::state.calls.front().jfc);
    }
}

INSTANTIATE_TEST_SUITE_P(IndependentSwitches, DefaultLoader,
                         ::testing::Values(Switches{true, false, false},
                                           Switches{true, true, false},
                                           Switches{false, true, false},
                                           Switches{true, true, true},
                                           Switches{true, true, false, true}));

class Selection : public ::testing::Test {
   protected:
    std::vector<DeviceInfo> devices;
    std::set<std::string> topology;
    InstallPlan plan;
    void SetUp() override {
        auto native = createDefaultUrmaAdapter();
        ASSERT_TRUE(native->initialize().ok());
        ASSERT_TRUE(native->discoverDevices(devices).ok());
        ASSERT_TRUE(native->shutdown().ok());
        ASSERT_EQ(devices.size(), 3u);
        for (const auto& d : devices) topology.insert(d.topology_name);
    }
    Status select(const Config& cfg) {
        UbParams params;
        CHECK_STATUS(UbParams::FromConfig(cfg, params));
        return planInstallation(cfg, params, devices, topology, plan);
    }

    void expectInvalidOverride(const Config& cfg, const std::string& key,
                               const Json& value) {
        SCOPED_TRACE(key + "=" + value.dump());
        Config candidate;
        candidate.set("transports/ub",
                      cfg.get<Json>("transports/ub", Json::object()));
        candidate.set("transports/ub/" + key, value);
        EXPECT_TRUE(select(candidate).IsInvalidArgument());
    }
    struct Side {
        std::shared_ptr<UrmaAdapter> adapter = createDefaultUrmaAdapter();
        ReliabilityBinding binding;
        UbContextPtr context;
        UbEndpointPtr endpoint;

        ~Side() {
            endpoint.reset();
            if (context) {
                EXPECT_TRUE(context->shutdown().ok());
            }
            context.reset();
            EXPECT_TRUE(binding.release(adapter).ok());
        }
    };
    void open(Side& side, uint32_t count, SegmentID peer) {
        auto cfg = engineConfig(true, false);
        cfg->set("transports/ub/jetty_per_endpoint", count);
        cfg->set("transports/ub/jetty_pool/business_desired_serving", count);
        UbParams params;
        auto snapshot = devices;
        ASSERT_TRUE(UbParams::FromConfig(*cfg, params).ok());
        ASSERT_TRUE(side.adapter->initialize().ok());
        ASSERT_TRUE(
            side.binding.install(*cfg, params, topology, snapshot, side.adapter)
                .ok());
        EXPECT_EQ(side.binding.plan.min_members, count);
        EXPECT_EQ(side.binding.plan.members, count);
        EXPECT_EQ(params.jetty_per_endpoint, count);
        EXPECT_EQ(side.binding.endpointJettyCount(params), 1u);
        ASSERT_EQ(snapshot.size(), 1u);
        side.context = std::make_shared<UbContext>(
            0, snapshot.front(), side.adapter, params.bonding);
        ASSERT_TRUE(side.context->initialize(1, {}).ok());
        side.endpoint = std::make_shared<UbEndpoint>(
            UbEndpointKey{0, peer, 0, "peer"}, side.context, side.adapter,
            side.binding.endpointJettyCount(params));
        ASSERT_TRUE(side.endpoint->prepare().ok());
    }
};

TEST_F(Selection, PooledBootstrapSharesTargetsAcrossDifferentSendPoolSizes) {
    for (auto client_size : {6u, 1u}) {
        for (auto store_size : {1u, 6u}) {
            SCOPED_TRACE(::testing::Message()
                         << client_size << ":" << store_size);
            ASSERT_EQ(fake::state.live, 0);
            fake::state = {};
            Side client, store;
            ASSERT_NO_FATAL_FAILURE(open(client, client_size, 1));
            ASSERT_NO_FATAL_FAILURE(open(store, store_size, LOCAL_SEGMENT_ID));
            // Each side has two rails, each with its own send pool and target.
            EXPECT_EQ(fake::state.send_cq.size(),
                      2 * (client_size + store_size + 2));
            UbBootstrapDesc request, response;
            ASSERT_TRUE(client.endpoint
                            ->makeBootstrapDesc("client", "a", "b", 1, request)
                            .ok());
            auto status = store.endpoint->bind(request);
            ASSERT_TRUE(status.ok()) << status.ToString();
            ASSERT_TRUE(store.endpoint
                            ->makeBootstrapDesc("store", "b", "a", 1, response)
                            .ok());
            status = client.endpoint->bind(response);
            ASSERT_TRUE(status.ok()) << status.ToString();
            EXPECT_EQ(request.jetty_contexts.size(), 1u);
            EXPECT_EQ(response.jetty_contexts.size(), 1u);
            ASSERT_EQ(response.rm_paths.size(), 1u);
            EXPECT_EQ(response.rm_paths.front().size(), 4u);
            const auto imports = fake::state.import_attempts;
            EXPECT_TRUE(store.endpoint->bind(request).ok());
            EXPECT_TRUE(client.endpoint->bind(response).ok());
            EXPECT_EQ(fake::state.import_attempts, imports);
        }
    }
    EXPECT_EQ(fake::state.live, 0);
}

TEST_F(Selection, UnpooledEndpointKeepsConfiguredJettyCount) {
    for (bool probe : {false, true}) {
        auto cfg = engineConfig(false, probe);
        cfg->set("transports/ub/jetty_per_endpoint", 3);
        auto snapshot = devices;
        auto adapter = createDefaultUrmaAdapter();
        ReliabilityBinding binding;
        UbParams params;
        ASSERT_TRUE(UbParams::FromConfig(*cfg, params).ok());
        ASSERT_TRUE(adapter->initialize().ok());
        ASSERT_TRUE(
            binding.install(*cfg, params, topology, snapshot, adapter).ok());
        EXPECT_EQ(params.jetty_per_endpoint, 3u);
        EXPECT_EQ(binding.endpointJettyCount(params), 3u);
        EXPECT_TRUE(binding.release(adapter).ok());
    }
}

TEST_F(Selection, NativeSegmentVersionRoundTripsAndRejectsMismatchedPeers) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    auto api = createDefaultUrmaAdapter();
    ASSERT_TRUE(api->initialize().ok());
    BondingOptions options;
    options.transport_mode = TransportMode::kRm;
    ContextPtr ctx;
    ASSERT_TRUE(api->openContext(devices.at(1), options, ctx).ok());
    LocalSegmentPtr local;
    ASSERT_TRUE(api->registerLocalSegment(ctx, 4096, 256, {}, local).ok());

    UbBufferMetadata metadata;
    metadata.generation = 1;
    metadata.base = 4096;
    metadata.length = 256;
    metadata.segments.push_back(
        {0, devices[1].native_device_name, devices[1].eid,
         static_cast<int>(devices[1].eid_index), local->descriptor()});
    std::string encoded;
    ASSERT_TRUE(encodeBufferMetadata(metadata, encoded).ok());
    UbBufferMetadata decoded;
    ASSERT_TRUE(decodeBufferMetadata(encoded, decoded).ok());
    const auto& descriptor = decoded.segments.at(0).descriptor;
    EXPECT_EQ(descriptor.urma_api_version, api->nativeApiVersion());
    constexpr uint64_t version = URMA_API_VERSION;
    EXPECT_EQ(descriptor.urma_api_version >> 24, version >> 32);
    EXPECT_EQ(descriptor.urma_api_version & 0x00ffffffu, version & 0x00ffffffu);

    RemoteSegmentPtr remote;
    auto reject = [&](uint32_t other) {
        auto bad = descriptor;
        bad.urma_api_version = other;
        EXPECT_TRUE(
            api->importRemoteSegment(ctx, bad, {}, remote).IsInvalidArgument());
        EXPECT_FALSE(remote);
        if (remote) {
            EXPECT_TRUE(api->unimportRemoteSegment(remote).ok());
        }
    };
    // Change only the major, minor or patch component of the peer.
    for (uint32_t bit : {1u << 24, 1u << 16, 1u})
        reject(descriptor.urma_api_version ^ bit);
    if (version > UINT32_MAX) reject(static_cast<uint32_t>(version));
    EXPECT_TRUE(fake::state.segment_attempts.empty());

    auto json = Json::parse(encoded);
    auto& field = json["segments"][0]["descriptor"]["urma_api_version"];
    field = (uint64_t{1} << 32) | descriptor.urma_api_version;
    UbBufferMetadata invalid;
    EXPECT_FALSE(decodeBufferMetadata(json.dump(), invalid).ok());
    field = -1;
    EXPECT_FALSE(decodeBufferMetadata(json.dump(), invalid).ok());
    field = 1.5;
    EXPECT_FALSE(decodeBufferMetadata(json.dump(), invalid).ok());

    ASSERT_TRUE(api->importRemoteSegment(ctx, descriptor, {}, remote).ok());
    EXPECT_EQ(fake::state.segment_attempts.size(), 1u);
    EXPECT_TRUE(api->unimportRemoteSegment(remote).ok());
    EXPECT_TRUE(api->unregisterLocalSegment(local).ok());
    EXPECT_TRUE(api->closeContext(ctx).ok());
    EXPECT_TRUE(api->shutdown().ok());
    EXPECT_EQ(fake::state.live, 0);
}

TEST_F(Selection, NativeDefaultAndPhysicalOnlyRollback) {
    Config cfg;
    ASSERT_TRUE(select(cfg).ok());
    EXPECT_FALSE(plan.reliable());
    EXPECT_FALSE(plan.physical_only);
    auto adapter = createDefaultUrmaAdapter();
    auto before = adapter;
    ASSERT_TRUE(adapter->initialize().ok());
    ReliabilityBinding binding;
    auto snapshot = devices;
    auto config = engineConfig(false, false);
    UbParams params;
    ASSERT_TRUE(UbParams::FromConfig(*config, params).ok());
    ASSERT_TRUE(
        binding.install(*config, params, topology, snapshot, adapter).ok());
    EXPECT_EQ(adapter, before);
    auto preferred = preferBondingDevicesIfPresent(snapshot, false);
    ASSERT_EQ(preferred.size(), 1u);
    EXPECT_TRUE(isBondingDevice(preferred.front()));
    ASSERT_TRUE(binding.release(adapter).ok());
    for (auto mode : {"rc", "rm"}) {
        cfg.set("transports/ub/trans_mode", mode);
        cfg.set("transports/ub/physical_only", true);
        ASSERT_TRUE(select(cfg).ok());
        EXPECT_FALSE(plan.reliable());
        EXPECT_EQ(plan.selected.size(), 2u);
    }
}

TEST_F(Selection, ProbeOnlyUsesNativePreferenceAndRequiresPhysicalBinding) {
    auto cfg = engineConfig(false, false);
    cfg->set("transports/ub/probe/enabled", true);
    EXPECT_FALSE(select(*cfg).ok());
    cfg->set("transports/ub/device_filter", Json::array({"udma1"}));
    ASSERT_TRUE(select(*cfg).ok());
    ASSERT_EQ(plan.selected.size(), 1u);
    EXPECT_EQ(plan.selected.front().native_device_name, "udma1");
    EXPECT_TRUE(plan.probe);
    EXPECT_FALSE(plan.pool);
    cfg->set("transports/ub/device_filter", Json::array({"bonding0"}));
    EXPECT_FALSE(select(*cfg).ok());
    cfg->set("transports/ub/device_filter", Json::array({"udma2", "missing"}));
    ASSERT_TRUE(select(*cfg).ok());
    ASSERT_EQ(plan.selected.size(), 1u);
    EXPECT_EQ(plan.selected.front().native_device_name, "udma2");
}

TEST_F(Selection, PooledFilterAllowsHostSpecificDeviceNames) {
    auto cfg = engineConfig(true, true);
    cfg->set("transports/ub/physical_only", true);
    cfg->set("transports/ub/auto_import/eids_per_device", 2);
    cfg->set("transports/ub/device_filter",
             Json::array({"udmac0d1e2", "udmac0d1e3", "udmac0d1e4",
                          "udmac1d1e2", "udmac1d1e3", "udmac1d1e4"}));
    const auto sample = devices.back();
    devices.clear();
    topology.clear();
    for (const auto* name : {"udmac0d1e3", "udmac1d1e3", "other"}) {
        for (auto index : {2u, 35u, 68u}) {
            auto d = sample;
            d.native_device_name = name;
            d.native_device_path = std::string("/fake/") + name;
            d.eid_index = index;
            d.eid = "fe80:0000:003f:0000:0000:0000:0000:000" +
                    std::to_string(devices.size() + 1);
            d.topology_name =
                "ub:" + d.native_device_name + ":eid" + std::to_string(index);
            topology.insert(d.topology_name);
            devices.push_back(d);
        }
    }
    ASSERT_TRUE(select(*cfg).ok());
    ASSERT_EQ(plan.selected.size(), 4u);
    for (size_t i = 0; i < plan.selected.size(); ++i) {
        EXPECT_EQ(plan.selected[i].native_device_name,
                  i < 2 ? "udmac0d1e3" : "udmac1d1e3");
        EXPECT_EQ(plan.selected[i].eid_index, i % 2 ? 68u : 35u);
    }
    cfg->set("transports/ub/device_filter", Json::array({"missing"}));
    EXPECT_FALSE(select(*cfg).ok());
}

TEST_F(Selection, ImportLimitPrecedesActiveAndFilterChecks) {
    auto cfg = engineConfig(true, false);
    ASSERT_TRUE(select(*cfg).ok());
    auto d = plan.selected.front();
    devices = {d, d};
    devices[0].eid_index = 39;
    devices[0].active = false;
    devices[1].eid_index = 72;
    devices[1].topology_name = "ub:" + d.native_device_name + ":eid72";
    topology.insert(devices[1].topology_name);
    EXPECT_FALSE(select(*cfg).ok());
    cfg->set("transports/ub/auto_import/eids_per_device", 2);
    ASSERT_TRUE(select(*cfg).ok());
    ASSERT_EQ(plan.selected.size(), 1u);
    EXPECT_EQ(plan.selected.front().eid_index, 72u);
}

TEST_F(Selection, DeclaredScopeMatchesTwoGroupsAndConfiguredSuffix) {
    auto cfg = engineConfig(true, true);
    ASSERT_TRUE(select(*cfg).ok());
    devices = {plan.selected.front()};
    auto& d = devices.front();
    d.eid = "fe80:1234:003f:0000:0000:0000:0000:0001";
    cfg->set("transports/ub/probe/local_ports",
             Json::array({Json{{"id", "l"},
                               {"bind", d.native_device_name + ":eid" +
                                            std::to_string(d.eid_index)}}}));
    cfg->set("transports/ub/probe/adjacency",
             Json::parse(R"({"p":{"l":["r"]}})"));
    auto accepts = [&](const std::string& prefix) {
        cfg->set(
            "transports/ub/probe/peers/p/ports",
            Json::array({Json{{"id", "r"},
                              {"eid", prefix + ":0000:0000:0000:0000:0002"}}}));
        return select(*cfg).ok();
    };
    EXPECT_FALSE(accepts("fe80:1234:004f"));  // Default matches both digits.
    cfg->set("transports/ub/auto_import/eids_per_device", 2);
    for (bool only_parallel : {false, true}) {
        SCOPED_TRACE(only_parallel);
        cfg->set("transports/ub/auto_import/only_parallel", only_parallel);
        ASSERT_TRUE(accepts("FE80:1234:ab3F"));
        EXPECT_EQ(plan.eids_per_device, 2u);
        EXPECT_EQ(accepts("fe80:1234:004f"), !only_parallel);
        EXPECT_FALSE(accepts("fe80:1234:003e"));
        EXPECT_FALSE(accepts("fe81:1234:003f"));
        EXPECT_FALSE(accepts("fe80:1235:003f"));
    }
    cfg->set("transports/ub/probe/adjacency_policy/require_same_eid_scope",
             false);
    ASSERT_TRUE(select(*cfg).ok());
    cfg->set("transports/ub/device_filter",
             Json::array({d.native_device_name}));
    EXPECT_FALSE(select(*cfg).ok());
}

TEST(ReliableWrite, DistinguishesExpiryAmbiguityAndBackpressure) {
    enum Scenario { Expired, Unknown, Pressure };
    for (auto scenario : {Expired, Unknown, Pressure}) {
        ASSERT_EQ(fake::state.live, 0);
        fake::state = {};
        fake::state.loopback = true;
        auto cfg = engineConfig(true, false);
        cfg->set("transports/ub/honor_request_deadline", true);
        cfg->set("transports/ub/retry_timeout_write", false);
        if (scenario == Pressure) cfg->set("transports/ub/max_retries", 0);
        {
            TransferEngine engine(cfg);
            ASSERT_TRUE(engine.hasTransport(UB));
            std::array<uint8_t, 128> data{};
            ASSERT_TRUE(
                engine.registerLocalMemory(data.data(), data.size()).ok());
            Request req{Request::WRITE,
                        data.data(),
                        LOCAL_SEGMENT_ID,
                        reinterpret_cast<uint64_t>(data.data() + 64),
                        64,
                        PRIO_HIGH,
                        std::nullopt,
                        UB};
            if (scenario == Expired)
                req.deadline_ns = 1;
            else if (scenario == Pressure)
                fake::state.reject = EAGAIN;
            else
                fake::state.unknown = EIO;
            auto batch = engine.allocateBatch(1);
            ASSERT_TRUE(engine.submitTransfer(batch, {req}).ok());
            TransferStatus result{PENDING, 0};
            for (int i = 0; i < 3000 && result.s == PENDING; ++i) {
                ASSERT_TRUE(engine.getTransferStatus(batch, result).ok());
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            EXPECT_NE(result.s, PENDING);
            EXPECT_EQ(result.s == COMPLETED, scenario == Pressure);
            EXPECT_TRUE(engine.freeBatch(batch).ok());
            EXPECT_TRUE(
                engine.unregisterLocalMemory(data.data(), data.size()).ok());
        }
        EXPECT_EQ(fake::state.calls.size(),
                  scenario == Expired ? 0u : (scenario == Pressure ? 2u : 1u));
        EXPECT_EQ(fake::state.live, 0);
    }
}

TEST_F(Selection, RejectsIncompatibleModesAndOverrides) {
    for (auto key : {"jetty_pool/enable", "probe/enabled"}) {
        Config cfg;
        cfg.set(std::string("transports/ub/") + key, true);
        EXPECT_FALSE(select(cfg).ok());
    }
    for (const auto& [key, value] : std::vector<std::pair<std::string, Json>>{
             {"physical_only", false},
             {"jetty_pool/force_disable", true},
             {"jetty_pool/async_drain", false},
             {"send_pool/background_refill", false},
             {"send_pool/background_delete", false},
             {"jetty_reuse/enable", true},
             {"runtime_profile", "rm"},
             {"jetty_pool/enable", "false"},
             {"jetty_pool/business_desired_serving", -1},
             {"max_target_jetties_per_node", 1},
             {"native_budget/max_jetty_per_device", 9},
             {"native_budget/max_jetty_per_device", 513},
             {"probe/interval_ms", 1},
             {"probe/provider", "unknown"},
             {"probe/jfc_mode", "unknown"},
             {"probe/local_ports", Json::array({"udma1"})}}) {
        auto cfg = engineConfig(true, true);
        cfg->set("transports/ub/" + key, value);
        EXPECT_FALSE(select(*cfg).ok()) << key;
    }
    auto cfg = engineConfig(true, false);
    cfg->set("transports/ub/probe/local_ports", Json::array({"udma1"}));
    EXPECT_FALSE(select(*cfg).ok());
}

TEST_F(Selection, SendPoolDefaultsToEndpointCount) {
    for (uint32_t count : {2u, 50u}) {
        auto cfg = engineConfig(true, false);
        cfg->set("transports/ub/jetty_per_endpoint", count);
        ASSERT_TRUE(select(*cfg).ok());
        EXPECT_EQ(plan.members, count);
        EXPECT_EQ(plan.min_members, count);
        EXPECT_EQ(plan.refill_extra, count);

        expectInvalidOverride(*cfg, "jetty_pool/business_desired_serving", 1);
        expectInvalidOverride(*cfg, "jetty_pool/business_max_size", 1);
        expectInvalidOverride(*cfg, "jetty_pool/business_initial_size", 1);
    }
}

TEST_F(Selection, ValidatesPoolAliasesAndSizingBeforeInstalling) {
    auto cfg = engineConfig(true, false);
    cfg->set("transports/ub/jetty_per_endpoint", 2);
    cfg->set("transports/ub/send_pool/desired_per_context", 4);
    ASSERT_TRUE(select(*cfg).ok());
    EXPECT_EQ(plan.members, 4u);
    EXPECT_EQ(plan.min_members, 2u);

    cfg->set("transports/ub/jetty_pool/business_desired_serving", 4);
    cfg->set("transports/ub/jetty_pool/business_min_size", 2);
    cfg->set("transports/ub/jetty_pool/business_max_size", 4);
    ASSERT_TRUE(select(*cfg).ok());
    EXPECT_EQ(plan.members, 4u);
    EXPECT_EQ(plan.min_members, 2u);
    for (const auto& [key, value] : std::vector<std::pair<std::string, Json>>{
             {"send_pool/desired_per_context", 5},
             {"jetty_pool/business_initial_size", 3},
             {"jetty_pool/business_min_size", 3},
             {"jetty_pool/business_max_size", 3},
             {"jetty_pool/business_refill_extra_size", -1},
             {"send_pool/jfc_credit_reserve", 128},
             {"send_pool/max_creating_per_key", 0},
             {"max_target_jetties_per_node", uint64_t{1} << 32},
             {"native_budget/replacement_reserve", 1.5},
             {"bootstrap/protocol", "v3"}}) {
        expectInvalidOverride(*cfg, key, value);
        EXPECT_EQ(plan.members, 4u);
        EXPECT_EQ(plan.min_members, 2u);
    }
}

TEST_F(Selection, ChecksProbeHandshakeAndRecoveryBounds) {
    auto cfg = engineConfig(true, true);
    cfg->set("transports/ub/probe/handshake",
             Json{{"timeout_ms", 100},
                  {"threads", 4},
                  {"refresh_interval_ms", 1000},
                  {"retry_backoff_ms", 100},
                  {"require_peer_ports", true}});
    cfg->set("transports/ub/probe/jfc_depth", 8);
    cfg->set("transports/ub/probe/provider", "pool");
    cfg->set(
        "transports/ub/probe/adjacency_policy/param_error_invalidate_threshold",
        0);
    ASSERT_TRUE(select(*cfg).ok());
    EXPECT_EQ(plan.handshake_threads, 4u);
    EXPECT_TRUE(plan.require_peer_ports);
    EXPECT_EQ(plan.param_error_invalidate_threshold, 0u);
    for (const auto& [key, value] : std::vector<std::pair<std::string, Json>>{
             {"handshake/timeout_ms", 99},
             {"handshake/timeout_ms", 1001},
             {"handshake/timeout_ms", 30001},
             {"handshake/threads", 5},
             {"handshake/refresh_interval_ms", 999},
             {"handshake/refresh_interval_ms", 600001},
             {"handshake/retry_backoff_ms", 99},
             {"handshake/retry_backoff_ms", 60001},
             {"jfc_depth", 7},
             {"backoff_max_ms", 999},
             {"source_page_size", 1},
             {"stop_on_recovery", false},
             {"recover_success_threshold", 2},
             {"post_rejection_cap", 0},
             {"peer_budget", 0},
             {"max_inflight_per_port", 0},
             {"test/periodic_all", true},
             {"test/apply_health", false},
             {"target_map", Json::object()}}) {
        expectInvalidOverride(*cfg, "probe/" + key, value);
    }
}

TEST_F(Selection, ProbeFilterRestrictsProbingWithinVisibleBusinessPorts) {
    auto cfg = engineConfig(true, true);
    cfg->set("transports/ub/probe/device_filter", "udma2");
    ASSERT_TRUE(select(*cfg).ok());
    ASSERT_EQ(plan.selected.size(), 2u);
    EXPECT_FALSE(plan.probes(plan.selected.front()));
    EXPECT_TRUE(plan.probes(plan.selected.back()));
    cfg->set("topology/rdma_whitelist", Json::array({"udma1"}));
    EXPECT_TRUE(select(*cfg).IsDeviceNotFound());
    cfg->set("transports/ub/probe/device_filter",
             Json::array({"udma2", "udma1:eid0"}));
    ASSERT_TRUE(select(*cfg).ok());
    ASSERT_EQ(plan.selected.size(), 1u);
    EXPECT_TRUE(plan.probes(plan.selected.front()));
    cfg->set("transports/ub/probe/device_filter",
             Json::array({plan.selected.front().topology_name}));
    ASSERT_TRUE(select(*cfg).ok());
    expectInvalidOverride(*cfg, "probe/device_filter",
                          Json::array({"udma1", ""}));
    cfg->set("topology/rdma_blacklist", Json::array({"udma1"}));
    EXPECT_TRUE(select(*cfg).IsInvalidArgument());
}

TEST_F(Selection, DeclaredGraphRequiresUniquePortsAndCompleteEdges) {
    auto cfg = engineConfig(true, true);
    ASSERT_TRUE(select(*cfg).ok());
    const auto eid = plan.selected.front().eid;
    const Json remote = {{"id", "r"}, {"eid", eid}};
    const Json peer = {{"ports", Json::array({remote})}};
    cfg->set("transports/ub/probe/local_ports", Json::array({"udma1"}));
    cfg->set("transports/ub/probe/peers/p", peer);
    cfg->set("transports/ub/probe/adjacency/p/udma1", Json::array({"r"}));
    ASSERT_TRUE(select(*cfg).ok());
    ASSERT_EQ(plan.graphs.size(), 1u);
    EXPECT_EQ(plan.graphs.front().edges,
              (std::vector<std::vector<std::string>>{{eid}}));
    for (const auto& [key, value] : std::vector<std::pair<std::string, Json>>{
             {"local_ports", Json::array()},
             {"local_ports", Json::array({"udma1", "udma1"})},
             {"local_ports", Json::array({""})},
             {"local_ports", Json::array({std::string(65, 'x')})},
             {"local_ports",
              Json::array({Json{{"id", "udma1"}, {"bind", ""}}})},
             {"local_ports",
              Json::array(
                  {Json{{"id", "udma1"}, {"bind", "udma1"}, {"eid", "bad"}}})},
             {"local_ports",
              Json::array({Json{{"id", "udma1"}, {"bind", "missing"}}})},
             {"peers", Json::object()},
             {"peers/p/ports", Json::array()},
             {"peers/p/ports", Json::array({remote, remote})},
             {"peers/p/ports",
              Json::array({remote, Json{{"id", "other"}, {"eid", eid}}})},
             {"peers/p/ports",
              Json::array({Json{{"id", "r"}, {"eid", "bad"}}})},
             {"adjacency", Json::object()},
             {"adjacency/p", Json::object()},
             {"adjacency/p/udma1", Json::array()},
             {"adjacency/p/udma1", Json::array({"unknown"})},
             {"adjacency/p/udma1", Json::array({"r", "r"})}}) {
        expectInvalidOverride(*cfg, "probe/" + key, value);
    }
    auto duplicate = plan.selected.front();
    duplicate.eid_index = 34;
    devices.push_back(duplicate);
    EXPECT_TRUE(select(*cfg).IsInvalidArgument());
}

TEST(LocalSendProfile, FallsBackToFirstCtpPriorityOnlyOnValidRmDevices) {
    DeviceInfo device{};
    auto& caps = device.capabilities;
    caps.transport_modes = kUrmaTransportModeRm;
    LocalSendProfile profile;
    EXPECT_TRUE(buildLocalSendProfile(device, 0, profile).IsInvalidArgument());
    caps.priority_tp_type_masks[3] = kUrmaTpTypeCtpMask | kUrmaTpTypeRtpMask;
    caps.priority_tp_type_masks[15] = kUrmaTpTypeCtpMask;
    ASSERT_TRUE(buildLocalSendProfile(device, 0, profile).ok());
    EXPECT_EQ(profile.priority, 3);
    EXPECT_EQ(profile.bind_tp_type_mask, caps.priority_tp_type_masks[3]);
    ASSERT_TRUE(buildLocalSendProfile(device, 15, profile).ok());
    EXPECT_EQ(profile.priority, 15);
    for (auto priority : {-1, 16})
        EXPECT_TRUE(buildLocalSendProfile(device, priority, profile)
                        .IsInvalidArgument());
    for (auto modes : {2, 9}) {
        caps.transport_modes = modes;
        EXPECT_TRUE(
            buildLocalSendProfile(device, 0, profile).IsInvalidArgument());
        EXPECT_EQ(profile.priority, 15);
    }
}

TEST_F(Selection, RequiresTrustedPhysicalRmResources) {
    auto cfg = engineConfig(true, true);
    ASSERT_TRUE(select(*cfg).ok());
    ASSERT_TRUE(plan.physical_only);
    ASSERT_EQ(plan.selected.size(), 2u);
    auto port = plan.selected.front();
    auto saved = devices;
    devices = preferBondingDevicesIfPresent(saved, false);
    EXPECT_FALSE(select(*cfg).ok());
    devices = {port};
    devices[0].capabilities.transport_modes = 0;
    EXPECT_FALSE(select(*cfg).ok());
    devices = {port};
    devices[0].capabilities.max_jetty = 7;
    EXPECT_FALSE(select(*cfg).ok());
    devices = {port};
    devices[0].capabilities.max_jfc = 1;
    EXPECT_FALSE(select(*cfg).ok());
    devices = saved;
    Json record = {{"kind", "physical"},
                   {"native_device_name", port.native_device_name},
                   {"native_device_path", port.native_device_path},
                   {"eid", port.eid},
                   {"eid_index", port.eid_index},
                   {"transport_modes", port.capabilities.transport_modes}};
    cfg->set("transports/ub/device_identities", Json::array({record}));
    ASSERT_TRUE(select(*cfg).ok());
    EXPECT_EQ(plan.selected.size(), 1u);
    const std::string key = "device_identities";
    expectInvalidOverride(*cfg, key, record);
    expectInvalidOverride(*cfg, key, Json::array({record, record}));
    for (const auto& [field, value] : std::vector<std::pair<std::string, Json>>{
             {"eid_index", 33},
             {"eid_index", -1},
             {"eid_index", 1.5},
             {"eid_index", uint64_t{1} << 32},
             {"transport_modes", 0},
             {"transport_modes", 8},
             {"transport_modes", 2},
             {"transport_modes", "rm"},
             {"kind", "unknown"},
             {"native_device_path", "/stale"},
             {"eid", "bad"}}) {
        auto changed = record;
        changed[field] = value;
        expectInvalidOverride(*cfg, key, Json::array({changed}));
    }
    devices.push_back(port);
    EXPECT_TRUE(select(*cfg).IsInvalidArgument());
}

TEST_F(Selection, SharesPhysicalBudgetAcrossEids) {
    auto cfg = engineConfig(true, true);
    cfg->set("transports/ub/auto_import/eids_per_device", 2);
    ASSERT_TRUE(select(*cfg).ok());
    devices = plan.selected;
    devices[1].native_device_path = devices[0].native_device_path;
    devices[1].native_device_name = devices[0].native_device_name;
    devices[1].eid_index = 34;
    cfg->set("transports/ub/native_budget/max_jetty_per_device", 17);
    EXPECT_FALSE(select(*cfg).ok());
    cfg->set("transports/ub/native_budget/max_jetty_per_device", 18);
    ASSERT_TRUE(select(*cfg).ok());
    ASSERT_EQ(plan.selected.size(), 2u);
    EXPECT_EQ(plan.selected.front().eid_index, 34u);
}

TEST_F(Selection, ReleasesUnusedQuotaWhenAPortDisappearsAfterDiscovery) {
    auto cfg = engineConfig(true, true);
    cfg->set("transports/ub/max_target_jetties_per_node", 2);
    cfg->set("transports/ub/observability/verbose_events", true);
    cfg->set("transports/ub/observability/topology_dump_limit", 1);
    ASSERT_TRUE(select(*cfg).ok());
    auto ports = plan.selected;
    ASSERT_EQ(ports.size(), 2u);
    // The second EID was in the snapshot but is absent when the provider opens
    // it.
    ports.back().eid = "0000:0000:0000:0000:0000:0000:0000:ffff";
    auto install = [&](ReliabilityBinding& binding,
                       std::shared_ptr<UrmaAdapter>& adapter,
                       std::vector<DeviceInfo> snapshot) -> Status {
        UbParams params;
        CHECK_STATUS(UbParams::FromConfig(*cfg, params));
        CHECK_STATUS(adapter->initialize());
        return binding.install(*cfg, params, topology, snapshot, adapter);
    };
    ReliabilityBinding a, b;
    auto first = createDefaultUrmaAdapter();
    auto second = createDefaultUrmaAdapter();
    ASSERT_TRUE(install(a, first, ports).ok());
    EXPECT_EQ(a.physical.size(), 1u);
    // A second installation can reserve the unused slot immediately.
    EXPECT_TRUE(install(b, second, {ports.front()}).ok());
    EXPECT_TRUE(b.release(second).ok());
    ASSERT_TRUE(a.release(first).ok());

    EXPECT_TRUE(install(a, first, {ports.back()}).IsDeviceNotFound());
    ASSERT_TRUE(a.release(first).ok());
    cfg->set("transports/ub/probe/device_filter",
             ports.back().native_device_name);
    EXPECT_TRUE(install(a, first, ports).IsDeviceNotFound());
    ASSERT_TRUE(a.release(first).ok());
    EXPECT_EQ(fake::state.live, 0);
}

TEST(PeerControl, CoalescesBootstrapAndReturnsFailureToReplacementOnce) {
    using namespace std::chrono_literals;
    auto endpoint = [](SegmentID id) {
        return std::make_shared<UbEndpoint>(UbEndpointKey{0, id, 0, "peer"},
                                            nullptr, nullptr, 1);
    };
    auto first = endpoint(1);
    auto replacement = endpoint(1);
    std::promise<void> started, release, withdrawn;
    auto gate = release.get_future();
    auto exchange = [&](const UbEndpointPtr&) {
        started.set_value();
        gate.wait();
        return Status::DeviceNotFound("peer disappeared");
    };
    auto withdraw = [&](const UbEndpointPtr& ep) {
        EXPECT_EQ(ep, first);
        withdrawn.set_value();
    };
    PeerControl control;
    ASSERT_TRUE(control.start(1, 1, 1000, 100, 1000, 1));
    EXPECT_TRUE(control.request(first, exchange, withdraw).IsTooManyRequests());
    EXPECT_EQ(started.get_future().wait_for(2s), std::future_status::ready);
    auto unexpected = [](const UbEndpointPtr&) {
        ADD_FAILURE() << "Duplicate or rejected handshake reached the provider";
        return Status::OK();
    };
    EXPECT_TRUE(
        control.request(first, unexpected, withdraw).IsTooManyRequests());
    EXPECT_TRUE(
        control.request(endpoint(2), unexpected, withdraw).IsTooManyRequests());
    release.set_value();
    ASSERT_EQ(withdrawn.get_future().wait_for(2s), std::future_status::ready);
    EXPECT_TRUE(
        control.request(replacement, unexpected, withdraw).IsDeviceNotFound());
    auto retry = [](const UbEndpointPtr&) { return Status::OK(); };
    EXPECT_TRUE(
        control.request(replacement, retry, withdraw).IsTooManyRequests());
    control.stop();
    EXPECT_TRUE(control.request(first, retry, withdraw).IsInvalidArgument());
}

TEST_F(Selection, ReleasesNodeQuotaAcrossFailedInstalls) {
    auto cfg = engineConfig(true, false);
    cfg->set("transports/ub/max_target_jetties_per_node", 2);
    auto start = [&](ReliabilityBinding& binding,
                     std::shared_ptr<UrmaAdapter>& adapter) -> Status {
        auto snapshot = devices;
        UbParams params;
        CHECK_STATUS(UbParams::FromConfig(*cfg, params));
        CHECK_STATUS(adapter->initialize());
        return binding.install(*cfg, params, topology, snapshot, adapter);
    };
    ReliabilityBinding a, b;
    auto first = createDefaultUrmaAdapter();
    auto second = createDefaultUrmaAdapter();
    ASSERT_TRUE(start(a, first).ok());
    EXPECT_FALSE(start(b, second).ok());
    ASSERT_TRUE(b.release(second).ok());
    ASSERT_TRUE(a.release(first).ok());
    ASSERT_TRUE(start(b, second).ok());
    ASSERT_TRUE(b.release(second).ok());
    EXPECT_EQ(fake::state.live, 0);
}

TEST_F(Selection, EnvironmentOverridesJsonBeforeValidation) {
    ScopedEnv json(
        "MC_TENT_CONF",
        R"({"transports":{"ub":{"trans_mode":"rc","jetty_pool":{"enable":false}}}})");
    ScopedEnv mode("MC_URMA_TRANS_MODE", "rm");
    ScopedEnv pool("MC_URMA_JETTY_POOL_ENABLE", "1");
    Config cfg;
    ConfigHelper helper;
    ASSERT_TRUE(helper.loadFromEnv(cfg).ok());
    ASSERT_TRUE(select(cfg).ok());
    EXPECT_TRUE(plan.pool);
    EXPECT_FALSE(plan.probe);
    setenv("MC_TENT_CONF", R"({"transports/ub/jetty_pool/enable":true})", 1);
    setenv("MC_URMA_JETTY_POOL_ENABLE", "off", 1);
    ASSERT_TRUE(helper.loadFromEnv(cfg).ok());
    ASSERT_TRUE(select(cfg).ok());
    EXPECT_FALSE(plan.reliable());
    setenv("MC_URMA_JETTY_POOL_ENABLE", "invalid", 1);
    EXPECT_FALSE(helper.loadFromEnv(cfg).ok());
    Config flat;
    ASSERT_TRUE(
        flat.load(
                R"({"transports/ub/jetty_pool/enable":true,"transports/ub/trans_mode":"rm"})")
            .ok());
    ASSERT_TRUE(select(flat).ok());
    EXPECT_TRUE(plan.pool);
}

TEST_F(Selection, RejectsNegativeResourceAndTimingSettings) {
    auto cfg = engineConfig(true, true);
    for (auto key : {"observability/sample_every",
                     "observability/topology_dump_limit",
                     "jetty_pool/cooldown_ms",
                     "jetty_pool/drain_flush_batch",
                     "jetty_pool/stop_timeout_ms",
                     "probe/source_page_size",
                     "jetty_pool/drain_quarantine_threshold",
                     "probe/business_fault_grace_ms",
                     "probe/max_retired_generations_per_port",
                     "probe/adjacency_policy/param_error_invalidate_threshold",
                     "probe/test/interval_ms",
                     "auto_import/eids_per_device",
                     "native_budget/max_jetty_per_device",
                     "send_pool/jfc_credit_reserve",
                     "quarantine_budget",
                     "tombstone_budget",
                     "jetty_pool/business_min_size",
                     "jetty_pool/business_max_size",
                     "jetty_pool/business_initial_size",
                     "jetty_pool/refill_interval_ms",
                     "probe/recover_success_threshold",
                     "probe/jfc_depth",
                     "probe/handshake/refresh_interval_ms",
                     "probe/handshake/retry_backoff_ms",
                     "probe/handshake/threads",
                     "probe/handshake/timeout_ms",
                     "probe/handshake/withdraw_grace",
                     "probe/interval_ms",
                     "probe/timeout_ms",
                     "probe/backoff_max_ms",
                     "probe/lane_retire_escalation_threshold"})
        expectInvalidOverride(*cfg, key, -1);
    expectInvalidOverride(*cfg, "jetty_pool/business_desired_serving", 65536);
    expectInvalidOverride(*cfg, "jetty_pool/business_min_size", 7);
    expectInvalidOverride(*cfg, "probe/peers", Json::object());
    expectInvalidOverride(*cfg, "probe/adjacency", Json::object());
    for (auto version : {"v1", "v2"}) {
        cfg->set("transports/ub/bootstrap/protocol", version);
        ASSERT_TRUE(select(*cfg).ok());
    }
}
TEST_F(Selection, RejectsIncompletePhysicalPorts) {
    auto cfg = engineConfig(true, true);
    ASSERT_TRUE(select(*cfg).ok());
    auto d = plan.selected.front();
    for (auto member :
         {&DeviceCapabilities::max_send_sge, &DeviceCapabilities::max_recv_sge,
          &DeviceCapabilities::max_remote_sge}) {
        devices = {d};
        devices[0].capabilities.*member = 0;
        EXPECT_FALSE(select(*cfg).ok());
    }
    devices = {d};
    devices[0].capabilities.priority_tp_type_masks = {};
    EXPECT_FALSE(select(*cfg).ok());
    for (auto field : {&DeviceInfo::eid, &DeviceInfo::native_device_name,
                       &DeviceInfo::native_device_path}) {
        devices = {d};
        (devices[0].*field).clear();
        EXPECT_FALSE(select(*cfg).ok());
    }
    devices = {d};
    cfg->set("transports/ub/device_filter", Json::array({d.topology_name}));
    EXPECT_TRUE(select(*cfg).ok());
}
TEST_F(Selection, RejectsQueueBudgetBelowMaximumSlicesAndRcReuse) {
    auto cfg = engineConfig(true, true);
    auto plain = engineConfig(false, false);
    plain->set("transports/ub/trans_mode", "rc");
    plain->set("transports/ub/jetty_reuse/enable", true);
    EXPECT_FALSE(select(*plain).ok());
    UbParams params;
    ASSERT_TRUE(UbParams::FromConfig(*cfg, params).ok());
    params.queue_budget = 1;
    params.max_slices_per_task = 2;
    EXPECT_FALSE(planInstallation(*cfg, params, devices, topology, plan).ok());
    Config c;
    c.set("transports/ub/business_queue_budget", 1);
    EXPECT_FALSE(planInstallation(c, params, devices, topology, plan).ok());
    c.set("transports/ub/queue_budget", 1);
    EXPECT_FALSE(planInstallation(c, params, devices, topology, plan).ok());
    c.set("transports/ub", 42);
    EXPECT_FALSE(planInstallation(c, params, devices, topology, plan).ok());
}
TEST_F(Selection, ValidatesDeclaredEidsAndTopologyVisibility) {
    auto cfg = engineConfig(true, true);
    ASSERT_TRUE(select(*cfg).ok());
    auto d = plan.selected.front(), e = plan.selected.back();
    Json port = {
        {"id", "left"}, {"bind", d.native_device_name}, {"eid", d.eid}};
    Json peer = {{"id", "right"}, {"eid", e.eid}};
    cfg->set("transports/ub/probe/local_ports", Json::array({port}));
    cfg->set("transports/ub/probe/peers/p/ports", Json::array({peer}));
    cfg->set("transports/ub/probe/adjacency/p/left", Json::array({"right"}));
    ASSERT_TRUE(select(*cfg).ok());
    port["eid"] = e.eid;
    expectInvalidOverride(*cfg, "probe/local_ports", Json::array({port}));
    expectInvalidOverride(*cfg, "probe/device_filter",
                          Json::array({d.native_device_name}));
    expectInvalidOverride(*cfg, "probe/local_ports", "left");
    expectInvalidOverride(*cfg, "probe/peers", Json::array({1}));
    expectInvalidOverride(*cfg, "probe/peers/p/ports", "right");
    expectInvalidOverride(*cfg, "probe/adjacency", Json::array({1}));
    expectInvalidOverride(*cfg, "probe/adjacency/p", Json::array({1}));
    expectInvalidOverride(*cfg, "probe/adjacency/p/left", "right");
    peer["id"] = "";
    expectInvalidOverride(*cfg, "probe/peers/p/ports", Json::array({peer}));
    d.active = false;
    devices = {d};
    EXPECT_FALSE(select(*cfg).ok());
    devices.front().active = true;
    topology.clear();
    EXPECT_FALSE(select(*cfg).ok());
    auto invalid = e.eid;
    invalid[4] = '0';
    EXPECT_FALSE(eidScopeForEid(invalid).trusted);
    invalid = e.eid;
    invalid[2] = 'z';
    EXPECT_FALSE(eidScopeForEid(invalid).trusted);
    EXPECT_TRUE(sameEidScope(invalid, d.eid));
    EXPECT_TRUE(sameEidScope(d.eid, invalid));
}

TEST_F(Selection, RejectsWrongJsonTypesWithoutReplacingTheActivePlan) {
    auto cfg = engineConfig(true, true);
    UbParams params;
    ASSERT_TRUE(UbParams::FromConfig(*cfg, params).ok());
    ASSERT_TRUE(select(*cfg).ok());
    const auto initial = plan.selected;
    ASSERT_FALSE(initial.empty());
    auto reject = [&](const std::string& key, const Json& value) {
        SCOPED_TRACE(key + "=" + value.dump());
        Config copy;
        copy.set("transports/ub",
                 cfg->get<Json>("transports/ub", Json::object()));
        copy.set("transports/ub/" + key, value);
        auto status = planInstallation(copy, params, devices, topology, plan);
        EXPECT_TRUE(status.IsInvalidArgument()) << status.ToString();
        EXPECT_TRUE(plan.pool && plan.probe);
        ASSERT_EQ(plan.selected.size(), initial.size());
        EXPECT_EQ(plan.selected.front().eid, initial.front().eid);
    };
    for (const auto* name : {"jetty_pool/enable",
                             "probe/enabled",
                             "physical_only",
                             "jetty_pool/force_disable",
                             "jetty_pool/async_drain",
                             "send_pool/background_refill",
                             "send_pool/background_delete",
                             "jetty_reuse/enable",
                             "bootstrap/protocol",
                             "observability/verbose_events",
                             "probe/test/periodic_all",
                             "probe/test/apply_health",
                             "probe/enforce_adjacency",
                             "probe/device_filter",
                             "auto_import/only_parallel",
                             "require_same_eid_scope",
                             "probe/adjacency_policy/require_same_eid_scope",
                             "jetty_pool/claim/enabled",
                             "probe/stop_on_recovery",
                             "probe/provider",
                             "probe/jfc_mode",
                             "probe/handshake/require_peer_ports"})
        reject(name, Json::object());
    reject("auto_import/only_parallel", "false");
    reject("auto_import/only_parallel", 0);
    const auto& port = initial.front();
    Json identity = {{"native_device_name", port.native_device_name},
                     {"native_device_path", port.native_device_path},
                     {"eid", port.eid},
                     {"eid_index", port.eid_index},
                     {"transport_modes", port.capabilities.transport_modes},
                     {"kind", "physical"}};
    for (auto it = identity.begin(); it != identity.end(); ++it) {
        Json bad = identity;
        bad.erase(it.key());
        reject("device_identities", Json::array({bad}));
    }
    for (const char* kind : {"bonding", "aggregate", "virtual"}) {
        identity["kind"] = kind;
        reject("device_identities", Json::array({identity}));
    }

    Json local = {{"id", "left"}, {"bind", port.native_device_name}};
    Json remote = {{"id", "right"}, {"eid", initial.back().eid}};
    cfg->set("transports/ub/probe/local_ports", Json::array({local}));
    cfg->set("transports/ub/probe/peers/p/ports", Json::array({remote}));
    cfg->set("transports/ub/probe/adjacency/p/left", Json::array({"right"}));
    ASSERT_TRUE(select(*cfg).ok());
    const auto published = plan.selected.front().eid;
    auto invalidPort = [&](const std::string& key, const Json& value) {
        expectInvalidOverride(*cfg, key, value);
        ASSERT_EQ(plan.selected.size(), 1u);
        EXPECT_EQ(plan.selected.front().eid, published);
    };
    for (auto key : {"id", "bind", "eid"}) {
        auto bad = local;
        bad[key] = true;
        invalidPort("probe/local_ports", Json::array({bad}));
    }
    for (auto key : {"id", "eid"}) {
        auto bad = remote;
        bad[key] = true;
        invalidPort("probe/peers/p/ports", Json::array({bad}));
    }
    invalidPort("probe/peers/p", Json::object());
    invalidPort("probe/adjacency/p/left", Json::array({12}));
    invalidPort("probe/adjacency/p", Json{{"missing", Json::array({"right"})}});
    invalidPort("probe/adjacency", Json{{"other", Json::object()}});
}

TEST_F(Selection, RejectsChangedProviderBeforePublishingLogicalDevice) {
    auto cfg = engineConfig(true, false);
    auto install = [&](DeviceInfo device) {
        std::vector<DeviceInfo> snapshot{device};
        UbParams params;
        ASSERT_TRUE(UbParams::FromConfig(*cfg, params).ok());
        auto api = createDefaultUrmaAdapter();
        ASSERT_TRUE(api->initialize().ok());
        ReliabilityBinding binding;
        auto status = binding.install(*cfg, params, topology, snapshot, api);
        EXPECT_TRUE(status.IsDeviceNotFound()) << status.ToString();
        EXPECT_FALSE(binding.provider);
        EXPECT_TRUE(binding.release(api).ok());
        EXPECT_EQ(fake::state.live, 0);
    };
    auto changed = devices.back();
    changed.native_device_path += "-old";
    install(changed);
    changed = devices.back();
    changed.capabilities.transport_modes |= kUrmaTransportModeRc;
    install(changed);
}

TEST_F(Selection, SlowRefreshUsesGraceBeforeWithdrawal) {
    using namespace std::chrono_literals;
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    Side client, store;
    ASSERT_NO_FATAL_FAILURE(open(client, 1, 1));
    ASSERT_NO_FATAL_FAILURE(open(store, 1, LOCAL_SEGMENT_ID));
    UbBootstrapDesc request, response;
    ASSERT_TRUE(
        client.endpoint->makeBootstrapDesc("client", "a", "b", 1, request)
            .ok());
    ASSERT_TRUE(store.endpoint->bind(request).ok());
    ASSERT_TRUE(
        store.endpoint->makeBootstrapDesc("store", "b", "a", 1, response).ok());
    ASSERT_TRUE(client.endpoint->bind(response).ok());
    ASSERT_TRUE(client.endpoint->ready());

    int attempts = 0;
    std::promise<void> withdrawn;
    PeerControl control;
    ASSERT_TRUE(control.start(1, 1, 30000, 1, 2, 2));
    auto exchange = [&](const UbEndpointPtr& ep) {
        EXPECT_EQ(ep, client.endpoint);
        if (++attempts == 1) {
            // A successful response beyond the 2 ms deadline counts as one
            // miss.
            std::this_thread::sleep_for(10ms);
            return Status::OK();
        }
        return Status::RpcServiceError("peer unavailable");
    };
    auto withdraw = [&](const UbEndpointPtr& ep) {
        EXPECT_EQ(ep, client.endpoint);
        withdrawn.set_value();
    };
    ASSERT_TRUE(control.request(client.endpoint, exchange, withdraw).ok());
    EXPECT_EQ(withdrawn.get_future().wait_for(2s), std::future_status::ready);
    control.stop();
    EXPECT_EQ(attempts, 2);
}

TEST(PeerControl, ExpiredQueuedJobReleasesCapacityBeforeWorkerReturns) {
    using namespace std::chrono_literals;
    auto endpoint = [](SegmentID id) {
        return std::make_shared<UbEndpoint>(UbEndpointKey{0, id, 0, "peer"},
                                            nullptr, nullptr, 1);
    };
    auto first = endpoint(1), expired = endpoint(2), next = endpoint(3);
    std::promise<void> entered, release, completed;
    auto gate = release.get_future();
    PeerControl control;
    ASSERT_TRUE(control.start(2, 1, 30000, 1, 5000, 1));
    auto exchange = [&](const UbEndpointPtr& ep) {
        if (ep == first) {
            entered.set_value();
            gate.wait();
        } else {
            EXPECT_EQ(ep, next);
            completed.set_value();
        }
        return Status::OK();
    };
    auto withdraw = [](const UbEndpointPtr&) {
        ADD_FAILURE() << "Unexpected withdrawal";
    };
    EXPECT_TRUE(control.request(first, exchange, withdraw).IsTooManyRequests());
    EXPECT_EQ(entered.get_future().wait_for(2s), std::future_status::ready);
    EXPECT_TRUE(
        control.request(expired, exchange, withdraw).IsTooManyRequests());
    expired.reset();
    EXPECT_TRUE(control.request(next, exchange, withdraw).IsTooManyRequests());
    release.set_value();
    EXPECT_EQ(completed.get_future().wait_for(2s), std::future_status::ready);
    control.stop();
}

// Hold the only worker inside the RPC until stop() has closed admission.
// A late failure must neither withdraw the endpoint nor start another RPC.
TEST(PeerControl, StopDiscardsAnInFlightExchange) {
    using namespace std::chrono_literals;
    auto endpoint = std::make_shared<UbEndpoint>(UbEndpointKey{0, 1, 0, "peer"},
                                                 nullptr, nullptr, 1);
    std::promise<void> entered, release;
    auto gate = release.get_future();
    PeerControl control;
    ASSERT_TRUE(control.start(1, 1, 1000, 100, 5000, 1));
    auto exchange = [&](const UbEndpointPtr&) {
        entered.set_value();
        gate.wait();
        return Status::RpcServiceError("late failure");
    };
    auto withdraw = [](const UbEndpointPtr&) {
        ADD_FAILURE() << "Withdrawal after stop";
    };
    EXPECT_TRUE(
        control.request(endpoint, exchange, withdraw).IsTooManyRequests());
    EXPECT_EQ(entered.get_future().wait_for(2s), std::future_status::ready);
    std::thread stopper([&] { control.stop(); });
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    bool stopped = false;
    do {
        stopped =
            control.request(endpoint, exchange, withdraw).IsInvalidArgument();
        if (!stopped) std::this_thread::yield();
    } while (!stopped && std::chrono::steady_clock::now() < deadline);
    release.set_value();
    stopper.join();
    EXPECT_TRUE(stopped);
}

TEST(PeerControl, ColdFailureCacheEvictsTheOldPeerAtCapacity) {
    using namespace std::chrono_literals;
    auto makeEndpoint = [](SegmentID id) {
        return std::make_shared<UbEndpoint>(UbEndpointKey{0, id, 0, "peer"},
                                            nullptr, nullptr, 1);
    };
    PeerControl control;
    ASSERT_TRUE(control.start(1, 1, 30000, 1000, 5000, 1));
    for (auto id : {1, 2}) {
        auto endpoint = makeEndpoint(id);
        auto withdrawn = std::make_shared<std::promise<void>>();
        auto fail = [](const UbEndpointPtr&) {
            return Status::DeviceNotFound("unreachable");
        };
        auto withdraw = [withdrawn](const UbEndpointPtr&) {
            withdrawn->set_value();
        };
        ASSERT_TRUE(
            control.request(endpoint, fail, withdraw).IsTooManyRequests());
        ASSERT_EQ(withdrawn->get_future().wait_for(2s),
                  std::future_status::ready);
    }
    auto retry = [](const UbEndpointPtr&) { return Status::OK(); };
    auto withdraw = [](const UbEndpointPtr&) {
        ADD_FAILURE() << "Unexpected withdrawal";
    };
    EXPECT_TRUE(
        control.request(makeEndpoint(2), retry, withdraw).IsDeviceNotFound());
    EXPECT_TRUE(
        control.request(makeEndpoint(1), retry, withdraw).IsTooManyRequests());
    control.stop();
}

TEST_F(Selection, PhysicalOnlyInstallKeepsTheOriginalProvider) {
    auto cfg = engineConfig(false, false);
    cfg->set("transports/ub/physical_only", true);
    auto api = createDefaultUrmaAdapter();
    auto original = api;
    UbParams params;
    ASSERT_TRUE(UbParams::FromConfig(*cfg, params).ok());
    ASSERT_TRUE(api->initialize().ok());
    ReliabilityBinding binding;
    ASSERT_TRUE(binding.install(*cfg, params, topology, devices, api).ok());
    EXPECT_EQ(api, original);
    EXPECT_FALSE(binding.provider);
    EXPECT_TRUE(binding.physical.empty());
    EXPECT_EQ(devices.size(), 2u);
    for (const auto& d : devices) EXPECT_FALSE(isBondingDevice(d));
    EXPECT_TRUE(binding.release(api).ok());
}

TEST_F(Selection, RechecksPhysicalCapabilitiesAfterDiscovery) {
    for (auto failure : {fake::Failure::kPortDown, fake::Failure::kNoReceiveSge,
                         fake::Failure::kNoCtp}) {
        ASSERT_EQ(fake::state.live, 0);
        fake::state = {};
        auto cfg = engineConfig(true, false);
        auto snapshot = devices;
        auto api = createDefaultUrmaAdapter();
        UbParams params;
        ASSERT_TRUE(UbParams::FromConfig(*cfg, params).ok());
        ASSERT_TRUE(api->initialize().ok());
        ReliabilityBinding binding;
        fake::state.failure = failure;
        auto status = binding.install(*cfg, params, topology, snapshot, api);
        EXPECT_EQ(fake::state.failure, fake::Failure::kNone);
        if (failure == fake::Failure::kNoCtp) {
            EXPECT_TRUE(status.IsInvalidArgument()) << status.ToString();
        } else {
            EXPECT_TRUE(status.IsDeviceNotFound()) << status.ToString();
        }
        EXPECT_FALSE(binding.provider);
        EXPECT_EQ(snapshot.size(), devices.size());
        EXPECT_TRUE(binding.release(api).ok());
        EXPECT_EQ(fake::state.live, 0);
    }
}

TEST_F(Selection, PhysicalLimitsAndRetainedContextsSurviveReleaseRetry) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    auto cfg = engineConfig(true, true);
    cfg->set("transports/ub/probe/enforce_adjacency", false);
    cfg->set("transports/ub/observability/verbose_events", true);
    UbParams params;
    auto api = createDefaultUrmaAdapter();
    auto original = api;
    ASSERT_TRUE(UbParams::FromConfig(*cfg, params).ok());
    ASSERT_TRUE(api->initialize().ok());
    ReliabilityBinding binding;
    fake::state.asymmetric_limits = true;
    auto status = binding.install(*cfg, params, topology, devices, api);
    fake::state.asymmetric_limits = false;
    ASSERT_TRUE(status.ok()) << status.ToString();
    ASSERT_EQ(devices.size(), 1u);
    EXPECT_EQ(devices.front().capabilities.max_read_size, 4096u);
    EXPECT_EQ(devices.front().capabilities.max_write_size, 8192u);
    ASSERT_EQ(binding.physical.size(), 2u);
    auto retained = binding.physical.back();
    EXPECT_TRUE(binding.release(api).IsTooManyRequests());
    EXPECT_EQ(api, original);
    ASSERT_FALSE(binding.physical.empty());
    EXPECT_EQ(binding.physical.back(), retained);
    retained.reset();
    EXPECT_TRUE(binding.release(api).ok());
    EXPECT_EQ(fake::state.live, 0);
}

TEST_F(Selection, DeclaredPortMustOpenEvenWhenAnotherPortIsAvailable) {
    auto cfg = engineConfig(true, true);
    ASSERT_TRUE(select(*cfg).ok());
    auto ports = plan.selected;
    ASSERT_EQ(ports.size(), 2u);
    ports.back().eid = "0000:0000:0000:0000:0000:0000:0000:abcd";
    cfg->set("transports/ub/probe/local_ports",
             Json::array({"udma1", "udma2"}));
    cfg->set("transports/ub/probe/peers/p/ports",
             Json::array({Json{{"id", "r"}, {"eid", ports.front().eid}}}));
    for (auto name : {"udma1", "udma2"})
        cfg->set(std::string("transports/ub/probe/adjacency/p/") + name,
                 Json::array({"r"}));
    UbParams params;
    ASSERT_TRUE(UbParams::FromConfig(*cfg, params).ok());
    auto api = createDefaultUrmaAdapter();
    ASSERT_TRUE(api->initialize().ok());
    ReliabilityBinding binding;
    auto status = binding.install(*cfg, params, topology, ports, api);
    EXPECT_TRUE(status.IsDeviceNotFound()) << status.ToString();
    EXPECT_FALSE(binding.provider);
    EXPECT_TRUE(binding.release(api).ok());
    EXPECT_EQ(fake::state.live, 0);
}

TEST_F(Selection, RejectsIdentityCollisionsAndBondingMasqueradingAsPhysical) {
    auto cfg = engineConfig(true, false);
    auto check = [&](const DeviceInfo& d) {
        const Json record = {
            {"kind", "physical"},
            {"native_device_name", d.native_device_name},
            {"native_device_path", d.native_device_path},
            {"eid", d.eid},
            {"eid_index", d.eid_index},
            {"transport_modes", d.capabilities.transport_modes}};
        expectInvalidOverride(*cfg, "device_identities", Json::array({record}));
    };
    check(devices.front());
    auto physical = devices.back();
    devices = {physical, physical};
    check(physical);
    for (auto field : {&DeviceInfo::native_device_name,
                       &DeviceInfo::native_device_path, &DeviceInfo::eid}) {
        devices = {physical};
        (devices.front().*field).clear();
        check(devices.front());
    }
}

TEST_F(Selection, ProbeOnlyAllowsAnUnambiguousPhysicalDefault) {
    auto cfg = engineConfig(false, false);
    cfg->set("transports/ub/probe/enabled", true);
    devices.erase(devices.begin());
    ASSERT_TRUE(select(*cfg).ok());
    EXPECT_TRUE(plan.probe && !plan.pool);
    EXPECT_EQ(plan.selected.size(), devices.size());
    cfg->set("transports/ub/probe/local_ports",
             Json::array({Json{{"id", "first"}, {"bind", "udma1"}},
                          Json{{"id", "alias"}, {"bind", "udma1:eid0"}}}));
    cfg->set(
        "transports/ub/probe/peers/p/ports",
        Json::array({Json{{"id", "remote"}, {"eid", devices.front().eid}}}));
    cfg->set("transports/ub/probe/adjacency/p/first", Json::array({"remote"}));
    cfg->set("transports/ub/probe/adjacency/p/alias", Json::array({"remote"}));
    auto status = select(*cfg);
    EXPECT_TRUE(status.IsInvalidArgument());
    EXPECT_NE(status.ToString().find("duplicate physical port"),
              std::string::npos);
}

TEST_F(Selection, PartialBindingRefreshesEarlyAndPermanentFailureWithdraws) {
    using namespace std::chrono_literals;
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    Side client, store;
    ASSERT_NO_FATAL_FAILURE(open(client, 1, 1));
    ASSERT_NO_FATAL_FAILURE(open(store, 1, LOCAL_SEGMENT_ID));
    UbBootstrapDesc request, response;
    ASSERT_TRUE(
        client.endpoint->makeBootstrapDesc("client", "a", "b", 1, request)
            .ok());
    ASSERT_TRUE(store.endpoint->bind(request).ok());
    ASSERT_TRUE(
        store.endpoint->makeBootstrapDesc("store", "b", "a", 1, response).ok());
    // Three of the four pairs can be used while the fourth awaits refresh.
    fake::state.import_errors[{1, 3}] = EIO;
    auto status = client.endpoint->bind(response);
    fake::state.import_errors.clear();
    ASSERT_TRUE(status.ok()) << status.ToString();
    ASSERT_TRUE(client.endpoint->ready());
    const auto jets = client.endpoint->jetties();
    ASSERT_EQ(jets.size(), 1u);
    auto* pooled = dynamic_cast<PooledJetty*>(jets[0].get());
    ASSERT_NE(pooled, nullptr);
    ASSERT_TRUE(pooled->incomplete_paths.load());
    int attempts = 0;
    std::promise<void> withdrawn;
    PeerControl control;
    ASSERT_TRUE(control.start(1, 1, 30000, 1, 5000, 3));
    auto exchange = [&](const UbEndpointPtr& ep) {
        EXPECT_EQ(ep, client.endpoint);
        if (++attempts == 1) return Status::OK();
        // Unlike transient RPC errors, an invalid response has no grace period.
        return Status::InvalidArgument("invalid refresh");
    };
    auto withdraw = [&](const UbEndpointPtr& ep) {
        EXPECT_EQ(ep, client.endpoint);
        withdrawn.set_value();
    };
    EXPECT_TRUE(control.request(client.endpoint, exchange, withdraw).ok());
    EXPECT_EQ(withdrawn.get_future().wait_for(3s), std::future_status::ready);
    control.stop();
    EXPECT_EQ(attempts, 2);
}

TEST(PeerControl, WorkerSkipsExpiredAndRetiredJobsBeforeNextExchange) {
    using namespace std::chrono_literals;
    auto endpoint = [](SegmentID id) {
        return std::make_shared<UbEndpoint>(UbEndpointKey{0, id, 0, "peer"},
                                            nullptr, nullptr, 1);
    };
    auto first = endpoint(1), expired = endpoint(2), retired = endpoint(3),
         last = endpoint(4);
    std::promise<void> entered, release, completed;
    auto gate = release.get_future();
    PeerControl control;
    ASSERT_TRUE(control.start(4, 1, 30000, 1, 5000, 1));
    auto exchange = [&](const UbEndpointPtr& ep) {
        if (ep == first) {
            entered.set_value();
            gate.wait();
        } else if (ep == last) {
            completed.set_value();
        } else {
            ADD_FAILURE() << "Obsolete endpoint reached the provider";
        }
        return Status::OK();
    };
    auto withdraw = [](const UbEndpointPtr&) {
        ADD_FAILURE() << "Unexpected withdrawal";
    };
    EXPECT_TRUE(control.request(first, exchange, withdraw).IsTooManyRequests());
    EXPECT_EQ(entered.get_future().wait_for(2s), std::future_status::ready);
    for (const auto& ep : {expired, retired, last})
        EXPECT_TRUE(
            control.request(ep, exchange, withdraw).IsTooManyRequests());
    expired.reset();
    EXPECT_TRUE(retired->retire().ok());
    release.set_value();
    EXPECT_EQ(completed.get_future().wait_for(2s), std::future_status::ready);
    control.stop();
}

}  // namespace
}  // namespace mooncake::tent::ub
