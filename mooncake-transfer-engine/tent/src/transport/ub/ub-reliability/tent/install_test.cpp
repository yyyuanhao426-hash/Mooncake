// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "install.h"
#include "../tests/fake_urma.h"
#include "tent/transfer_engine.h"
#include "tent/transport/ub/device_selection.h"
#include "tent/transport/ub/endpoint.h"
#include <cstdlib>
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

struct Switches {
    bool pool, probe, declared;
};

class DefaultLoader : public ::testing::TestWithParam<Switches> {};

TEST_P(DefaultLoader, DiscoversPhysicalPortsAndTransfersThroughDefaultFactory) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    fake::state.loopback = true;
    auto [pool, probe, declared] = GetParam();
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
                                           Switches{true, true, true}));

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
};

TEST_F(Selection, PooledBootstrapSharesTargetsAcrossDifferentSendPoolSizes) {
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
    auto open = [&](Side& side, uint32_t count, SegmentID peer) {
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
    };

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

TEST_F(Selection, DeclaredScopeMatchesTwoGroupsAndLowByteOfThird) {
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
    for (const std::string prefix : {"FE80:1234:ab3F", "fe80:1234:003e",
                                     "fe81:1234:003f", "fe80:1235:003f"}) {
        cfg->set(
            "transports/ub/probe/peers/p/ports",
            Json::array({Json{{"id", "r"},
                              {"eid", prefix + ":0000:0000:0000:0000:0002"}}}));
        EXPECT_EQ(select(*cfg).ok(), prefix == "FE80:1234:ab3F") << prefix;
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
    record["eid_index"] = 33;
    cfg->set("transports/ub/device_identities", Json::array({record}));
    EXPECT_FALSE(select(*cfg).ok());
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

}  // namespace
}  // namespace mooncake::tent::ub
