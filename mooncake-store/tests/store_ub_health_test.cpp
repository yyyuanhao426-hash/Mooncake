// Unit tests for the Store UB health report contract: the JSON codec, the
// leader-side truth table and the isolation decision.
//
// No etcd, master process, clock or UB hardware is needed: everything here is
// pure. Design: docs/analyze/store-ub-health-isolation-design.md §3.2/§4.2/§9.

#include "cvm/store_ub_health.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <vector>

#include "cvm/cvm_keys.h"

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

namespace mooncake::test {
namespace {

using cvm::EvaluateStoreUbHealth;
using cvm::kUbPortStateDegraded;
using cvm::kUbPortStateDown;
using cvm::kUbPortStateUnknown;
using cvm::kUbPortStateUp;
using cvm::StoreUbHealthReport;
using cvm::UbHealthState;
using cvm::UbPortReportEntry;
using cvm::WantStoreSegmentIsolated;

UbPortReportEntry Port(std::string entity, uint32_t port, std::string state) {
    UbPortReportEntry entry;
    entry.entity = std::move(entity);
    entry.port = port;
    entry.state = std::move(state);
    return entry;
}

// The real-machine steady state (log.md §5.1): 16 ports, up=8 down=8.
StoreUbHealthReport SteadyStateReport() {
    StoreUbHealthReport report;
    report.store_instance_id = "store-uuid";
    report.report_ts_ms = 1766726400000;
    report.ports_generation = 7;
    for (uint32_t port = 1; port <= 16; ++port) {
        report.ports.push_back(Port("00001", port,
                                    port % 2 == 0
                                        ? std::string(kUbPortStateDown)
                                        : std::string(kUbPortStateUp)));
    }
    report.ports_total = static_cast<uint32_t>(report.ports.size());
    return report;
}

StoreUbHealthReport AllPortsDownReport() {
    StoreUbHealthReport report = SteadyStateReport();
    for (auto& entry : report.ports)
        entry.state = std::string(kUbPortStateDown);
    return report;
}

// ---- key layout -----------------------------------------------------------

TEST(StoreUbHealthKeyTest, HealthKeyIsASiblingOfStoreRegistrations) {
    EXPECT_EQ(cvm::StoreUbHealthKey("ns", "10.0.0.1:50051"),
              "/cvm/ns/store_ub_health/10.0.0.1:50051");
    // §1.4: it must never live below stores/, whose keys are all parsed as
    // registrations by LoadActiveStoreRegistrations.
    EXPECT_EQ(cvm::StoreUbHealthPrefix("ns").rfind(
                  cvm::StoreRegistrationPrefix("ns"), 0),
              std::string::npos);
    // The endpoint is kept verbatim, punctuation included.
    EXPECT_EQ(cvm::StoreUbHealthKey("ns", "[::1]:50051"),
              "/cvm/ns/store_ub_health/[::1]:50051");
}

// ---- codec ----------------------------------------------------------------

TEST(StoreUbHealthCodecTest, RoundTripPreservesEveryField) {
    const auto report = SteadyStateReport();
    std::string json;
    ASSERT_TRUE(cvm::SerializeStoreUbHealthReport(report, json));

    StoreUbHealthReport parsed;
    ASSERT_TRUE(cvm::ParseStoreUbHealthReport(json, parsed));
    EXPECT_EQ(parsed.store_instance_id, report.store_instance_id);
    EXPECT_EQ(parsed.report_ts_ms, report.report_ts_ms);
    EXPECT_EQ(parsed.ports_generation, report.ports_generation);
    EXPECT_EQ(parsed.ports_total, report.ports_total);
    ASSERT_EQ(parsed.ports.size(), report.ports.size());
    for (size_t i = 0; i < report.ports.size(); ++i) {
        EXPECT_EQ(parsed.ports[i].entity, report.ports[i].entity);
        EXPECT_EQ(parsed.ports[i].port, report.ports[i].port);
        EXPECT_EQ(parsed.ports[i].state, report.ports[i].state);
    }
}

TEST(StoreUbHealthCodecTest, EachPortCarriesExactlyThreeFields) {
    std::string json;
    ASSERT_TRUE(cvm::SerializeStoreUbHealthReport(SteadyStateReport(), json));

    Json::Value root;
    Json::CharReaderBuilder reader;
    std::string errors;
    std::istringstream stream(json);
    ASSERT_TRUE(Json::parseFromStream(reader, stream, &root, &errors));
    ASSERT_TRUE(root.isObject());
    EXPECT_EQ(root["store_instance_id"].asString(), "store-uuid");
    EXPECT_EQ(root["ports_total"].asUInt(), 16u);
    ASSERT_TRUE(root["ports"].isArray());
    ASSERT_EQ(root["ports"].size(), 16u);
    for (const auto& item : root["ports"]) {
        // §3.2: identity + state only; hardware detail stays in store logs.
        EXPECT_EQ(item.getMemberNames().size(), 3u);
        EXPECT_TRUE(item["entity"].isString());
        EXPECT_TRUE(item["port"].isIntegral());
        EXPECT_TRUE(item["state"].isString());
    }
}

TEST(StoreUbHealthCodecTest, ParseRejectsMalformedReports) {
    StoreUbHealthReport parsed;
    const auto rejects = [&parsed](const std::string& json) {
        return !cvm::ParseStoreUbHealthReport(json, parsed);
    };
    EXPECT_TRUE(rejects(""));
    EXPECT_TRUE(rejects("not json"));
    EXPECT_TRUE(rejects("[]"));
    // store_instance_id and ports are required.
    EXPECT_TRUE(rejects(R"({"ports":[]})"));
    EXPECT_TRUE(rejects(R"({"store_instance_id":"s"})"));
    // A malformed port entry fails the whole report: dropping it silently
    // could hide the only port that is up.
    EXPECT_TRUE(rejects(
        R"({"store_instance_id":"s","ports":[{"entity":"00001","port":1}]})"));
    EXPECT_TRUE(rejects(
        R"({"store_instance_id":"s","ports":[{"entity":"00001","port":1,"state":"up"},"
        R"({"entity":"00001","port":2}]})"));
    EXPECT_TRUE(rejects(
        R"({"store_instance_id":"s","ports":[{"entity":"00001","port":-1,"state":"up"}]})"));
    EXPECT_TRUE(rejects(
        R"({"store_instance_id":"s","ports":[{"entity":"00001","port":"1","state":"up"}]})"));
    EXPECT_TRUE(rejects(
        R"({"store_instance_id":"s","ports":[{"entity":1,"port":1,"state":"up"}]})"));
    EXPECT_TRUE(rejects(
        R"({"store_instance_id":"s","ports":[{"entity":"00001","port":4294967296,"state":"up"}]})"));
    EXPECT_TRUE(rejects(R"({"store_instance_id":7,"ports":[]})"));
    // Optional scalars must be integral when present.
    EXPECT_TRUE(rejects(
        R"({"store_instance_id":"s","ports":[],"ports_generation":-1})"));
    EXPECT_TRUE(
        rejects(R"({"store_instance_id":"s","ports":[],"ports_total":"16"})"));
}

TEST(StoreUbHealthCodecTest, ParseToleratesUnknownFieldsAndMissingOptionals) {
    // A newer store may add fields; an older leader must still read it.
    StoreUbHealthReport parsed;
    ASSERT_TRUE(cvm::ParseStoreUbHealthReport(
        R"({"store_instance_id":"s","ports":[{"entity":"00001","port":1,"state":"up",)"
        R"("phy":1,"future":true}],"firmware":"6.0.23.17"})",
        parsed));
    EXPECT_EQ(parsed.store_instance_id, "s");
    EXPECT_EQ(parsed.report_ts_ms, 0);
    EXPECT_EQ(parsed.ports_generation, 0u);
    ASSERT_EQ(parsed.ports.size(), 1u);
    EXPECT_EQ(parsed.ports[0].state, "up");
    // ports_total is informational and derived when absent.
    EXPECT_EQ(parsed.ports_total, 1u);
}

// ---- truth table (§4.2) ---------------------------------------------------

TEST(StoreUbHealthTruthTableTest, OneUpPortIsHealthy) {
    EXPECT_EQ(EvaluateStoreUbHealth(SteadyStateReport()),
              UbHealthState::kHealthy);

    StoreUbHealthReport one_up;
    one_up.ports = {Port("00001", 1, std::string(kUbPortStateDown)),
                    Port("00001", 2, std::string(kUbPortStateUp)),
                    Port("00001", 3, std::string(kUbPortStateDown))};
    EXPECT_EQ(EvaluateStoreUbHealth(one_up), UbHealthState::kHealthy);
}

TEST(StoreUbHealthTruthTableTest, UpZeroWithDownPortsIsAllDown) {
    EXPECT_EQ(EvaluateStoreUbHealth(AllPortsDownReport()),
              UbHealthState::kAllDown);

    // degraded (phy up, DL down) counts as down, not as up.
    StoreUbHealthReport degraded_only;
    degraded_only.ports = {Port("00001", 1, std::string(kUbPortStateDegraded)),
                           Port("00001", 2, std::string(kUbPortStateDegraded))};
    EXPECT_EQ(EvaluateStoreUbHealth(degraded_only), UbHealthState::kAllDown);

    // One unknown port does not rescue an otherwise all-down store.
    StoreUbHealthReport down_plus_unknown;
    down_plus_unknown.ports = {
        Port("00001", 1, std::string(kUbPortStateDown)),
        Port("00001", 2, std::string(kUbPortStateUnknown))};
    EXPECT_EQ(EvaluateStoreUbHealth(down_plus_unknown),
              UbHealthState::kAllDown);
}

TEST(StoreUbHealthTruthTableTest, AllUnknownIsAmbiguousNotAFault) {
    StoreUbHealthReport unknown_only;
    unknown_only.ports = {Port("00001", 1, std::string(kUbPortStateUnknown)),
                          Port("00001", 2, std::string(kUbPortStateUnknown))};
    EXPECT_EQ(EvaluateStoreUbHealth(unknown_only), UbHealthState::kAmbiguous);

    // No ports at all (e.g. a store that cannot observe UB) is ambiguous too.
    StoreUbHealthReport empty;
    EXPECT_EQ(EvaluateStoreUbHealth(empty), UbHealthState::kAmbiguous);

    // A state spelling this leader does not know must never isolate on its
    // own, and must not hide an up port either.
    StoreUbHealthReport future_states;
    future_states.ports = {Port("00001", 1, "training"),
                           Port("00001", 2, "training")};
    EXPECT_EQ(EvaluateStoreUbHealth(future_states), UbHealthState::kAmbiguous);
    future_states.ports.push_back(
        Port("00001", 3, std::string(kUbPortStateUp)));
    EXPECT_EQ(EvaluateStoreUbHealth(future_states), UbHealthState::kHealthy);
}

// ---- isolation decision (§4.1) --------------------------------------------

TEST(StoreUbHealthDecisionTest, DeadLeaseAlwaysIsolates) {
    for (const auto ub : {UbHealthState::kNoReport, UbHealthState::kHealthy,
                          UbHealthState::kAllDown, UbHealthState::kAmbiguous}) {
        EXPECT_TRUE(WantStoreSegmentIsolated(/*lease_live=*/false,
                                             /*current_isolated=*/false, ub))
            << cvm::UbHealthStateName(ub);
    }
}

TEST(StoreUbHealthDecisionTest, LiveLeaseFollowsTheUbEvidence) {
    EXPECT_TRUE(WantStoreSegmentIsolated(true, false, UbHealthState::kAllDown));
    EXPECT_FALSE(WantStoreSegmentIsolated(true, true, UbHealthState::kHealthy));
    // Old store / rolling upgrade: no report means the pure lease path.
    EXPECT_FALSE(
        WantStoreSegmentIsolated(true, true, UbHealthState::kNoReport));
}

TEST(StoreUbHealthDecisionTest, AmbiguousKeepsTheCurrentFlag) {
    // INV-2: observation failure neither isolates nor recovers.
    EXPECT_FALSE(
        WantStoreSegmentIsolated(true, false, UbHealthState::kAmbiguous));
    EXPECT_TRUE(
        WantStoreSegmentIsolated(true, true, UbHealthState::kAmbiguous));
}

}  // namespace
}  // namespace mooncake::test
