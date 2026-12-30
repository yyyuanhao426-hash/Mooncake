// Copyright (c) 2026 Mooncake Authors.
//
// Unit tests for UbHealthReporter (design §3,
// docs/analyze/store-ub-health-isolation-design.md §9).
//
// No etcd, UB hardware or store runtime: the port table and the etcd write are
// injected, so the payload, the generation counter and the failure behavior are
// all observable here.

#include "ub/ub_health_reporter.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <cstdlib>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

#include "cvm/store_ub_health.h"

namespace mooncake {
namespace {

using cvm::StoreUbHealthReport;

UbPortRecord Record(std::string entity, uint16_t port_id, UbPortState state,
                    uint64_t state_seq) {
    UbPortRecord record;
    record.entity = std::move(entity);
    record.port_id = port_id;
    record.state = state;
    record.state_seq = state_seq;
    return record;
}

struct PutCall {
    std::string key;
    std::string value;
    int64_t lease_id{0};
};

class FakeSink {
   public:
    bool operator()(const std::string& key, const std::string& value,
                    int64_t lease_id) {
        calls.push_back({key, value, lease_id});
        if (throw_on_put) throw std::runtime_error("etcd exploded");
        if (fail_keys.count(key) > 0) return false;
        return succeed;
    }

    std::vector<PutCall> calls;
    bool succeed = true;
    bool throw_on_put = false;
    // Keys whose write fails while the others succeed.
    std::set<std::string> fail_keys;
};

class UbHealthReporterTest : public ::testing::Test {
   protected:
    void TearDown() override { ::unsetenv("MC_UB_HEALTH_REPORT"); }

    UbHealthReporter MakeReporter(bool enabled = true) {
        UbHealthReporterConfig config;
        config.enabled = enabled;
        return UbHealthReporter(
            config,
            [this] {
                ++snapshot_calls;
                if (throw_on_snapshot) throw std::runtime_error("no sysfs");
                return ports;
            },
            [this](const std::string& key, const std::string& value,
                   int64_t lease_id) { return sink(key, value, lease_id); });
    }

    StoreUbHealthReport ParseLastValue() const {
        EXPECT_FALSE(sink.calls.empty());
        StoreUbHealthReport report;
        EXPECT_TRUE(
            cvm::ParseStoreUbHealthReport(sink.calls.back().value, report));
        return report;
    }

    std::vector<UbPortRecord> ports;
    FakeSink sink;
    int snapshot_calls = 0;
    bool throw_on_snapshot = false;
};

const std::vector<std::string> kEndpoints = {"10.0.0.1:50051"};

// ---- payload --------------------------------------------------------------

TEST_F(UbHealthReporterTest, WritesOneKeyPerEndpointFromASingleSnapshot) {
    ports = {Record("00001", 1, UbPortState::kUp, 1),
             Record("00001", 2, UbPortState::kDown, 1)};
    auto reporter = MakeReporter();

    EXPECT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 42), 1u);
    ASSERT_EQ(sink.calls.size(), 1u);
    EXPECT_EQ(sink.calls[0].key, "/cvm/ns/store_ub_health/10.0.0.1:50051");
    EXPECT_EQ(sink.calls[0].lease_id, 42);
    EXPECT_EQ(snapshot_calls, 1);

    const auto report = ParseLastValue();
    EXPECT_EQ(report.store_instance_id, "store-uuid");
    EXPECT_EQ(report.ports_total, 2u);
    EXPECT_GT(report.report_ts_ms, 0);
    ASSERT_EQ(report.ports.size(), 2u);
    EXPECT_EQ(report.ports[0].entity, "00001");
    EXPECT_EQ(report.ports[0].port, 1u);
    EXPECT_EQ(report.ports[0].state, "up");
    EXPECT_EQ(report.ports[1].port, 2u);
    EXPECT_EQ(report.ports[1].state, "down");
}

TEST_F(UbHealthReporterTest, EveryEndpointGetsTheSamePayload) {
    ports = {Record("00001", 1, UbPortState::kUp, 1)};
    auto reporter = MakeReporter();

    EXPECT_EQ(reporter.ReportOnce("ns", {"a:1", "b:2", "c:3"}, "store-uuid", 7),
              3u);
    ASSERT_EQ(sink.calls.size(), 3u);
    EXPECT_EQ(sink.calls[0].key, "/cvm/ns/store_ub_health/a:1");
    EXPECT_EQ(sink.calls[1].key, "/cvm/ns/store_ub_health/b:2");
    EXPECT_EQ(sink.calls[2].key, "/cvm/ns/store_ub_health/c:3");
    EXPECT_EQ(sink.calls[0].value, sink.calls[1].value);
    EXPECT_EQ(sink.calls[1].value, sink.calls[2].value);
    // One snapshot serves all endpoints.
    EXPECT_EQ(snapshot_calls, 1);
}

TEST_F(UbHealthReporterTest, StatesUseTheWireSpellings) {
    ports = {Record("00001", 1, UbPortState::kUp, 1),
             Record("00001", 2, UbPortState::kDown, 1),
             Record("00001", 3, UbPortState::kDegraded, 1),
             Record("00001", 4, UbPortState::kUnknown, 1)};
    auto reporter = MakeReporter();
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);

    const auto report = ParseLastValue();
    ASSERT_EQ(report.ports.size(), 4u);
    EXPECT_EQ(report.ports[0].state, "up");
    EXPECT_EQ(report.ports[1].state, "down");
    EXPECT_EQ(report.ports[2].state, "degraded");
    EXPECT_EQ(report.ports[3].state, "unknown");
}

TEST_F(UbHealthReporterTest, OverwritesEveryCycleEvenWhenNothingChanged) {
    ports = {Record("00001", 1, UbPortState::kUp, 1)};
    auto reporter = MakeReporter();

    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    const auto first = ParseLastValue();
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    const auto second = ParseLastValue();

    // Self-healing overwrite: a lost write is repaired by the next cycle, so
    // the key is rewritten even though the port table did not change.
    EXPECT_EQ(sink.calls.size(), 2u);
    EXPECT_EQ(first.ports_generation, second.ports_generation);
    EXPECT_EQ(first.ports.size(), second.ports.size());
}

TEST_F(UbHealthReporterTest, UsesTheCurrentLeaseAfterARebuild) {
    ports = {Record("00001", 1, UbPortState::kUp, 1)};
    auto reporter = MakeReporter();

    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 100), 1u);
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 200), 1u);
    EXPECT_EQ(sink.calls[0].lease_id, 100);
    EXPECT_EQ(sink.calls[1].lease_id, 200);
}

// ---- ports_generation -----------------------------------------------------

TEST_F(UbHealthReporterTest, GenerationCountsEveryChangeNotJustTheMaximum) {
    // Port A has a high state_seq, port B a low one; only B changes. A
    // seq_max-based generation would not move at all (§3.2).
    ports = {Record("00001", 1, UbPortState::kDown, 5),
             Record("00001", 2, UbPortState::kUp, 1)};
    auto reporter = MakeReporter();
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    EXPECT_EQ(reporter.ports_generation(), 2u);  // both ports seen once

    ports[1] = Record("00001", 2, UbPortState::kDown, 2);
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    EXPECT_EQ(reporter.ports_generation(), 3u);
    EXPECT_EQ(ParseLastValue().ports_generation, 3u);

    // Two changes on the same port between two reports count twice.
    ports[0] = Record("00001", 1, UbPortState::kUp, 7);
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    EXPECT_EQ(reporter.ports_generation(), 5u);
}

TEST_F(UbHealthReporterTest, GenerationCountsHotplug) {
    ports = {Record("00001", 1, UbPortState::kUp, 1),
             Record("00001", 2, UbPortState::kUp, 1)};
    auto reporter = MakeReporter();
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    EXPECT_EQ(reporter.ports_generation(), 2u);

    ports.push_back(Record("00001", 3, UbPortState::kDown, 1));
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    EXPECT_EQ(reporter.ports_generation(), 3u);

    ports.pop_back();
    ports.pop_back();
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    EXPECT_EQ(reporter.ports_generation(), 5u);  // two ports vanished
    EXPECT_EQ(ParseLastValue().ports_total, 1u);
}

TEST_F(UbHealthReporterTest, GenerationCountsAWatcherStateReset) {
    ports = {Record("00001", 1, UbPortState::kUp, 5)};
    auto reporter = MakeReporter();
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    EXPECT_EQ(reporter.ports_generation(), 1u);

    // state_seq went backwards (watcher state was reset): still a change.
    ports[0] = Record("00001", 1, UbPortState::kUp, 1);
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    EXPECT_EQ(reporter.ports_generation(), 2u);
}

// ---- degradation ----------------------------------------------------------

TEST_F(UbHealthReporterTest, FailedWriteIsRetriedByTheNextCycle) {
    ports = {Record("00001", 1, UbPortState::kUp, 1)};
    auto reporter = MakeReporter();

    sink.succeed = false;
    EXPECT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 0u);
    ASSERT_EQ(sink.calls.size(), 1u);

    sink.succeed = true;
    EXPECT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    EXPECT_EQ(sink.calls.size(), 2u);
}

TEST_F(UbHealthReporterTest, FailuresNeverEscape) {
    ports = {Record("00001", 1, UbPortState::kUp, 1)};
    auto reporter = MakeReporter();

    sink.throw_on_put = true;
    EXPECT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 0u);

    sink.throw_on_put = false;
    throw_on_snapshot = true;
    const uint64_t generation_before = reporter.ports_generation();
    EXPECT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 0u);
    // A failed snapshot must not advance the generation.
    EXPECT_EQ(reporter.ports_generation(), generation_before);
}

TEST_F(UbHealthReporterTest, EmptyPortTableWritesNothing) {
    // No UB bus or watcher no-op: the leader must keep the pure lease path.
    auto reporter = MakeReporter();
    EXPECT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 0u);
    EXPECT_TRUE(sink.calls.empty());
}

TEST_F(UbHealthReporterTest, PortsVanishingPublishesAnEmptyReport) {
    ports = {Record("00001", 1, UbPortState::kUp, 1),
             Record("00001", 2, UbPortState::kDown, 1)};
    auto reporter = MakeReporter();
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    const auto generation_before = reporter.ports_generation();

    // Every UB device is hot-unplugged. Going silent would leave the last
    // report on the lease for the leader to trust; publish an empty report
    // instead.
    ports.clear();
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    const auto report = ParseLastValue();
    EXPECT_TRUE(report.ports.empty());
    EXPECT_EQ(report.ports_total, 0u);
    EXPECT_EQ(report.store_instance_id, "store-uuid");
    // Both ports count as hot-unplug.
    EXPECT_EQ(report.ports_generation, generation_before + 2);
    // The leader reads an empty report as ambiguous, not as a fault.
    EXPECT_EQ(cvm::EvaluateStoreUbHealth(report),
              cvm::UbHealthState::kAmbiguous);

    // Ports back: reporting resumes with them.
    ports = {Record("00001", 1, UbPortState::kUp, 1)};
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    const auto back = ParseLastValue();
    ASSERT_EQ(back.ports.size(), 1u);
    EXPECT_EQ(cvm::EvaluateStoreUbHealth(back), cvm::UbHealthState::kHealthy);
}

TEST_F(UbHealthReporterTest, DisabledOrIncompleteContextWritesNothing) {
    ports = {Record("00001", 1, UbPortState::kUp, 1)};

    auto disabled = MakeReporter(/*enabled=*/false);
    EXPECT_EQ(disabled.ReportOnce("ns", kEndpoints, "store-uuid", 1), 0u);

    auto reporter = MakeReporter();
    EXPECT_EQ(reporter.ReportOnce("", kEndpoints, "store-uuid", 1), 0u);
    EXPECT_EQ(reporter.ReportOnce("ns", {}, "store-uuid", 1), 0u);
    EXPECT_EQ(reporter.ReportOnce("ns", kEndpoints, "", 1), 0u);
    EXPECT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 0), 0u);
    EXPECT_TRUE(sink.calls.empty());
    EXPECT_EQ(snapshot_calls, 0);
}

// ---- conclusion edge (fault-chain logs) ------------------------------------
//
// The logs themselves are not asserted here: the edge decision is a pure
// function and the reporter exposes the state that drives it.

TEST(UbHealthReportEdgeTest, ClassifiesTheConclusionTransitions) {
    using Edge = UbHealthReportEdge;
    // First conclusive report: a healthy start, or already all down.
    EXPECT_EQ(UbHealthReportEdgeOf(-1, 8, 8), Edge::kStarted);
    EXPECT_EQ(UbHealthReportEdgeOf(-1, 0, 16), Edge::kAllDown);
    // Steady state says nothing, including "still all down".
    EXPECT_EQ(UbHealthReportEdgeOf(8, 8, 8), Edge::kNone);
    EXPECT_EQ(UbHealthReportEdgeOf(0, 0, 16), Edge::kNone);
    // The two flips.
    EXPECT_EQ(UbHealthReportEdgeOf(8, 0, 16), Edge::kAllDown);
    EXPECT_EQ(UbHealthReportEdgeOf(0, 8, 8), Edge::kRecovered);
    // No conclusion (all unknown, or no ports) is never an edge.
    EXPECT_EQ(UbHealthReportEdgeOf(-1, 0, 0), Edge::kNone);
    EXPECT_EQ(UbHealthReportEdgeOf(8, 0, 0), Edge::kNone);
    EXPECT_EQ(UbHealthReportEdgeOf(0, 0, 0), Edge::kNone);
}

TEST_F(UbHealthReporterTest, EdgeStateOnlyMovesWhenAReportIsWritten) {
    ports = {Record("00001", 1, UbPortState::kUp, 1)};
    auto reporter = MakeReporter();
    EXPECT_EQ(reporter.last_written_up(), -1);

    // Every write fails: nothing reached etcd, so no conclusion is recorded
    // and the edge stays pending.
    sink.succeed = false;
    EXPECT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 0u);
    EXPECT_EQ(reporter.last_written_up(), -1);

    // The cycle that lands moves it.
    sink.succeed = true;
    EXPECT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    EXPECT_EQ(reporter.last_written_up(), 1);
}

TEST_F(UbHealthReporterTest, PartialSuccessStillMovesTheEdge) {
    ports = {Record("00001", 1, UbPortState::kUp, 1)};
    auto reporter = MakeReporter();
    sink.fail_keys.insert("/cvm/ns/store_ub_health/a:1");

    EXPECT_EQ(reporter.ReportOnce("ns", {"a:1", "b:2"}, "store-uuid", 1), 1u);
    EXPECT_EQ(reporter.last_written_up(), 1);
}

TEST_F(UbHealthReporterTest, AllDownAndRecoveryMoveTheEdge) {
    ports = {Record("00001", 1, UbPortState::kUp, 1)};
    auto reporter = MakeReporter();
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    EXPECT_EQ(reporter.last_written_up(), 1);

    // degraded counts as down: up == 0 with a down port is all-down.
    ports = {Record("00001", 1, UbPortState::kDegraded, 2)};
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    EXPECT_EQ(reporter.last_written_up(), 0);

    ports = {Record("00001", 1, UbPortState::kUp, 3)};
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    EXPECT_EQ(reporter.last_written_up(), 1);
}

TEST_F(UbHealthReporterTest, AReportWithoutAConclusionKeepsThePreviousEdge) {
    ports = {Record("00001", 1, UbPortState::kUp, 1)};
    auto reporter = MakeReporter();
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    ASSERT_EQ(reporter.last_written_up(), 1);

    // All unknown: no conclusion, so the previous one must survive -- otherwise
    // the next healthy report would look like a recovery.
    ports = {Record("00001", 1, UbPortState::kUnknown, 2)};
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    EXPECT_EQ(reporter.last_written_up(), 1);

    // Ports gone entirely: same rule, and no flip log either.
    ports.clear();
    ASSERT_EQ(reporter.ReportOnce("ns", kEndpoints, "store-uuid", 1), 1u);
    EXPECT_EQ(reporter.last_written_up(), 1);
}

// ---- configuration --------------------------------------------------------

TEST(UbHealthReporterConfigTest, FromEnvironmentDefaultsToEnabled) {
    ::unsetenv("MC_UB_HEALTH_REPORT");
    EXPECT_TRUE(UbHealthReporterConfig::FromEnvironment().enabled);
}

TEST(UbHealthReporterConfigTest, FromEnvironmentParsesTheSwitch) {
    for (const char* off : {"false", "0", "off", "no", "FALSE"}) {
        ::setenv("MC_UB_HEALTH_REPORT", off, 1);
        EXPECT_FALSE(UbHealthReporterConfig::FromEnvironment().enabled) << off;
    }
    for (const char* on : {"true", "1", "on", "yes"}) {
        ::setenv("MC_UB_HEALTH_REPORT", on, 1);
        EXPECT_TRUE(UbHealthReporterConfig::FromEnvironment().enabled) << on;
    }
    // An invalid value falls back to the default instead of failing startup.
    ::setenv("MC_UB_HEALTH_REPORT", "garbage", 1);
    EXPECT_TRUE(UbHealthReporterConfig::FromEnvironment().enabled);
    ::unsetenv("MC_UB_HEALTH_REPORT");
}

}  // namespace
}  // namespace mooncake
