/**
 * Copyright (c) 2026 Alibaba Cloud Computing
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Store lease / segment isolation contracts of EtcdViewStore against a real
// etcd, driven only through its public static API (no master, no client, no
// production change).
//
//   SetSegmentIsolation     refuse a live Store, isolate a lost or foreign
//                           incarnation, clear only on the own incarnation,
//                           CAS against the descriptor and the leader term,
//                           repeat a verdict without rewriting anything,
//                           isolate a live Store on UB health evidence fenced
//                           on the health key revision
//   SaveSegmentDescriptor   merge rules of a remount (isolation survives,
//                           incarnation cannot change)
//   RegisterStoreWithLease  the registration key lives and dies with its lease,
//                           and the active view spans every Store
//   LoadStoreUbHealth       parsed reports with their ModRevision, malformed
//                           ones skipped, never visible as registrations
//
// Scenario ids E1-E10 are the E track of the SubMaster HA chapter 9 test
// design. E11 and E12 come from the chapter 2 / 9 UT/ST design (§4.2),
// which extends that track. E13-E18 cover the UB health evidence branch
// (store-ub-health-isolation-design.md §4.3). Every case owns its namespace;
// the leader registration the
// isolation fence refers to is created by the fixture.
//
// The suite is skipped as a whole when etcd is not reachable (same pattern as
// cvm_controller_ha_test.cpp). E8 and E9 wait for a lease to expire, so the
// binary needs a few seconds.

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "cvm/store_ub_health.h"
#include "etcd_helper.h"
#include "types.h"

DEFINE_string(etcd_endpoints, "127.0.0.1:12379",
              "Etcd endpoints for the store lease tests");

namespace mooncake::test {
namespace {

using cvm::EtcdViewStore;
using cvm::SegmentDescriptor;
using mooncake::ErrorCode;

using Clock = std::chrono::steady_clock;

constexpr char kLeaderId[] = "leader-1";
constexpr char kEndpoint[] = "127.0.0.1:19000";
constexpr char kInstance[] = "incarnation-a";
constexpr char kForeign[] = "incarnation-b";
constexpr char kSegment[] = "seg-1";

// ---------------------------------------------------------------------------
// etcd availability (the whole suite is skipped when it is unreachable).

#ifdef STORE_USE_ETCD
std::once_flag g_etcd_probe_once;
bool g_etcd_available = false;

void ProbeEtcdAvailability() {
    if (EtcdHelper::ConnectToEtcdStoreClient(FLAGS_etcd_endpoints) !=
        ErrorCode::OK) {
        LOG(WARNING) << "Failed to initialize etcd client, skipping tests.";
        g_etcd_available = false;
        return;
    }
    const std::string probe_key = "store_lease_probe_connection_key";
    std::string value;
    EtcdRevisionId revision = 0;
    if (EtcdHelper::Get(probe_key.data(), probe_key.size(), value, revision) ==
        ErrorCode::ETCD_OPERATION_ERROR) {
        LOG(WARNING) << "Etcd not reachable at " << FLAGS_etcd_endpoints
                     << ", skipping store lease tests.";
        g_etcd_available = false;
        return;
    }
    g_etcd_available = true;
}

std::optional<std::string> GetEtcdSkipReason() {
    std::call_once(g_etcd_probe_once, ProbeEtcdAvailability);
    if (!g_etcd_available) {
        return "Etcd server not reachable at " + FLAGS_etcd_endpoints;
    }
    return std::nullopt;
}
#else
std::optional<std::string> GetEtcdSkipReason() {
    return "Etcd HA backend is not enabled in this build";
}
#endif

// ---------------------------------------------------------------------------
// Helpers.

std::string Sanitize(const std::string& text) {
    std::string out;
    out.reserve(text.size());
    for (const char c : text) {
        out.push_back(std::isalnum(static_cast<unsigned char>(c)) ? c : '_');
    }
    return out;
}

// A lease managed segment: the leader may isolate it once the Store
// registration of its endpoint is gone or belongs to another incarnation.
SegmentDescriptor ManagedDescriptor(const std::string& segment_id,
                                    const std::string& instance) {
    SegmentDescriptor desc;
    desc.segment_id = segment_id;
    desc.segment_name = "name-" + segment_id;
    desc.capacity = 64 * 1024 * 1024;
    desc.te_endpoint = kEndpoint;
    desc.protocol = "tcp";
    desc.host_id = "host-a";
    desc.medium = "REGISTERED_MEMORY";
    desc.store_lease_managed = true;
    desc.store_instance_id = instance;
    return desc;
}

// A UB health report as the store reporter publishes it: 16 ports in the real
// steady state, here two ports that are enough to tell healthy from all-down.
cvm::StoreUbHealthReport HealthReport(const std::string& instance,
                                      bool all_down) {
    cvm::StoreUbHealthReport report;
    report.store_instance_id = instance;
    report.report_ts_ms = 1766726400000;
    report.ports_generation = 3;
    report.ports = {{"00001", 1, all_down ? "down" : "up"},
                    {"00001", 2, "down"}};
    report.ports_total = static_cast<uint32_t>(report.ports.size());
    return report;
}

class StoreLeaseEtcdTest : public ::testing::Test {
   protected:
    void SetUp() override {
        if (const auto reason = GetEtcdSkipReason()) {
            GTEST_SKIP() << *reason;
        }
        const auto* info =
            ::testing::UnitTest::GetInstance()->current_test_info();
        ns_ = "store_lease_" + Sanitize(info->test_suite_name()) + "_" +
              Sanitize(info->name()) + "_" + std::to_string(::getpid());
        // gtest calls TearDown() even when SetUp() skipped, and the etcd
        // helpers abort in a build without etcd: clean up only once armed.
        armed_ = true;

        // The isolation fence is the create_revision of the leader's
        // registration key, exactly what the CVM controller passes.
        cvm::MasterRegistration leader;
        leader.master_id = kLeaderId;
        leader.address = "127.0.0.1:1";
        std::string raw;
        ASSERT_EQ(EtcdViewStore::SerializeMasterRegistration(leader, raw),
                  ErrorCode::OK);
        const auto key = cvm::MasterRegistrationKey(ns_, kLeaderId);
        ASSERT_EQ(
            EtcdHelper::Put(key.data(), key.size(), raw.data(), raw.size()),
            ErrorCode::OK);
        std::vector<cvm::MasterRegistration> members;
        ViewVersionId version = 0;
        ASSERT_EQ(EtcdViewStore::LoadAllMasters(ns_, members, version),
                  ErrorCode::OK);
        const auto found = std::find_if(
            members.begin(), members.end(),
            [](const auto& member) { return member.master_id == kLeaderId; });
        ASSERT_NE(found, members.end());
        ASSERT_GT(found->create_revision, 0);
        fence_.master_id = kLeaderId;
        fence_.term = found->create_revision;
        fence_.fixed_partitions = true;

        // C81: LeaderCompares also fences on the published leader key, so the
        // fixture must publish one exactly as CvmController does. Without it
        // every isolation transaction would be rejected as a stale leader.
        const auto leader_key = cvm::CvmLeaderKey(ns_);
        const auto leader_value =
            cvm::CvmLeaderValue(kLeaderId, found->create_revision);
        ASSERT_EQ(EtcdHelper::Put(leader_key.data(), leader_key.size(),
                                  leader_value.data(), leader_value.size()),
                  ErrorCode::OK);
        std::string leader_raw;
        EtcdRevisionId leader_mod = 0, leader_read = 0;
        ASSERT_EQ(EtcdHelper::GetRevisioned(leader_key, false, leader_raw,
                                            leader_mod, leader_read),
                  ErrorCode::OK);
        fence_.leader_revision = leader_mod;
    }

    void TearDown() override {
        if (!armed_) return;
        for (const auto lease : leases_) {
            (void)EtcdHelper::RevokeLease(lease);
        }
        const auto root = cvm::CvmNamespaceRoot(ns_);
        const auto end = cvm::PrefixEnd(root);
        (void)EtcdHelper::DeleteRange(root.data(), root.size(), end.data(),
                                      end.size());
    }

    EtcdLeaseId GrantLease(int ttlSecs) {
        EtcdLeaseId lease = 0;
        EXPECT_EQ(EtcdHelper::GrantLease(ttlSecs, lease), ErrorCode::OK);
        EXPECT_NE(lease, 0);
        leases_.push_back(lease);
        return lease;
    }

    ErrorCode Register(const std::string& store_id, EtcdLeaseId lease) {
        return EtcdViewStore::RegisterStoreWithLease(ns_, kEndpoint, store_id,
                                                     lease);
    }

    std::map<std::string, std::string> Registrations() {
        std::map<std::string, std::string> out;
        EXPECT_EQ(EtcdViewStore::LoadActiveStoreRegistrations(ns_, out),
                  ErrorCode::OK);
        return out;
    }

    // One heartbeat of the store reporter: overwrite the endpoint's health key
    // under its registration lease.
    ErrorCode PutHealth(const cvm::StoreUbHealthReport& report,
                        EtcdLeaseId lease) {
        std::string raw;
        if (!cvm::SerializeStoreUbHealthReport(report, raw)) {
            return ErrorCode::INTERNAL_ERROR;
        }
        const auto key = cvm::StoreUbHealthKey(ns_, kEndpoint);
        return EtcdHelper::PutWithLease(key.data(), key.size(), raw.data(),
                                        raw.size(), lease);
    }

    std::map<std::string, cvm::StoreUbHealthEntry> Health() {
        std::map<std::string, cvm::StoreUbHealthEntry> out;
        EXPECT_EQ(EtcdViewStore::LoadStoreUbHealth(ns_, out), ErrorCode::OK);
        return out;
    }

    std::optional<SegmentDescriptor> LoadDescriptor(
        const std::string& segment_id) {
        const auto key = cvm::SegmentNeutralEntityKey(ns_, segment_id);
        std::string raw;
        EtcdRevisionId revision = 0;
        if (EtcdHelper::Get(key.data(), key.size(), raw, revision) !=
            ErrorCode::OK) {
            return std::nullopt;
        }
        SegmentDescriptor desc;
        if (EtcdViewStore::DeserializeSegmentDescriptor(raw, desc) !=
            ErrorCode::OK) {
            return std::nullopt;
        }
        return desc;
    }

    // Modification revision of segments/<id>, 0 when it is absent.
    EtcdRevisionId DescriptorRevision(const std::string& segment_id) {
        const auto key = cvm::SegmentNeutralEntityKey(ns_, segment_id);
        std::string raw;
        EtcdRevisionId mod_revision = 0;
        EtcdRevisionId read_revision = 0;
        if (EtcdHelper::GetRevisioned(key, /*serializable=*/false, raw,
                                      mod_revision,
                                      read_revision) != ErrorCode::OK) {
            return 0;
        }
        return mod_revision;
    }

    // Waits until the registration of the endpoint is gone.
    bool WaitRegistrationGoneFor(const std::string& endpoint, int timeoutMs) {
        const auto deadline =
            Clock::now() + std::chrono::milliseconds(timeoutMs);
        while (Clock::now() < deadline) {
            const auto registrations = Registrations();
            if (registrations.find(endpoint) == registrations.end()) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
        const auto registrations = Registrations();
        return registrations.find(endpoint) == registrations.end();
    }

    bool WaitRegistrationGone(int timeoutMs) {
        return WaitRegistrationGoneFor(kEndpoint, timeoutMs);
    }

    std::string ns_;
    cvm::CvmWriteFence fence_;
    std::vector<EtcdLeaseId> leases_;
    bool armed_{false};
};

// ---------------------------------------------------------------------------
// E1: a Store whose registration still names the descriptor's incarnation is
// alive; the leader must not isolate it.

TEST_F(StoreLeaseEtcdTest, E1_IsolationRefusesALiveStore) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kInstance, lease), ErrorCode::OK);

    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::ETCD_TRANSACTION_FAIL);
    const auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_FALSE(after->isolated);
}

// ---------------------------------------------------------------------------
// E2: a registration of another incarnation (or none at all) is a lost Store.

TEST_F(StoreLeaseEtcdTest, E2_IsolationAcceptsAForeignOrMissingIncarnation) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);

    // Another incarnation owns the endpoint.
    ASSERT_EQ(Register(kForeign, lease), ErrorCode::OK);
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::OK);
    auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated);
    // Repeating the decision is a no-op.
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::OK);

    // No registration at all.
    const auto fresh = ManagedDescriptor("seg-2", kInstance);
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(ns_, fresh), ErrorCode::OK);
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, "seg-2", true, fence_),
              ErrorCode::OK);
    after = LoadDescriptor("seg-2");
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated);
}

// ---------------------------------------------------------------------------
// E3: clearing the isolation requires the descriptor's own incarnation back.

TEST_F(StoreLeaseEtcdTest, E3_ClearingNeedsTheOwnIncarnation) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kForeign, lease), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::OK);

    // The foreign incarnation is still there: the old segment stays isolated.
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_),
              ErrorCode::INVALID_VERSION);
    auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated);

    // The own incarnation re-registered: the leader may clear it.
    ASSERT_EQ(Register(kInstance, lease), ErrorCode::OK);
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_),
              ErrorCode::OK);
    after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_FALSE(after->isolated);
}

// ---------------------------------------------------------------------------
// E4: a request without a valid fence never writes.

TEST_F(StoreLeaseEtcdTest, E4_InvalidFenceWritesNothing) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);

    // No term, no leader, no segment: rejected before any etcd write.
    cvm::CvmWriteFence no_term = fence_;
    no_term.term = 0;
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, no_term),
              ErrorCode::INVALID_PARAMS);
    cvm::CvmWriteFence no_leader = fence_;
    no_leader.master_id.clear();
    EXPECT_EQ(
        EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, no_leader),
        ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, "", true, fence_),
              ErrorCode::INVALID_PARAMS);

    // A leader nobody registered: the registration compare of the
    // transaction fails.
    cvm::CvmWriteFence ghost{"ghost-leader", fence_.term + 1000, true};
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, ghost),
              ErrorCode::ETCD_TRANSACTION_FAIL);

    // A segment that is not lease managed cannot be isolated either.
    auto unmanaged = ManagedDescriptor("seg-unmanaged", kInstance);
    unmanaged.store_lease_managed = false;
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(ns_, unmanaged),
              ErrorCode::OK);
    EXPECT_EQ(
        EtcdViewStore::SetSegmentIsolation(ns_, "seg-unmanaged", true, fence_),
        ErrorCode::INVALID_PARAMS);

    const auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_FALSE(after->isolated);
    const auto unmanaged_after = LoadDescriptor("seg-unmanaged");
    ASSERT_TRUE(unmanaged_after.has_value());
    EXPECT_FALSE(unmanaged_after->isolated);
}

// ---------------------------------------------------------------------------
// E5: the isolation write is a CAS on the descriptor revision. With a third
// party rewriting the descriptor, the transaction fails and the flag keeps
// the value of the last committed write (no dirty write).

TEST_F(StoreLeaseEtcdTest, E5_DescriptorCasFailsUnderConcurrentWrites) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);

    std::atomic<bool> stop{false};
    std::thread hammer([&] {
        while (!stop.load()) {
            // Same content every time: only the revision moves. The merge
            // rule keeps the isolation flag, so the hammer never changes it.
            (void)EtcdViewStore::SaveSegmentDescriptor(
                ns_, ManagedDescriptor(kSegment, kInstance));
        }
    });

    int cas_failures = 0;
    int committed = 0;
    bool unexpected = false;
    // The flag the last call that returned OK asked for. A call that failed
    // its CAS must not have changed the flag.
    bool last_ok_target = false;
    const auto deadline = Clock::now() + std::chrono::seconds(20);
    for (int round = 0; round < 200 && Clock::now() < deadline; ++round) {
        // A foreign registration allows isolating, the own one allows
        // clearing: both go through the descriptor CAS. Both outcomes are
        // counted instead of stopping at the first conflict, which the
        // hammer provokes almost immediately.
        for (const bool isolate : {true, false}) {
            if (Register(isolate ? kForeign : kInstance, lease) !=
                ErrorCode::OK) {
                unexpected = true;
                break;
            }
            const auto result = EtcdViewStore::SetSegmentIsolation(
                ns_, kSegment, isolate, fence_);
            if (result == ErrorCode::ETCD_TRANSACTION_FAIL) {
                ++cas_failures;
            } else if (result == ErrorCode::OK) {
                ++committed;
                last_ok_target = isolate;
            } else {
                unexpected = true;
                break;
            }
        }
        if (unexpected) break;
    }
    stop.store(true);
    hammer.join();

    EXPECT_FALSE(unexpected) << "an isolation call failed for another reason";
    EXPECT_GT(committed, 0) << "no isolation write ever committed";
    EXPECT_GT(cas_failures, 0)
        << "the descriptor was rewritten all the time but no CAS ever failed";

    // No dirty write: the flag is the one of the last call that returned OK,
    // and the rest of the descriptor is intact.
    const auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->isolated, last_ok_target);
    EXPECT_EQ(after->segment_id, kSegment);
    EXPECT_EQ(after->te_endpoint, kEndpoint);
    EXPECT_TRUE(after->store_lease_managed);
    EXPECT_EQ(after->store_instance_id, kInstance);
}

// ---------------------------------------------------------------------------
// E6: a remount overwrites the descriptor but must not erase the leader's
// isolation decision, nor the lease facts it learned.

TEST_F(StoreLeaseEtcdTest, E6_RemountKeepsTheIsolationDecision) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kForeign, lease), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::OK);

    // What a remounting Store reports: healthy, no lease facts, new capacity.
    auto remount = ManagedDescriptor(kSegment, kInstance);
    remount.isolated = false;
    remount.store_lease_managed = false;
    remount.store_instance_id.clear();
    remount.capacity = 128 * 1024 * 1024;
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(ns_, remount),
              ErrorCode::OK);

    const auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated);
    EXPECT_TRUE(after->store_lease_managed);
    EXPECT_EQ(after->store_instance_id, kInstance);
    EXPECT_EQ(after->capacity, remount.capacity);
}

// ---------------------------------------------------------------------------
// E7: a segment id belongs to one Store incarnation.

TEST_F(StoreLeaseEtcdTest, E7_SameSegmentIdCannotChangeIncarnation) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);

    EXPECT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kForeign)),
              ErrorCode::INVALID_VERSION);
    auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->store_instance_id, kInstance);

    // The same incarnation may save again.
    EXPECT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);

    // A descriptor that never had an incarnation (legacy, not lease managed)
    // can still adopt one.
    auto legacy = ManagedDescriptor("seg-legacy", "");
    legacy.store_lease_managed = false;
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(ns_, legacy), ErrorCode::OK);
    EXPECT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor("seg-legacy", kForeign)),
              ErrorCode::OK);
    after = LoadDescriptor("seg-legacy");
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->store_instance_id, kForeign);

    // An empty segment id is rejected.
    EXPECT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor("", kInstance)),
              ErrorCode::INVALID_PARAMS);
}

// ---------------------------------------------------------------------------
// E8 (characterization): when the registration key disappears and nobody
// writes it again, the isolation stands and cannot be cleared: clearing
// requires a live registration of the descriptor's own incarnation. A Store
// whose own lease is alive does not rewrite the key (it only watches its
// keepalive), so nothing self-heals until the Store re-registers. Flip the
// marked assertions when a lost key is detected and repaired.

TEST_F(StoreLeaseEtcdTest, E8_LostRegistrationDoesNotClearIsolation) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto foreign_lease = GrantLease(2);
    ASSERT_EQ(Register(kForeign, foreign_lease), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::OK);

    // The foreign lease expires and nobody re-registers.
    ASSERT_TRUE(WaitRegistrationGone(15000))
        << "the short lease did not expire";
    auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated)
        << "characterization: the isolation stays without a registration";
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_),
              ErrorCode::ETCD_KEY_NOT_EXIST)
        << "characterization: clearing is refused while the key is missing";
    after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated);

    // Only the Store itself brings the registration back.
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kInstance, lease), ErrorCode::OK);
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_),
              ErrorCode::OK);
    after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_FALSE(after->isolated);
}

// ---------------------------------------------------------------------------
// E9: a registration lives and dies with its lease; only live keys are
// reported.

TEST_F(StoreLeaseEtcdTest, E9_RegistrationLivesAndDiesWithItsLease) {
    const auto short_lease = GrantLease(2);
    const auto long_lease = GrantLease(60);
    ASSERT_EQ(Register(kForeign, short_lease), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::RegisterStoreWithLease(ns_, "127.0.0.1:19001",
                                                    kInstance, long_lease),
              ErrorCode::OK);

    auto registrations = Registrations();
    EXPECT_EQ(registrations.size(), 2u);
    EXPECT_EQ(registrations[kEndpoint], kForeign);

    // The long lease is renewed, the short one is not.
    EXPECT_EQ(EtcdHelper::KeepAliveOnce(long_lease, 2000), ErrorCode::OK);
    ASSERT_TRUE(WaitRegistrationGone(15000))
        << "the short lease did not expire";

    registrations = Registrations();
    EXPECT_EQ(registrations.size(), 1u);
    EXPECT_EQ(registrations["127.0.0.1:19001"], kInstance);

    // Invalid registrations never reach etcd.
    EXPECT_EQ(
        EtcdViewStore::RegisterStoreWithLease(ns_, "", kInstance, long_lease),
        ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(
        EtcdViewStore::RegisterStoreWithLease(ns_, kEndpoint, "", long_lease),
        ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(
        EtcdViewStore::RegisterStoreWithLease(ns_, kEndpoint, kInstance, 0),
        ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(Registrations().size(), 1u);
}

// ---------------------------------------------------------------------------
// E10: a Store that keeps re-registering (own / foreign incarnation) while
// the leader keeps reconciling never corrupts the state: once the Store stops,
// the leader converges on "isolated <=> the registration is missing or
// foreign". Run this one under TSAN as well.

TEST_F(StoreLeaseEtcdTest, E10_ConcurrentRegistrationAndReconcileConverge) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);

    std::atomic<bool> stop_registrar{false};
    std::atomic<bool> stop_reconciler{false};
    std::thread registrar([&] {
        int round = 0;
        while (!stop_registrar.load()) {
            (void)Register(round % 2 == 0 ? kInstance : kForeign, lease);
            ++round;
        }
    });
    // The reconciler does what the leader's ReconcileStoreLeases does.
    std::thread reconciler([&] {
        while (!stop_reconciler.load()) {
            const auto registrations = Registrations();
            const auto desc = LoadDescriptor(kSegment);
            if (!desc.has_value()) continue;
            const auto it = registrations.find(kEndpoint);
            const bool should_isolate = it == registrations.end() ||
                                        it->second != desc->store_instance_id;
            (void)EtcdViewStore::SetSegmentIsolation(ns_, kSegment,
                                                     should_isolate, fence_);
        }
    });

    std::this_thread::sleep_for(std::chrono::seconds(3));
    stop_registrar.store(true);
    registrar.join();
    // With the registration frozen, the reconciler settles.
    std::this_thread::sleep_for(std::chrono::seconds(1));
    stop_reconciler.store(true);
    reconciler.join();

    const auto registrations = Registrations();
    const auto desc = LoadDescriptor(kSegment);
    ASSERT_TRUE(desc.has_value());
    const auto it = registrations.find(kEndpoint);
    const bool lost_or_foreign =
        it == registrations.end() || it->second != desc->store_instance_id;
    EXPECT_EQ(desc->isolated, lost_or_foreign)
        << "registration="
        << (it == registrations.end() ? "<missing>" : it->second)
        << " descriptor incarnation=" << desc->store_instance_id;
}

// ---------------------------------------------------------------------------
// E11 (characterization): the leader reaches its verdict every 5 s, so the
// same call comes again and again. Repeating a verdict is a no-op: the
// descriptor is read, the flag already has the wanted value, nothing is
// written. No repeated etcd write means no repeated push to every submaster.
// Flip the marked assertions when a repeated verdict starts rewriting the
// descriptor.

TEST_F(StoreLeaseEtcdTest, E11_IsolationIsIdempotentForTheReconcileLoop) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kForeign, lease), ErrorCode::OK);
    const auto created = DescriptorRevision(kSegment);
    ASSERT_GT(created, 0);

    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::OK);
    const auto isolated = DescriptorRevision(kSegment);
    ASSERT_GT(isolated, created);
    for (int round = 0; round < 3; ++round) {
        EXPECT_EQ(
            EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
            ErrorCode::OK);
        // The revision is the count of writes: it must not move.
        EXPECT_EQ(DescriptorRevision(kSegment), isolated)
            << "characterization: a repeated isolate(true) rewrote the "
               "descriptor";
        const auto desc = LoadDescriptor(kSegment);
        ASSERT_TRUE(desc.has_value());
        EXPECT_TRUE(desc->isolated);
        EXPECT_EQ(desc->store_instance_id, kInstance);
    }

    // The own incarnation is back and the leader clears the flag, again and
    // again.
    ASSERT_EQ(Register(kInstance, lease), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_),
              ErrorCode::OK);
    const auto cleared = DescriptorRevision(kSegment);
    ASSERT_GT(cleared, isolated);
    for (int round = 0; round < 3; ++round) {
        EXPECT_EQ(
            EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_),
            ErrorCode::OK);
        EXPECT_EQ(DescriptorRevision(kSegment), cleared)
            << "characterization: a repeated isolate(false) rewrote the "
               "descriptor";
        const auto desc = LoadDescriptor(kSegment);
        ASSERT_TRUE(desc.has_value());
        EXPECT_FALSE(desc->isolated);
    }
}

// ---------------------------------------------------------------------------
// E12: the active registration view the leader's liveness check reads spans
// every Store of the namespace: a live key is there with its current value, an
// expired one is absent.

TEST_F(StoreLeaseEtcdTest, E12_ActiveRegistrationsViewAcrossStores) {
    constexpr char kEndpoint2[] = "127.0.0.1:19002";
    constexpr char kEndpoint3[] = "127.0.0.1:19003";
    constexpr char kThird[] = "incarnation-c";
    const auto long_lease = GrantLease(60);
    const auto short_lease = GrantLease(2);
    ASSERT_EQ(Register(kInstance, long_lease), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::RegisterStoreWithLease(ns_, kEndpoint2, kForeign,
                                                    short_lease),
              ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::RegisterStoreWithLease(ns_, kEndpoint3, kThird,
                                                    long_lease),
              ErrorCode::OK);

    auto registrations = Registrations();
    EXPECT_EQ(registrations.size(), 3u);
    EXPECT_EQ(registrations[kEndpoint], kInstance);
    EXPECT_EQ(registrations[kEndpoint2], kForeign);
    EXPECT_EQ(registrations[kEndpoint3], kThird);

    // The first endpoint is taken over by another incarnation (手法 B) and the
    // short lease of the second one expires.
    ASSERT_EQ(Register(kForeign, long_lease), ErrorCode::OK);
    ASSERT_TRUE(WaitRegistrationGoneFor(kEndpoint2, 15000))
        << "the short lease did not expire";

    registrations = Registrations();
    EXPECT_EQ(registrations.size(), 2u);
    EXPECT_EQ(registrations.count(kEndpoint2), 0u);
    // The value is the current one, not the one of the first registration.
    EXPECT_EQ(registrations[kEndpoint], kForeign);
    EXPECT_EQ(registrations[kEndpoint3], kThird);
}

// ---------------------------------------------------------------------------
// E13: UB health evidence is the one way to isolate a Store that is still
// registered under the descriptor's incarnation (design §4.3). The
// transaction additionally fences on the health key revision, and recovery
// keeps using the existing path (no evidence needed).

TEST_F(StoreLeaseEtcdTest, E13_UbEvidenceIsolatesALiveStore) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kInstance, lease), ErrorCode::OK);
    ASSERT_EQ(PutHealth(HealthReport(kInstance, /*all_down=*/true), lease),
              ErrorCode::OK);

    const auto health = Health();
    ASSERT_EQ(health.count(kEndpoint), 1u);
    const auto& evidence = health.at(kEndpoint);
    EXPECT_GT(evidence.mod_revision, 0);
    EXPECT_EQ(cvm::EvaluateStoreUbHealth(evidence.report),
              cvm::UbHealthState::kAllDown);

    // Without evidence a live Store is refused (E1); with it the leader may
    // isolate.
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::ETCD_TRANSACTION_FAIL);
    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_,
                                                 &evidence),
              ErrorCode::OK);
    auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated);

    // Recovery is the existing path: the Store is alive under its own
    // incarnation, so no evidence is involved.
    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_),
              ErrorCode::OK);
    after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_FALSE(after->isolated);
}

// ---------------------------------------------------------------------------
// E14: a heartbeat that lands between the read and the write moves the health
// key revision, so the isolation transaction fails and the next reconcile
// round re-judges on the fresh report (design §4.3, no dirty write).

TEST_F(StoreLeaseEtcdTest, E14_UbIsolationFailsWhenTheHeartbeatMoved) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kInstance, lease), ErrorCode::OK);
    ASSERT_EQ(PutHealth(HealthReport(kInstance, /*all_down=*/true), lease),
              ErrorCode::OK);
    const auto judged = Health().at(kEndpoint);

    // The next heartbeat reports a port back up.
    ASSERT_EQ(PutHealth(HealthReport(kInstance, /*all_down=*/false), lease),
              ErrorCode::OK);

    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_,
                                                 &judged),
              ErrorCode::ETCD_TRANSACTION_FAIL);
    const auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_FALSE(after->isolated);

    // The fresh report is healthy, so the next round recovers instead.
    const auto fresh = Health().at(kEndpoint);
    EXPECT_GT(fresh.mod_revision, judged.mod_revision);
    EXPECT_EQ(cvm::EvaluateStoreUbHealth(fresh.report),
              cvm::UbHealthState::kHealthy);
}

// ---------------------------------------------------------------------------
// E15: evidence that does not belong to the descriptor's incarnation, or that
// was never read from etcd, must not isolate anything.

TEST_F(StoreLeaseEtcdTest, E15_UbEvidenceMustMatchTheDescriptorIncarnation) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kInstance, lease), ErrorCode::OK);
    ASSERT_EQ(PutHealth(HealthReport(kForeign, /*all_down=*/true), lease),
              ErrorCode::OK);

    const auto foreign = Health().at(kEndpoint);
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_,
                                                 &foreign),
              ErrorCode::INVALID_PARAMS);

    auto unread = foreign;
    unread.report.store_instance_id = kInstance;
    unread.mod_revision = 0;
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_,
                                                 &unread),
              ErrorCode::INVALID_PARAMS);

    const auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_FALSE(after->isolated);
}

// ---------------------------------------------------------------------------
// E16: the leader's health view carries the parsed report and its revision,
// skips reports it cannot parse, and never mixes health keys into the store
// registration view (design §1.4).

TEST_F(StoreLeaseEtcdTest, E16_HealthViewSkipsMalformedReports) {
    constexpr char kOtherEndpoint[] = "127.0.0.1:19009";
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kInstance, lease), ErrorCode::OK);
    ASSERT_EQ(PutHealth(HealthReport(kInstance, /*all_down=*/true), lease),
              ErrorCode::OK);
    const auto bad_key = cvm::StoreUbHealthKey(ns_, kOtherEndpoint);
    const std::string garbage = "{not json";
    ASSERT_EQ(EtcdHelper::PutWithLease(bad_key.data(), bad_key.size(),
                                       garbage.data(), garbage.size(), lease),
              ErrorCode::OK);

    const auto health = Health();
    EXPECT_EQ(health.size(), 1u);
    ASSERT_EQ(health.count(kEndpoint), 1u);
    EXPECT_EQ(health.at(kEndpoint).report.store_instance_id, kInstance);
    EXPECT_EQ(health.at(kEndpoint).report.ports.size(), 2u);

    // Health keys live beside stores/, never below it.
    const auto registrations = Registrations();
    EXPECT_EQ(registrations.size(), 1u);
    EXPECT_EQ(registrations.count(kEndpoint), 1u);
}

// ---------------------------------------------------------------------------
// E17: recovery fences on the health key as well. A heartbeat that landed
// after the leader read "healthy" fails the transaction, so a store whose
// ports went down again is not handed back to the submasters; the next round
// re-judges on the fresh report.

TEST_F(StoreLeaseEtcdTest, E17_RecoveryFencesOnTheHealthKey) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kInstance, lease), ErrorCode::OK);
    ASSERT_EQ(PutHealth(HealthReport(kInstance, /*all_down=*/true), lease),
              ErrorCode::OK);
    const auto all_down = Health().at(kEndpoint);
    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_,
                                                 &all_down),
              ErrorCode::OK);

    // The leader reads a healthy report and decides to recover.
    ASSERT_EQ(PutHealth(HealthReport(kInstance, /*all_down=*/false), lease),
              ErrorCode::OK);
    const auto healthy = Health().at(kEndpoint);
    ASSERT_EQ(cvm::EvaluateStoreUbHealth(healthy.report),
              cvm::UbHealthState::kHealthy);

    // A heartbeat reports every port down again before the write commits.
    ASSERT_EQ(PutHealth(HealthReport(kInstance, /*all_down=*/true), lease),
              ErrorCode::OK);
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_,
                                                 &healthy),
              ErrorCode::ETCD_TRANSACTION_FAIL);
    auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated);

    // Re-judging on the fresh report still isolates; the store only comes
    // back once a report that is not all-down is committed.
    const auto fresh = Health().at(kEndpoint);
    EXPECT_EQ(cvm::EvaluateStoreUbHealth(fresh.report),
              cvm::UbHealthState::kAllDown);
    ASSERT_EQ(PutHealth(HealthReport(kInstance, /*all_down=*/false), lease),
              ErrorCode::OK);
    const auto recovered = Health().at(kEndpoint);
    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_,
                                                 &recovered),
              ErrorCode::OK);
    after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_FALSE(after->isolated);
}

// ---------------------------------------------------------------------------
// E18: an all-down report can never clear an isolation, whatever the caller
// asks for.

TEST_F(StoreLeaseEtcdTest, E18_RecoveryRefusesAllDownEvidence) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kInstance, lease), ErrorCode::OK);
    ASSERT_EQ(PutHealth(HealthReport(kInstance, /*all_down=*/true), lease),
              ErrorCode::OK);
    const auto all_down = Health().at(kEndpoint);
    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_,
                                                 &all_down),
              ErrorCode::OK);

    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_,
                                                 &all_down),
              ErrorCode::INVALID_PARAMS);
    const auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated);
}

// ---------------------------------------------------------------------------
// E19 (C02): a create-only registration never overwrites the current holder,
// so revoking the late writer's lease cannot take the holder's key with it.

TEST_F(StoreLeaseEtcdTest, E19_CreateOnlyRegistrationNeverOverwritesTheHolder) {
    const auto holder_lease = GrantLease(60);
    const auto late_lease = GrantLease(60);

    EtcdRevisionId holder_mod = 0;
    ASSERT_EQ(EtcdViewStore::CreateStoreRegistration(
                  ns_, kEndpoint, kInstance, holder_lease, &holder_mod),
              ErrorCode::OK);
    ASSERT_GT(holder_mod, 0);

    // A late registration from another incarnation is refused outright.
    EXPECT_EQ(EtcdViewStore::CreateStoreRegistration(ns_, kEndpoint, kForeign,
                                                     late_lease),
              ErrorCode::ETCD_TRANSACTION_FAIL);

    // The holder reads its own registration back, which is how a lost response
    // is recognized as idempotent success rather than a conflict.
    std::string holder;
    EtcdRevisionId mod = 0;
    ASSERT_EQ(
        EtcdViewStore::GetStoreRegistration(ns_, kEndpoint, holder, mod),
        ErrorCode::OK);
    EXPECT_EQ(holder, kInstance);
    EXPECT_EQ(mod, holder_mod);

    // Revoking the late writer's lease leaves the holder's key in place.
    ASSERT_EQ(EtcdHelper::RevokeLease(late_lease), ErrorCode::OK);
    EXPECT_EQ(Registrations().count(kEndpoint), 1u);
    EXPECT_EQ(Registrations().at(kEndpoint), kInstance);
}

// ---------------------------------------------------------------------------
// E20 (C02 / C08): a lease swap is a CAS on the version the caller read, so a
// late swap from a superseded generation cannot double-write the key.

TEST_F(StoreLeaseEtcdTest, E20_LeaseSwapIsCasGuarded) {
    const auto first_lease = GrantLease(60);
    const auto second_lease = GrantLease(60);

    EtcdRevisionId mod = 0;
    ASSERT_EQ(EtcdViewStore::CreateStoreRegistration(
                  ns_, kEndpoint, kInstance, first_lease, &mod),
              ErrorCode::OK);
    ASSERT_GT(mod, 0);

    // The first swap wins and moves the key forward.
    EtcdRevisionId swapped_mod = 0;
    ASSERT_EQ(EtcdViewStore::CasStoreRegistrationLease(
                  ns_, kEndpoint, kInstance, mod, second_lease, &swapped_mod),
              ErrorCode::OK);
    ASSERT_GT(swapped_mod, mod);

    // A second swap carrying the stale version is rejected.
    EXPECT_EQ(EtcdViewStore::CasStoreRegistrationLease(
                  ns_, kEndpoint, kInstance, mod, first_lease),
              ErrorCode::ETCD_TRANSACTION_FAIL);

    // A swap that names another incarnation is rejected even at the current
    // version.
    EXPECT_EQ(EtcdViewStore::CasStoreRegistrationLease(
                  ns_, kEndpoint, kForeign, swapped_mod, first_lease),
              ErrorCode::ETCD_TRANSACTION_FAIL);

    std::string holder;
    EtcdRevisionId current = 0;
    ASSERT_EQ(
        EtcdViewStore::GetStoreRegistration(ns_, kEndpoint, holder, current),
        ErrorCode::OK);
    EXPECT_EQ(holder, kInstance);
    EXPECT_EQ(current, swapped_mod);
}

// ---------------------------------------------------------------------------
// E21 (C33): segment ids are variable-length strings, so "1-2" is a prefix of
// "1-20" and "1-21". An exact delete removes only the target.

TEST_F(StoreLeaseEtcdTest, E21_ExactDeleteKeepsNeighbouringSegmentIds) {
    for (const char* id : {"1-2", "1-20", "1-21"}) {
        ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                      ns_, ManagedDescriptor(id, kInstance)),
                  ErrorCode::OK);
    }
    ASSERT_TRUE(LoadDescriptor("1-2").has_value());
    ASSERT_TRUE(LoadDescriptor("1-20").has_value());
    ASSERT_TRUE(LoadDescriptor("1-21").has_value());

    ASSERT_EQ(EtcdViewStore::DeleteSegmentDescriptor(ns_, "1-2"), ErrorCode::OK);
    EXPECT_FALSE(LoadDescriptor("1-2").has_value());
    EXPECT_TRUE(LoadDescriptor("1-20").has_value());
    EXPECT_TRUE(LoadDescriptor("1-21").has_value());
}

// ---------------------------------------------------------------------------
// E22 (C33): a delete guarded by the ModRevision the caller judged is rejected
// once the same key has been recreated.

TEST_F(StoreLeaseEtcdTest, E22_LateDeleteIsRejectedAfterRecreate) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto stale_mod = DescriptorRevision(kSegment);
    ASSERT_GT(stale_mod, 0);

    // The key is recreated (a remount rewrites it, bumping its ModRevision).
    auto recreated = ManagedDescriptor(kSegment, kInstance);
    recreated.used_bytes = 4096;
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(ns_, recreated),
              ErrorCode::OK);
    const auto fresh_mod = DescriptorRevision(kSegment);
    ASSERT_GT(fresh_mod, stale_mod);

    const auto key = cvm::SegmentNeutralEntityKey(ns_, kSegment);
    EXPECT_EQ(EtcdViewStore::DeleteExactKeyIfMod(key, stale_mod),
              ErrorCode::ETCD_TRANSACTION_FAIL);
    EXPECT_TRUE(LoadDescriptor(kSegment).has_value());

    EXPECT_EQ(EtcdViewStore::DeleteExactKeyIfMod(key, fresh_mod),
              ErrorCode::OK);
    EXPECT_FALSE(LoadDescriptor(kSegment).has_value());
}

// ---------------------------------------------------------------------------
// E23 (C81): a leader that lost the leader key cannot replay an isolation
// flip, even while its member registration is still alive.

TEST_F(StoreLeaseEtcdTest, E23_StaleLeaderCannotReplayIsolation) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);

    // The registration is gone, so nothing but leadership stands between the
    // stale leader and the write.
    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::OK);

    // A new leader takes the key: the member registration of the old leader is
    // untouched, only the leader key moved.
    const auto leader_key = cvm::CvmLeaderKey(ns_);
    const auto new_value = cvm::CvmLeaderValue("leader-2", fence_.term + 1);
    ASSERT_EQ(EtcdHelper::Put(leader_key.data(), leader_key.size(),
                              new_value.data(), new_value.size()),
              ErrorCode::OK);

    // The old leader replays both directions: both must fail.
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_),
              ErrorCode::ETCD_TRANSACTION_FAIL);
    auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated);

    // A leader key that matches the fence again restores the write.
    const auto restored = cvm::CvmLeaderValue(fence_.master_id, fence_.term);
    ASSERT_EQ(EtcdHelper::Put(leader_key.data(), leader_key.size(),
                              restored.data(), restored.size()),
              ErrorCode::OK);
    std::string leader_raw;
    EtcdRevisionId leader_mod = 0, leader_read = 0;
    ASSERT_EQ(EtcdHelper::GetRevisioned(leader_key, false, leader_raw,
                                        leader_mod, leader_read),
              ErrorCode::OK);
    auto refreshed = fence_;
    refreshed.leader_revision = leader_mod;
    ASSERT_EQ(Register(kInstance, GrantLease(60)), ErrorCode::OK);
    EXPECT_EQ(
        EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, refreshed),
        ErrorCode::OK);
    after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_FALSE(after->isolated);
}

}  // namespace
}  // namespace mooncake::test

// The binary defines --etcd_endpoints; gtest_main would never parse it and the
// flag would stay at its default, so the test provides its own entry point
// (same as cvm_controller_ha_test). gtest goes first and strips its own flags
// from argv, so --gtest_filter and --etcd_endpoints both work.
int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);
    ::testing::InitGoogleTest(&argc, argv);
    gflags::ParseCommandLineFlags(&argc, &argv, /*remove_flags=*/true);
    return RUN_ALL_TESTS();
}
