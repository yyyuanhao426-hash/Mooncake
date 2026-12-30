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

#include <algorithm>
#include <array>
#include <charconv>
#include <fstream>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include "cluster/test_failpoint.h"
#include "cvm/cvm_keys.h"
#include "cvm/etcd_view_store.h"
#include "cvm/ha_policy.h"
#include "etcd_helper.h"
#include "submaster/submaster_test_base.h"

namespace mooncake::st {
namespace {

using Compare = EtcdHelper::TxnCompareKind;
constexpr uint32_t kPartition = 7;
constexpr uint32_t kObserver = 3;

class SubmasterLayoutWatchTest : public SubmasterTestBase {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.numMasters = 4;
        opts.startClusterInSetUp = false;
        opts.masterEnvs.resize(opts.numMasters);
        for (uint32_t i = 0; i < opts.numMasters; ++i) {
            opts.masterEnvs[i]["MOONCAKE_TEST_FAILPOINT_DIR"] = FailpointDirectory(i);
            opts.masterEnvs[i]["MOONCAKE_TEST_FAILPOINT_TIMEOUT_SEC"] = "120";
        }
    }

    int GetTestCaseTimeoutSecs() const override { return 420; }

    std::string FailpointDirectory(uint32_t i) const {
        return GetTestCaseDataDir() + "/layout_watch/" + std::to_string(i);
    }

    void StartInitialMasters() {
        for (uint32_t i = 0; i < kObserver; ++i) {
            ASSERT_TRUE(cluster().StartMaster(i)) << cluster().LastFailure();
        }
        ASSERT_TRUE(cluster().WaitAllMastersReady(120)) << cluster().LastFailure();
        ASSERT_TRUE(WaitAllPartitionsStable(120)) << cluster().LastFailure();
        const auto members = LoadMasters();
        ASSERT_EQ(members.size(), kObserver);
        const int leader = MasterIndexOf(members.front().master_id);
        ASSERT_GE(leader, 0);
        const auto pause = cluster().CvmPost(leader, "/rebalance/pause");
        ASSERT_EQ(pause.status, 200) << pause.body;
    }

    bool WaitLog(uint32_t index, const std::string& note) {
        return cluster().WaitForExpectedResult(
            [&] { return cluster().MasterLogContains(index, note); },
            kDefaultWaitMs, 100);
    }

    static ErrorCode PutRecord(const std::string& key, const std::string& value) {
        return EtcdHelper::Put(key.data(), key.size(), value.data(), value.size());
    }

    void ReadAssignment(std::string& raw, EtcdRevisionId& mod,
                        uint32_t partition = kPartition) {
        EtcdRevisionId revision = 0;
        ST_ASSERT_OK(EtcdHelper::GetRevisioned(
            cvm::AssignmentKey(cluster().ns(), partition), false, raw, mod, revision));
    }

    void RewriteAssignment(const std::string& value,
                           EtcdRevisionId previous_revision,
                           EtcdRevisionId& resulting_revision) {
        const auto key = cvm::AssignmentKey(cluster().ns(), kPartition);
        const auto sibling = cvm::PartitionSnapshotByteTriggerKey(cluster().ns(), kPartition);
        ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
            {{key, Compare::kModRevisionEquals, {}, previous_revision}},
            {{sibling, "{}"}, {key, value}}));
        std::string actual;
        ASSERT_NO_FATAL_FAILURE(ReadAssignment(actual, resulting_revision));
        ASSERT_GT(resulting_revision, previous_revision);
        EXPECT_EQ(actual, value);
    }

    bool WaitAssignmentEvent(uint32_t index, EtcdRevisionId revision, int type,
                             uint32_t partition = kPartition) {
        return WaitLog(index, "test_cvm_assignment_event revision=" +
                                  std::to_string(revision) + " partition=" +
                                  std::to_string(partition) + " type=" +
                                  std::to_string(type) + "\n");
    }

    EtcdRevisionId ReadyPublicationRevision(uint32_t index,
                                            const std::string& value) const {
        const auto log = cluster().MasterLog(index);
        const auto suffix = " partition=7 type=0 value=" + value + "\n";
        const auto end = log.rfind(suffix);
        if (end == std::string::npos) return 0;
        const std::string marker = "test_cvm_ready_event revision=";
        const auto pos = log.rfind(marker, end);
        if (pos == std::string::npos) return 0;
        EtcdRevisionId revision = 0;
        const auto parsed = std::from_chars(log.data() + pos + marker.size(),
                                            log.data() + end, revision);
        return parsed.ec == std::errc{} && parsed.ptr == log.data() + end ? revision : 0;
    }

    struct AssignmentSnapshot {
        EtcdRevisionId revision = 0;
        EtcdRevisionId max_mod = 0;
    };

    AssignmentSnapshot LastFullSnapshot(uint32_t index) const {
        const std::string marker = "test_cvm_assignment_snapshot revision=";
        const auto log = cluster().MasterLog(index);
        const auto pos = log.rfind(marker);
        if (pos == std::string::npos) return {};
        std::istringstream line(log.substr(pos + marker.size()));
        AssignmentSnapshot snapshot;
        std::string count;
        std::string max_mod;
        if (!(line >> snapshot.revision >> count >> max_mod) ||
            count != "count=" + std::to_string(cvm::kPartitionCount) ||
            !max_mod.starts_with("max_mod=")) {
            return {};
        }
        const auto parsed = std::from_chars(max_mod.data() + 8,
                                            max_mod.data() + max_mod.size(),
                                            snapshot.max_mod);
        return parsed.ec == std::errc{} ? snapshot : AssignmentSnapshot{};
    }

};

TEST_F(SubmasterLayoutWatchTest, ReplayWorkerLeavesDoNotDriveMembership) {
#ifndef MOONCAKE_ENABLE_TEST_FAILPOINTS
    GTEST_SKIP() << "requires MOONCAKE_ENABLE_TEST_FAILPOINTS";
#else
    TestFailpoint trace(FailpointDirectory(0), "cvm_test_trace_layout_watch");
    ASSERT_TRUE(trace.Arm());
    ASSERT_NO_FATAL_FAILURE(StartInitialMasters());
    const auto& ns = cluster().ns();
    const auto leader = EtcdGet(cvm::CvmLeaderKey(ns));
    ASSERT_FALSE(leader.empty());
    const auto sibling = cvm::PartitionReplayWorkerKey(ns, "worker-without-member");
    ST_ASSERT_OK(PutRecord(sibling, "123"));
    EXPECT_EQ(LoadMasters().size(), kObserver);
    ST_ASSERT_OK(PutRecord(sibling, "124"));
    EXPECT_EQ(LoadMasters().size(), kObserver);
    EXPECT_EQ(EtcdGet(cvm::CvmLeaderKey(ns)), leader);
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{sibling, Compare::kValueEquals, "124"}}, {}, {sibling}));
    EXPECT_EQ(LoadMasters().size(), kObserver);
    EXPECT_EQ(EtcdGet(cvm::CvmLeaderKey(ns)), leader);

    const auto registration = cvm::MasterRegistrationKey(ns, MasterId(kObserver));
    ASSERT_TRUE(cluster().StartMaster(kObserver)) << cluster().LastFailure();
    ASSERT_TRUE(WaitLog(0, "test_cvm_registration_event key=" + registration + " type=0"));
    ASSERT_TRUE(WaitLog(0, ", joined=" + MasterId(kObserver) + ", left=[]"));
    EXPECT_EQ(LoadMasters().size(), kObserver + 1);
    cluster().KillMaster(kObserver);
    ASSERT_TRUE(WaitLog(0, "test_cvm_registration_event key=" + registration + " type=1"));
    ASSERT_TRUE(WaitLog(0, ", joined=[], left=" + MasterId(kObserver) + "\n"));
    EXPECT_EQ(LoadMasters().size(), kObserver);
    EXPECT_EQ(EtcdGet(cvm::CvmLeaderKey(ns)), leader);
    EXPECT_FALSE(cluster().MasterLogContains(0, "test_cvm_registration_event key=" +
                                                   sibling));
#endif
}

TEST_F(SubmasterLayoutWatchTest, AssignmentWatchDispatchesOnlyTypedLeaves) {
#ifndef MOONCAKE_ENABLE_TEST_FAILPOINTS
    GTEST_SKIP() << "requires MOONCAKE_ENABLE_TEST_FAILPOINTS";
#else
    TestFailpoint trace(FailpointDirectory(0), "cvm_test_trace_layout_watch");
    ASSERT_TRUE(trace.Arm());
    ASSERT_NO_FATAL_FAILURE(StartInitialMasters());
    const auto& ns = cluster().ns();
    const auto key = cvm::AssignmentKey(ns, kPartition);
    const auto ready = cvm::PartitionReadyKey(ns, kPartition);
    const auto progress = cvm::PartitionStandbyProgressKey(
        ns, kPartition, "watch-probe");
    const auto snapshot = cvm::PartitionSnapshotByteTriggerKey(ns, kPartition);
    const auto job = cvm::PartitionSnapshotJobKey(ns, kPartition);
    const auto gap = cvm::PartitionSnapshotGapKey(ns, kPartition, "watch-probe");
    const auto members = LoadMasters();
    ASSERT_FALSE(members.empty());
    const int leader = MasterIndexOf(members.front().master_id);
    ASSERT_GE(leader, 0);
    TestFailpoint leader_trace(FailpointDirectory(leader), "cvm_test_trace_layout_watch");
    ASSERT_TRUE(leader_trace.Arm());
    std::string original;
    EtcdRevisionId baseline = 0;
    ASSERT_NO_FATAL_FAILURE(ReadAssignment(original, baseline));
    EtcdRevisionId before = 0;
    EtcdRevisionId sibling_revision = 0;
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{key, Compare::kModRevisionEquals, {}, baseline}},
        {{progress, "1"}, {snapshot, "{}"}, {job, "{}"}, {gap, "1"},
         {ready, "watch-probe|1|1"}}));
    std::string ready_value;
    ST_ASSERT_OK(EtcdHelper::GetRevisioned(
        ready, false, ready_value, sibling_revision, before));
    ASSERT_TRUE(WaitLog(leader, "test_cvm_ready_event revision=" +
                                   std::to_string(sibling_revision) +
                                   " partition=7 type=0"));
    auto current = LoadPartition(kPartition);
    ASSERT_TRUE(current);
    EXPECT_EQ(current->mod_revision, baseline);

    TestFailpoint hold_leader(FailpointDirectory(leader), "cvm_watchdog_control_loop");
    ASSERT_TRUE(hold_leader.Arm());
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return hold_leader.Hit(); },
                                                kDefaultWaitMs));
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{key, Compare::kModRevisionEquals, {}, baseline}},
        {}, {progress, snapshot, job, gap, ready}));
    ASSERT_TRUE(WaitLog(leader, " partition=7 type=1 value=\n"));
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{key, Compare::kModRevisionEquals, {}, baseline}},
        {{progress, "2"}}, {key}));
    EtcdRevisionId deleted = 0;
    std::string marker;
    ST_ASSERT_OK(EtcdHelper::GetRevisioned(progress, false, marker, deleted, before));
    ASSERT_TRUE(WaitAssignmentEvent(0, deleted, 1));
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{key, Compare::kKeyNotExists}}, {{key, original}}));
    EtcdRevisionId restored = 0;
    std::string actual;
    ASSERT_NO_FATAL_FAILURE(ReadAssignment(actual, restored));
    ASSERT_TRUE(WaitAssignmentEvent(0, restored, 0));
    ASSERT_TRUE(hold_leader.Release());
    EXPECT_EQ(actual, original);
    EXPECT_GT(restored, sibling_revision);
    EXPECT_FALSE(cluster().MasterLogContains(
        0, "test_cvm_assignment_event revision=" + std::to_string(sibling_revision)));
#endif
}

TEST_F(SubmasterLayoutWatchTest, PaginatedSnapshotHandsOffToWatchAtNextRevision) {
#ifndef MOONCAKE_ENABLE_TEST_FAILPOINTS
    GTEST_SKIP() << "requires MOONCAKE_ENABLE_TEST_FAILPOINTS";
#else
    ASSERT_NO_FATAL_FAILURE(StartInitialMasters());
    constexpr uint32_t last_partition = cvm::kPartitionCount - 1;
    const auto& ns = cluster().ns();
    const auto first_key = cvm::AssignmentKey(ns, kPartition);
    const auto last_key = cvm::AssignmentKey(ns, last_partition);
    std::string first_raw;
    std::string last_raw;
    EtcdRevisionId first_mod = 0;
    EtcdRevisionId last_mod = 0;
    ASSERT_NO_FATAL_FAILURE(ReadAssignment(first_raw, first_mod));
    ASSERT_NO_FATAL_FAILURE(ReadAssignment(last_raw, last_mod, last_partition));
    const auto with_failure = [](const std::string& raw, std::string& output) {
        cvm::PartitionAssign assignment;
        ST_ASSERT_OK(cvm::EtcdViewStore::DeserializePartitionAssign(raw, assignment));
        assignment.migration_failures_ms = {1};
        ST_ASSERT_OK(cvm::EtcdViewStore::SerializePartitionAssign(assignment, output));
        ASSERT_NE(output, raw);
    };
    std::string updated_first;
    std::string updated_last;
    ASSERT_NO_FATAL_FAILURE(with_failure(first_raw, updated_first));
    ASSERT_NO_FATAL_FAILURE(with_failure(last_raw, updated_last));

    const auto dir = FailpointDirectory(kObserver);
    TestFailpoint trace(dir, "cvm_test_trace_layout_watch");
    TestFailpoint before_snapshot(dir, "cvm_before_assignment_snapshot");
    TestFailpoint first_page(dir, "etcd_after_assignment_first_page");
    TestFailpoint before_watch(dir, "cvm_before_assignment_watch");
    ASSERT_TRUE(trace.Arm());
    ASSERT_TRUE(before_snapshot.Arm());
    ASSERT_TRUE(before_watch.Arm());
    ASSERT_TRUE(cluster().StartMaster(kObserver)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return before_snapshot.Hit(); },
                                                kDefaultWaitMs, 50));
    ASSERT_TRUE(first_page.Arm());
    ASSERT_TRUE(before_snapshot.Release());
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return first_page.Hit(); },
                                                kDefaultWaitMs, 50));
    EtcdRevisionId first_page_revision = 0;
    std::ifstream first_page_hit(dir + "/etcd_after_assignment_first_page.hit");
    ASSERT_TRUE(first_page_hit >> first_page_revision);
    ASSERT_GT(first_page_revision, 0);
    first_page_hit.close();

    // Mutate a row already read in the first page and another near the end of
    // the range. A later page using "latest" would put a post-R row in the cache.
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{first_key, Compare::kModRevisionEquals, {}, first_mod},
         {last_key, Compare::kModRevisionEquals, {}, last_mod}},
        {{first_key, updated_first}, {last_key, updated_last}}));
    ASSERT_TRUE(first_page.Release());
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return before_watch.Hit(); },
                                                kDefaultWaitMs, 50));
    const auto snapshot = LastFullSnapshot(kObserver);
    ASSERT_EQ(snapshot.revision, first_page_revision);
    EXPECT_GT(snapshot.max_mod, 0);
    EXPECT_LE(snapshot.max_mod, first_page_revision);

    EtcdRevisionId pages_write = 0;
    std::string read_back;
    ASSERT_NO_FATAL_FAILURE(ReadAssignment(read_back, pages_write, last_partition));
    EXPECT_EQ(read_back, updated_last);
    ASSERT_GT(pages_write, snapshot.revision);
    EtcdRevisionId handoff_write = 0;
    ASSERT_NO_FATAL_FAILURE(RewriteAssignment(first_raw, pages_write, handoff_write));
    ASSERT_TRUE(before_watch.Release());
    ASSERT_TRUE(WaitAssignmentEvent(kObserver, pages_write, 0));
    ASSERT_TRUE(WaitAssignmentEvent(kObserver, pages_write, 0, last_partition));
    ASSERT_TRUE(WaitAssignmentEvent(kObserver, handoff_write, 0));
    EXPECT_EQ(LastFullSnapshot(kObserver).revision, snapshot.revision);
#endif
}

TEST_F(SubmasterLayoutWatchTest, AssignmentWatchRebuildsAfterCompaction) {
#ifndef MOONCAKE_ENABLE_TEST_FAILPOINTS
    GTEST_SKIP() << "requires MOONCAKE_ENABLE_TEST_FAILPOINTS";
#else
    if (!cluster().options().etcdEndpoints.empty() || FindEtcdctl().empty()) {
        GTEST_SKIP() << "requires test-owned etcd and etcdctl";
    }
    ASSERT_NO_FATAL_FAILURE(StartInitialMasters());
    TestFailpoint trace(FailpointDirectory(kObserver), "cvm_test_trace_layout_watch");
    TestFailpoint before_watch(FailpointDirectory(kObserver), "cvm_before_assignment_watch");
    ASSERT_TRUE(trace.Arm());
    ASSERT_TRUE(before_watch.Arm());
    ASSERT_TRUE(cluster().StartMaster(kObserver)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return before_watch.Hit(); },
                                                kDefaultWaitMs));
    const auto snapshot = LastFullSnapshot(kObserver);
    ASSERT_GT(snapshot.revision, 0);
    std::string original;
    EtcdRevisionId original_mod = 0;
    ASSERT_NO_FATAL_FAILURE(ReadAssignment(original, original_mod));
    ASSERT_LE(original_mod, snapshot.revision);
    cvm::PartitionAssign updated;
    ST_ASSERT_OK(cvm::EtcdViewStore::DeserializePartitionAssign(original, updated));
    updated.migration_failures_ms = {1};
    std::string updated_raw;
    ST_ASSERT_OK(cvm::EtcdViewStore::SerializePartitionAssign(updated, updated_raw));
    ASSERT_NE(updated_raw, original);
    EtcdRevisionId changed = 0;
    EtcdRevisionId compact_at = 0;
    ASSERT_NO_FATAL_FAILURE(RewriteAssignment(updated_raw, original_mod, changed));
    ASSERT_NO_FATAL_FAILURE(RewriteAssignment(original, changed, compact_at));
    ASSERT_GT(compact_at, snapshot.revision + 1);
    ASSERT_TRUE(CompactEtcd(compact_at));
    ASSERT_TRUE(before_watch.Release());

    ASSERT_TRUE(WaitLog(kObserver, "test_cvm_assignment_watch_compacted"));
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto rebuilt = LastFullSnapshot(kObserver);
            return rebuilt.revision >= compact_at && rebuilt.max_mod >= compact_at &&
                   rebuilt.max_mod <= rebuilt.revision;
        }, kDefaultWaitMs, 100));
    EtcdRevisionId next = 0;
    ASSERT_NO_FATAL_FAILURE(RewriteAssignment(updated_raw, compact_at, next));
    ASSERT_TRUE(WaitAssignmentEvent(kObserver, next, 0));

    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto object = NewKeyOnPartition(kPartition);
    ASSERT_FALSE(object.empty());
    ST_ASSERT_OK(Put(object, "after-watch-recovery"));
    ASSERT_TRUE(WaitStandbyCaughtUp(kPartition));
    const auto assignment = LoadPartition(kPartition);
    ASSERT_TRUE(assignment && !assignment->standby_ids.empty());
    const int owner = MasterIndexOf(assignment->primary_id);
    ASSERT_GE(owner, 0);
    const auto& recipient = assignment->standby_ids.front();
    const auto response = cluster().CvmPost(
        owner, "/reshard?partition_id=" + std::to_string(kPartition) +
                   "&target=" + recipient);
    ASSERT_EQ(response.status, 200) << response.body;
    ASSERT_TRUE(WaitPrimaryIs(kPartition, recipient));
    EXPECT_TRUE(WaitLog(kObserver, " partition=7 type=0 value=" + recipient + "|"));
    EXPECT_TRUE(WaitGetEquals(object, "after-watch-recovery"));
    EXPECT_TRUE(cluster().IsMasterAlive(kObserver));
#endif
}

TEST_F(SubmasterLayoutWatchTest, ReadyRequiresCurrentRegistrationAndAssignment) {
#ifndef MOONCAKE_ENABLE_TEST_FAILPOINTS
    GTEST_SKIP() << "requires MOONCAKE_ENABLE_TEST_FAILPOINTS";
#else
    std::array<TestFailpoint, 3> traces{{
        {FailpointDirectory(0), "cvm_test_trace_layout_watch"},
        {FailpointDirectory(1), "cvm_test_trace_layout_watch"},
        {FailpointDirectory(2), "cvm_test_trace_layout_watch"}}};
    for (auto& trace : traces) {
        ASSERT_TRUE(trace.Arm());
    }
    ASSERT_NO_FATAL_FAILURE(StartInitialMasters());
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto object = NewKeyOnPartition(kPartition);
    ASSERT_FALSE(object.empty());
    ST_ASSERT_OK(Put(object, "ready-after-materialization"));
    ASSERT_TRUE(WaitStandbyCaughtUp(kPartition));
    const auto before = LoadPartition(kPartition);
    ASSERT_TRUE(before && before->standby_ids.size() == 1);
    const auto target = before->standby_ids.front();
    const int victim = MasterIndexOf(before->primary_id);
    const int target_index = MasterIndexOf(target);
    ASSERT_GE(victim, 0);
    ASSERT_GE(target_index, 0);
    auto members = LoadMasters();
    const auto recipient = std::find_if(members.begin(), members.end(),
        [&](const auto& member) { return member.master_id == target; });
    ASSERT_NE(recipient, members.end());
    const auto registration = recipient->create_revision;
    const auto leader = std::find_if(members.begin(), members.end(),
        [&](const auto& member) { return member.master_id != before->primary_id; });
    ASSERT_NE(leader, members.end());
    const int evaluator = MasterIndexOf(leader->master_id);
    ASSERT_GE(evaluator, 0);

    TestFailpoint hold(FailpointDirectory(target_index), "cvm_before_partition_ready_7");
    ASSERT_TRUE(hold.Arm());
    cluster().KillMaster(victim);
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return hold.Hit(); },
                                                kDefaultWaitMs));
    const auto migrating = LoadPartition(kPartition);
    ASSERT_TRUE(migrating);
    ASSERT_EQ(migrating->primary_id, target);
    ASSERT_EQ(migrating->state, static_cast<int32_t>(cvm::PartitionState::kMigrating));
    ASSERT_GT(migrating->mod_revision, before->mod_revision);
    const auto key = cvm::PartitionReadyKey(cluster().ns(), kPartition);
    for (const auto& stale : {
             cvm::PartitionReadyValue(target, migrating->mod_revision, registration - 1),
             cvm::PartitionReadyValue(target, before->mod_revision, registration)}) {
        SCOPED_TRACE(stale);
        ST_ASSERT_OK(PutRecord(key, stale));
        ASSERT_TRUE(WaitLog(evaluator, "test_cvm_ready_evaluated partition=7 status=" +
                                          std::to_string(static_cast<int>(
                                              cvm::PartitionReadiness::kPending)) +
                                          " value=" + stale));
        const auto pending = LoadPartition(kPartition);
        ASSERT_TRUE(pending);
        EXPECT_EQ(pending->state, migrating->state);
        EXPECT_EQ(pending->mod_revision, migrating->mod_revision);
    }

    ASSERT_TRUE(hold.Release());
    ASSERT_TRUE(WaitPrimaryIs(kPartition, target)) << DescribePartition(kPartition);
    EXPECT_TRUE(WaitLog(target_index, "event=partition_materialized partition_id=7 "));
    const auto stamp = " assignment_rev=" + std::to_string(migrating->mod_revision) +
                       " registration_rev=" + std::to_string(registration);
    EXPECT_TRUE(WaitLog(target_index, " master=" + target + " epoch=" +
                                         std::to_string(migrating->epoch) + stamp));
    if (!FindEtcdctl().empty()) {
        const auto report = cvm::PartitionReadyValue(
            target, migrating->mod_revision, registration);
        EtcdRevisionId published = 0;
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] {
                published = ReadyPublicationRevision(evaluator, report);
                return published > migrating->mod_revision;
            }, kDefaultWaitMs, 100));
        EtcdLeaseId ready_lease = 0;
        EtcdLeaseId registration_lease = 0;
        ASSERT_NO_FATAL_FAILURE(ReadLeaseAt(key, published, ready_lease));
        ASSERT_NO_FATAL_FAILURE(ReadLeaseAt(
            cvm::MasterRegistrationKey(cluster().ns(), target), published,
            registration_lease));
        EXPECT_GT(ready_lease, 0);
        EXPECT_EQ(ready_lease, registration_lease);
    }
    EXPECT_TRUE(WaitGetEquals(object, "ready-after-materialization"));
#endif
}

}  // namespace
}  // namespace mooncake::st
