// Unit tests for the store lease loop period: environment resolution with
// clamping, and the gflag -> environment bridge the standalone client uses.
//
// No etcd, master process or clock is needed. The period itself only changes
// the lease loop's deadline, so the contract worth pinning here is "which
// value does the loop end up with".

#include "client_service.h"

#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include <cstdlib>
#include <string>

// Test-only flags: one stays at its default forever, the other is set
// explicitly by the test that needs a non-default flag.
DEFINE_int32(test_lease_interval_default_flag, 3, "never set explicitly");
DEFINE_int32(test_lease_interval_explicit_flag, 3, "set explicitly by a test");

namespace mooncake::test {
namespace {

constexpr char kEnv[] = "MC_STORE_LEASE_INTERVAL_SEC";

class StoreLeaseIntervalEnvTest : public ::testing::Test {
   protected:
    void TearDown() override { ::unsetenv(kEnv); }
};

TEST_F(StoreLeaseIntervalEnvTest, UnsetKeepsTheProductionDefault) {
    ::unsetenv(kEnv);
    EXPECT_EQ(kDefaultStoreLeaseIntervalSec, 3);
    EXPECT_EQ(ResolveStoreLeaseIntervalSec(), kDefaultStoreLeaseIntervalSec);
}

TEST_F(StoreLeaseIntervalEnvTest, AcceptsEveryValueInRange) {
    EXPECT_EQ(kMinStoreLeaseIntervalSec, 1);
    EXPECT_EQ(kMaxStoreLeaseIntervalSec, 5);
    for (int sec = kMinStoreLeaseIntervalSec; sec <= kMaxStoreLeaseIntervalSec;
         ++sec) {
        ::setenv(kEnv, std::to_string(sec).c_str(), 1);
        EXPECT_EQ(ResolveStoreLeaseIntervalSec(), sec) << "sec=" << sec;
    }
}

TEST_F(StoreLeaseIntervalEnvTest, ClampsIntegersOutsideTheRange) {
    // Below the floor: faster than 1s buys no latency and only adds etcd load.
    for (const char* value : {"0", "-1", "-3"}) {
        ::setenv(kEnv, value, 1);
        EXPECT_EQ(ResolveStoreLeaseIntervalSec(), kMinStoreLeaseIntervalSec)
            << "value=" << value;
    }
    // Above the ceiling: the 10s TTL needs two keepalive chances.
    for (const char* value : {"6", "9", "3600"}) {
        ::setenv(kEnv, value, 1);
        EXPECT_EQ(ResolveStoreLeaseIntervalSec(), kMaxStoreLeaseIntervalSec)
            << "value=" << value;
    }
    // strtol saturates instead of wrapping on overflow.
    ::setenv(kEnv, "99999999999999999999", 1);
    EXPECT_EQ(ResolveStoreLeaseIntervalSec(), kMaxStoreLeaseIntervalSec);
}

TEST_F(StoreLeaseIntervalEnvTest, FallsBackToTheDefaultOnGarbage) {
    for (const char* value : {"", "abc", "2.5", "3s", "1 2", "+", "-"}) {
        ::setenv(kEnv, value, 1);
        EXPECT_EQ(ResolveStoreLeaseIntervalSec(), kDefaultStoreLeaseIntervalSec)
            << "value=" << value;
    }
}

// ---- gflag -> environment bridge ----

TEST(StoreLeaseIntervalFlagTest, DefaultFlagNeverOverridesTheEnvironment) {
    ::setenv(kEnv, "5", 1);
    ApplyFlagEnvIfExplicitlySet("test_lease_interval_default_flag", kEnv, "1");
    EXPECT_EQ(std::string(std::getenv(kEnv)), "5");
    ::unsetenv(kEnv);
}

TEST(StoreLeaseIntervalFlagTest, ExplicitFlagOverridesTheEnvironment) {
    ::setenv(kEnv, "5", 1);
    gflags::CommandLineFlagInfo info;
    ASSERT_TRUE(gflags::GetCommandLineFlagInfo(
        "test_lease_interval_explicit_flag", &info));
    ASSERT_TRUE(info.is_default);

    // SetCommandLineOption marks the flag as explicitly set, the same way a
    // command line argument does (it returns a description, not an error).
    gflags::SetCommandLineOption("test_lease_interval_explicit_flag", "1");
    ASSERT_TRUE(gflags::GetCommandLineFlagInfo(
        "test_lease_interval_explicit_flag", &info));
    ASSERT_FALSE(info.is_default);

    ApplyFlagEnvIfExplicitlySet("test_lease_interval_explicit_flag", kEnv, "1");
    EXPECT_EQ(std::string(std::getenv(kEnv)), "1");
    ::unsetenv(kEnv);
}

TEST(StoreLeaseIntervalFlagTest, UnknownFlagLeavesTheEnvironmentAlone) {
    ::setenv(kEnv, "5", 1);
    ApplyFlagEnvIfExplicitlySet("no_such_flag_at_all", kEnv, "1");
    EXPECT_EQ(std::string(std::getenv(kEnv)), "5");
    ::unsetenv(kEnv);
}

}  // namespace
}  // namespace mooncake::test
