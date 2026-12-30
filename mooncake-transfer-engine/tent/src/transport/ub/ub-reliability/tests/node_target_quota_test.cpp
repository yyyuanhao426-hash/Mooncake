// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "node_target_quota.h"

#include <gtest/gtest.h>
#include <utility>

namespace mooncake::tent::ub {
namespace {

using State = TargetObjectState;

TEST(NodeTargetQuota, RetainedReservationFreezesLimitUntilProvenDestruction) {
    NodeTargetQuota::Registry registry;
    std::shared_ptr<NodeTargetQuota> owner, peer;
    EXPECT_TRUE(registry.acquire(0, owner).IsInvalidArgument());
    ASSERT_TRUE(registry.acquire(1, owner).ok());
    EXPECT_TRUE(owner->validateStaticDemand(1).ok());
    EXPECT_TRUE(owner->validateStaticDemand(2).IsInvalidArgument());
    ASSERT_TRUE(registry.acquire(1, peer).ok());
    ASSERT_EQ(owner, peer);
    auto ticket = owner->tryReserve();
    ASSERT_TRUE(ticket);
    EXPECT_EQ(peer->snapshot().creating_reserved, 1u);
    EXPECT_FALSE(peer->tryReserve());
    EXPECT_EQ(owner->snapshot().rejected_reservations, 1u);
    ASSERT_TRUE(owner->transition(*ticket, State::kActive).ok());
    EXPECT_EQ(peer->snapshot().active, 1u);
    EXPECT_TRUE(peer->releaseUnallocated(*ticket).IsInvalidArgument());
    EXPECT_TRUE(
        peer->releaseAfterProvenDestruction(*ticket, true).IsInvalidArgument());
    ASSERT_TRUE(owner->transition(*ticket, State::kRetiringDeleting).ok());
    EXPECT_EQ(peer->snapshot().retiring_deleting, 1u);
    EXPECT_TRUE(owner->releaseAfterProvenDestruction(*ticket, false)
                    .IsInvalidArgument());
    ASSERT_TRUE(owner->transition(*ticket, State::kQuarantinedUnproven).ok());
    owner.reset();
    peer.reset();

    EXPECT_TRUE(registry.acquire(2, owner).IsInvalidArgument());
    ASSERT_TRUE(registry.acquire(1, owner).ok());
    EXPECT_EQ(owner->snapshot().quarantined_unproven, 1u);
    EXPECT_FALSE(owner->tryReserve());
    ASSERT_TRUE(owner->releaseAfterProvenDestruction(*ticket, true).ok());
    EXPECT_FALSE(ticket->valid());
    EXPECT_EQ(owner->snapshot().total_occupied, 0u);
    owner.reset();
    ASSERT_TRUE(registry.acquire(2, peer).ok());
    EXPECT_EQ(peer->limit(), 2u);
}

TEST(NodeTargetQuota, IllegalTransitionsPreserveReservation) {
    NodeTargetQuota::Registry registry;
    std::shared_ptr<NodeTargetQuota> quota;
    ASSERT_TRUE(registry.acquire(1, quota).ok());
    for (auto from :
         {State::kCreatingReserved, State::kActive, State::kRetiringDeleting}) {
        auto ticket = quota->tryReserve();
        ASSERT_TRUE(ticket);
        if (from != State::kCreatingReserved) {
            ASSERT_TRUE(quota->transition(*ticket, State::kActive).ok());
        }
        if (from == State::kRetiringDeleting) {
            ASSERT_TRUE(quota->transition(*ticket, from).ok());
        }
        auto reject = [&](State next) {
            const auto before = ticket->state();
            EXPECT_TRUE(quota->transition(*ticket, next).IsInvalidArgument());
            EXPECT_EQ(ticket->state(), before);
            EXPECT_EQ(quota->snapshot().total_occupied, 1u);
        };
        reject(from);
        reject(from == State::kCreatingReserved ? State::kRetiringDeleting
                                                : State::kCreatingReserved);
        ASSERT_TRUE(
            quota->transition(*ticket, State::kQuarantinedUnproven).ok());
        reject(State::kActive);
        EXPECT_TRUE(quota->releaseUnallocated(*ticket).IsInvalidArgument());
        ASSERT_TRUE(quota->releaseAfterProvenDestruction(*ticket, true).ok());
    }
}

TEST(NodeTargetQuota, RejectsForeignMovedAndReleasedTickets) {
    NodeTargetQuota::Registry first, second;
    std::shared_ptr<NodeTargetQuota> a, b;
    ASSERT_TRUE(first.acquire(1, a).ok());
    ASSERT_TRUE(second.acquire(1, b).ok());
    auto left = a->tryReserve(), right = b->tryReserve();
    ASSERT_TRUE(left && right);
    ASSERT_EQ(left->ticketId(), right->ticketId());
    TargetQuotaTicket moved = std::move(*left);
    for (auto* invalid : {&*left, &*right}) {
        EXPECT_TRUE(
            a->transition(*invalid, State::kActive).IsInvalidArgument());
        EXPECT_TRUE(a->releaseUnallocated(*invalid).IsInvalidArgument());
        EXPECT_TRUE(a->releaseAfterProvenDestruction(*invalid, true)
                        .IsInvalidArgument());
    }
    EXPECT_EQ(a->snapshot().creating_reserved, 1u);
    EXPECT_EQ(b->snapshot().creating_reserved, 1u);
    ASSERT_TRUE(a->releaseUnallocated(moved).ok());
    EXPECT_TRUE(a->releaseUnallocated(moved).IsInvalidArgument());
    ASSERT_TRUE(b->releaseUnallocated(*right).ok());
    EXPECT_EQ(a->snapshot().total_occupied, 0u);
    EXPECT_EQ(b->snapshot().total_occupied, 0u);
}

TEST(NodeTargetQuota, OverwritingAndDroppingTicketsKeepSlotsCharged) {
    NodeTargetQuota::Registry registry;
    std::shared_ptr<NodeTargetQuota> quota;
    ASSERT_TRUE(registry.acquire(2, quota).ok());
    {
        auto first = quota->tryReserve(), second = quota->tryReserve();
        ASSERT_TRUE(first && second);
        const auto id = second->ticketId();
        *first = std::move(*second);
        EXPECT_FALSE(second->valid());
        EXPECT_EQ(first->ticketId(), id);
        EXPECT_EQ(quota->snapshot().leaked_tickets, 1u);
    }
    const auto snapshot = quota->snapshot();
    EXPECT_EQ(snapshot.leaked_tickets, 2u);
    EXPECT_EQ(snapshot.total_occupied, 2u);
    EXPECT_FALSE(quota->tryReserve());
}

TEST(NodeTargetQuota, TicketsMayOutliveTheirRegistry) {
    TargetQuotaTicket first, second;
    {
        NodeTargetQuota::Registry registry;
        std::shared_ptr<NodeTargetQuota> quota;
        ASSERT_TRUE(registry.acquire(2, quota).ok());
        auto a = quota->tryReserve(), b = quota->tryReserve();
        ASSERT_TRUE(a && b);
        first = std::move(*a);
        second = std::move(*b);
        EXPECT_EQ(quota->snapshot().total_occupied, 2u);
        EXPECT_EQ(quota->snapshot().leaked_tickets, 0u);
    }
    const auto id = second.ticketId();
    first = std::move(second);
    EXPECT_FALSE(second.valid());
    EXPECT_EQ(first.ticketId(), id);
}

}  // namespace
}  // namespace mooncake::tent::ub
