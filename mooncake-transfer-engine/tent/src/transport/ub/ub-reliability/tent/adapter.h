// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tent/transport/ub/urma_adapter.h"
#include "ub_reliability/device.h"
#include "install.h"

namespace mooncake::ub_reliability {

// Pass the result to UbTransport. The caller owns SDK initialization and
// supplies an existing NIC_UB topology entry and verified physical RM rails.
// The two peers may publish different rail orders and counts.
std::shared_ptr<tent::ub::UrmaAdapter> makeTentAdapter(
    tent::ub::DeviceInfo logical, std::vector<Rail> rails, Options options = {},
    std::vector<std::vector<std::string>> adjacent = {},
    std::vector<tent::ub::InstallPlan::PeerGraph> graphs = {});

}  // namespace mooncake::ub_reliability
