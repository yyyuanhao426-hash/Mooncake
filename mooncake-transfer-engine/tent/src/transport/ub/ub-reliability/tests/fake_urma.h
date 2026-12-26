// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "ub_reliability/device.h"

#include <deque>
#include <map>

namespace fake {
// Captures native calls after logical handles have been translated. Descriptor
// pointers are valid only until the corresponding logical completion.
struct Call {
    uint32_t rail;
    uint64_t token;
    urma_jfs_wr_t tx;
    urma_jfr_wr_t rx;
    bool receive;
    bool jfr;
    urma_jetty_t* jetty{};
    urma_jfc_t* jfc{};
};
struct State {
    bool loopback{}, hold_marker{};
    uint32_t next_id{10};
    int resets{}, sq_busy{}, non_ctp{};
    std::vector<uint32_t> lengths;
    int live{}, flushes{}, fail_registration{}, fail_create{};
    int reject{}, unknown{}, poll_error{};
    std::map<std::pair<uint32_t, uint8_t>, int> import_errors;
    size_t import_attempts{};
    size_t target_releases{};
    std::function<void()> on_target_import;
    std::function<void()> on_create_jetty, on_delete_jetty;
    int fail_unimport_target{};
    std::map<std::pair<uint32_t, uint8_t>, int> segment_errors;
    std::map<std::pair<uint32_t, uint8_t>, size_t> segment_attempts;
    void (*on_segment_import)(){};
    std::vector<Call> calls;
    std::map<urma_jetty_t*, urma_jfc_t*> send_cq;
    std::map<urma_jfr_t*, urma_jfc_t*> recv_cq;
    std::map<urma_jfc_t*, std::deque<urma_cr_t>> cq;
    void finish(size_t i, uint32_t bytes = 0,
                urma_cr_status_t status = URMA_CR_SUCCESS);
};
extern State state;
}  // namespace fake
