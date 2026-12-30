// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "fake_urma.h"
#include <cstdio>

// Exercise the real discovery, RM context and default UbTransport factory.
// No symbols in this translation unit are linked into the production adapter.
extern "C" {
urma_status_t urma_init(urma_init_attr_t*) { return URMA_SUCCESS; }
urma_status_t urma_uninit() { return URMA_SUCCESS; }

urma_device_t** urma_get_device_list(int* n) {
    static urma_device_t nic[3]{};
    static urma_device_t* devices[] = {&nic[0], &nic[1], &nic[2]};
    for (int i = 0; i < 3; ++i) {
        std::snprintf(nic[i].name, sizeof(nic[i].name), "%s%d",
                      i ? "udma" : "bonding", i);
        std::snprintf(nic[i].path, sizeof(nic[i].path), "/fake/%d", i);
    }
    *n = 3;
    return devices;
}
void urma_free_device_list(urma_device_t**) {}
urma_eid_info_t* urma_get_eid_list(urma_device_t* dev, uint32_t* count) {
    static urma_eid_info_t entry[3]{};
    int id = dev->path[6] - '0';
    entry[id].eid.raw[15] = id + 1;
    entry[id].eid_index = 0;
    *count = 1;
    return &entry[id];
}
void urma_free_eid_list(urma_eid_info_t*) {}
urma_status_t urma_query_device(urma_device_t* device,
                                urma_device_attr_t* attr) {
    *attr = {};
    auto& caps = attr->dev_cap;
    caps.max_jfc = 32;
    caps.max_jetty = 512;
    caps.max_jfc_depth = 128;
    caps.max_jfr_depth = 128;
    caps.max_jfs_depth = 64;
    caps.max_jfs_sge = 1;
    caps.max_jfr_sge = 1;
    caps.max_jfs_rsge = 1;
    caps.trans_mode = URMA_TM_RM;
    caps.priority_info[0].tp_type.bs.ctp = 1;
    if (fake::state.consume(fake::Failure::kPortDown)) {
        attr->port_cnt = 1;
        attr->port_attr[0].state = URMA_PORT_DOWN;
    }
    if (fake::state.consume(fake::Failure::kNoReceiveSge)) caps.max_jfr_sge = 0;
    if (fake::state.consume(fake::Failure::kNoCtp))
        caps.priority_info[0].tp_type.bs.ctp = 0;
    if (fake::state.asymmetric_limits) {
        const bool first = device->path[6] == '1';
        caps.max_read_size = first ? 16384 : 4096;
        caps.max_write_size = first ? 8192 : 16384;
    }
    return URMA_SUCCESS;
}
urma_context_t* urma_create_context(urma_device_t* dev, uint32_t index) {
    auto* ctx = new urma_context_t{};
    ctx->dev = dev;
    uint32_t n;
    ctx->eid = urma_get_eid_list(dev, &n)->eid;
    ctx->eid_index = index;
    ctx->async_fd = -1;
    ++fake::state.live;
    return ctx;
}
urma_status_t urma_delete_context(urma_context_t* ctx) {
    delete ctx;
    --fake::state.live;
    return URMA_SUCCESS;
}
urma_status_t urma_user_ctl(urma_context_t*, urma_user_ctl_in_t*,
                            urma_user_ctl_out_t*) {
    return URMA_FAIL;
}
urma_status_t urma_bind_jetty(urma_jetty_t*, urma_target_jetty_t*) {
    return URMA_FAIL;
}
urma_status_t urma_unbind_jetty(urma_jetty_t*) { return URMA_FAIL; }
urma_jfce_t* urma_create_jfce(urma_context_t*) { return nullptr; }
urma_status_t urma_delete_jfce(urma_jfce_t*) { return URMA_FAIL; }
}
