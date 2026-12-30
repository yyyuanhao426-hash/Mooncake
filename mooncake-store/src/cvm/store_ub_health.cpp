// Store UB health report: JSON codec + the leader-side truth table.
//
// Design: docs/analyze/store-ub-health-isolation-design.md §3.2 / §4.2.
// No etcd, no clock, no logging here: callers decide what a false return means
// (store side: skip this cycle; leader side: fall back to the lease path).

#include "cvm/store_ub_health.h"

#include <limits>
#include <memory>
#include <utility>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

namespace mooncake {
namespace cvm {

namespace {

// Accepts any non-negative integral JSON number (writers may emit int or uint).
bool ReadUint64(const Json::Value& value, uint64_t& out) {
    if (!value.isIntegral()) return false;
    if (value.isUInt64()) {
        out = value.asUInt64();
        return true;
    }
    const auto signed_value = value.asInt64();
    if (signed_value < 0) return false;
    out = static_cast<uint64_t>(signed_value);
    return true;
}

}  // namespace

const char* UbHealthStateName(UbHealthState state) {
    switch (state) {
        case UbHealthState::kNoReport:
            return "no_report";
        case UbHealthState::kHealthy:
            return "healthy";
        case UbHealthState::kAllDown:
            return "all_down";
        case UbHealthState::kAmbiguous:
            return "ambiguous";
    }
    return "unknown";
}

bool SerializeStoreUbHealthReport(const StoreUbHealthReport& report,
                                  std::string& out) {
    try {
        Json::Value root(Json::objectValue);
        root["store_instance_id"] = report.store_instance_id;
        root["report_ts_ms"] = Json::Int64(report.report_ts_ms);
        root["ports_generation"] = Json::UInt64(report.ports_generation);
        root["ports_total"] = Json::UInt(report.ports_total);
        Json::Value ports(Json::arrayValue);
        for (const auto& entry : report.ports) {
            Json::Value item(Json::objectValue);
            item["entity"] = entry.entity;
            item["port"] = Json::UInt(entry.port);
            item["state"] = entry.state;
            ports.append(item);
        }
        root["ports"] = std::move(ports);
        Json::StreamWriterBuilder builder;
        builder["indentation"] = "";
        out = Json::writeString(builder, root);
        return true;
    } catch (const std::exception&) {
        return false;
    }
}

bool ParseStoreUbHealthReport(std::string_view in, StoreUbHealthReport& out) {
    try {
        Json::CharReaderBuilder builder;
        std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
        Json::Value root;
        std::string errors;
        if (!reader->parse(in.data(), in.data() + in.size(), &root, &errors)) {
            return false;
        }
        if (!root.isObject()) return false;

        StoreUbHealthReport report;
        const Json::Value& instance = root["store_instance_id"];
        if (!instance.isString()) return false;
        report.store_instance_id = instance.asString();

        // Optional scalars: absent means "not reported", present but not an
        // integral means the report is malformed.
        if (root.isMember("report_ts_ms")) {
            const Json::Value& ts = root["report_ts_ms"];
            if (!ts.isIntegral()) return false;
            report.report_ts_ms = ts.asInt64();
        }
        if (root.isMember("ports_generation")) {
            if (!ReadUint64(root["ports_generation"],
                            report.ports_generation)) {
                return false;
            }
        }

        const Json::Value& ports = root["ports"];
        if (!ports.isArray()) return false;
        report.ports.reserve(ports.size());
        for (const auto& item : ports) {
            if (!item.isObject()) return false;
            const Json::Value& entity = item["entity"];
            const Json::Value& state = item["state"];
            if (!entity.isString() || !state.isString()) return false;
            uint64_t port_id = 0;
            if (!ReadUint64(item["port"], port_id) ||
                port_id > std::numeric_limits<uint32_t>::max()) {
                return false;
            }
            UbPortReportEntry entry;
            entry.entity = entity.asString();
            entry.port = static_cast<uint32_t>(port_id);
            entry.state = state.asString();
            report.ports.push_back(std::move(entry));
        }

        // ports_total is informational; the verdict always counts the entries
        // that are actually present.
        if (root.isMember("ports_total")) {
            uint64_t total = 0;
            if (!ReadUint64(root["ports_total"], total) ||
                total > std::numeric_limits<uint32_t>::max()) {
                return false;
            }
            report.ports_total = static_cast<uint32_t>(total);
        } else {
            report.ports_total = static_cast<uint32_t>(report.ports.size());
        }

        out = std::move(report);
        return true;
    } catch (const std::exception&) {
        return false;
    }
}

UbHealthState EvaluateStoreUbHealth(const StoreUbHealthReport& report) {
    size_t up = 0;
    size_t down = 0;
    for (const auto& entry : report.ports) {
        if (entry.state == kUbPortStateUp) {
            ++up;
        } else if (entry.state == kUbPortStateDown ||
                   entry.state == kUbPortStateDegraded) {
            ++down;
        }
        // "unknown" and any unrecognized spelling count as neither.
    }
    if (up > 0) return UbHealthState::kHealthy;
    if (down > 0) return UbHealthState::kAllDown;
    return UbHealthState::kAmbiguous;
}

bool WantStoreSegmentIsolated(bool lease_live, bool current_isolated,
                              UbHealthState ub) {
    if (!lease_live) return true;
    switch (ub) {
        case UbHealthState::kAllDown:
            return true;
        case UbHealthState::kHealthy:
        case UbHealthState::kNoReport:
            return false;
        case UbHealthState::kAmbiguous:
            return current_isolated;
    }
    return current_isolated;
}

}  // namespace cvm
}  // namespace mooncake
