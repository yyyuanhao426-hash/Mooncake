#include "cvm/cvm_http_server.h"

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <glog/logging.h>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

#include "cvm/etcd_view_store.h"
#include "cvm/ha_policy.h"

namespace mooncake {
namespace cvm {

namespace {

// PartitionState 数值 → 稳定字符串（视图 JSON 用，防前端耦合枚举值）。
const char* PartitionStateName(int32_t state) {
    switch (static_cast<PartitionState>(state)) {
        case PartitionState::kStable:
            return "kStable";
        case PartitionState::kMigrating:
            return "kMigrating";
        default:
            return "unknown";
    }
}

template <typename UInt>
bool ParseUnsigned(std::string_view input, UInt& out) {
    if (input.empty()) return false;
    UInt parsed{};
    const auto end = input.data() + input.size();
    const auto result = std::from_chars(input.data(), end, parsed);
    if (result.ec != std::errc{} || result.ptr != end) return false;
    out = parsed;
    return true;
}

bool ParseUintParam(const std::string_view& value, uint32_t& out) {
    return value.size() <= 10 && ParseUnsigned(value, out);
}

bool ParseUint64Param(const std::string_view& value, uint64_t& out) {
    return value.size() <= 20 && ParseUnsigned(value, out);
}

// 小数十进制解析 string_view → double（[0,1) 比率参数用，拒多余字符）。
bool ParseDoubleParam(const std::string_view& sv, double& out) {
    if (sv.empty() || sv.size() > 31) {
        return false;
    }
    bool seen_dot = false, seen_digit = false;
    for (const char c : sv) {
        if (c >= '0' && c <= '9') {
            seen_digit = true;
        } else if (c == '.' && !seen_dot) {
            seen_dot = true;
        } else {
            return false;
        }
    }
    if (!seen_digit) return false;
    out = std::strtod(std::string(sv).c_str(), nullptr);
    return true;
}

// JSON 字符串值最小转义（引号/反斜杠/控制字符），错误 reason 内嵌库
// detail 时防止破坏响应体。
std::string JsonEscape(const std::string& in) {
    std::string out;
    out.reserve(in.size());
    for (const char c : in) {
        switch (c) {
            case '"':
                out += "\\\"";
                break;
            case '\\':
                out += "\\\\";
                break;
            case '\n':
            case '\r':
            case '\t':
                out += ' ';
                break;
            default:
                if (static_cast<unsigned char>(c) < 0x20) {
                    out += ' ';
                } else {
                    out += c;
                }
                break;
        }
    }
    return out;
}

}  // namespace

CvmHttpServer::CvmHttpServer(Config config)
    : config_(std::move(config)),
      server_(std::make_unique<coro_http::coro_http_server>(
          4, config_.port, config_.host)) {
    if (const char* token = std::getenv("MOONCAKE_CVM_ADMIN_TOKEN"); token) {
        admin_token_ = token;
    }
    InitRoutes();
}

CvmHttpServer::~CvmHttpServer() { Stop(); }

bool CvmHttpServer::AuthorizeWrite(
    coro_http::coro_http_request& request,
    coro_http::coro_http_response& response, const char* operation) const {
    // An unproxied loopback listener trusts local administrators. Remote
    // listeners and proxied deployments should require an explicit token.
    bool allowed = false;
    if (admin_token_.empty()) {
        allowed = (config_.host == "127.0.0.1" || config_.host == "::1") &&
                  request.get_header_value("Forwarded").empty() &&
                  request.get_header_value("X-Forwarded-For").empty() &&
                  request.get_header_value("Origin").empty();
    } else {
        auto supplied = request.get_header_value("Authorization");
        constexpr std::string_view scheme = "Bearer ";
        if (supplied.starts_with(scheme)) {
            supplied.remove_prefix(scheme.size());
            if (supplied.size() == admin_token_.size()) {
                unsigned char difference = 0;
                for (size_t i = 0; i < supplied.size(); ++i) {
                    difference |= static_cast<unsigned char>(supplied[i]) ^
                                  static_cast<unsigned char>(admin_token_[i]);
                }
                allowed = difference == 0;
            }
        }
    }
    if (!allowed) {
        LOG_EVERY_N(WARNING, 20)
            << "event=cvm_http_write_denied namespace=" << config_.cluster_namespace
            << " operation=" << operation;
        response.set_status_and_content(coro_http::status_type::forbidden,
                                        "CVM write authorization required");
        return false;
    }
    LOG(INFO) << "event=cvm_http_write_authorized namespace="
              << config_.cluster_namespace << " operation=" << operation
              << " auth=" << (admin_token_.empty() ? "loopback" : "bearer");
    return true;
}

void CvmHttpServer::InitRoutes() {
    using namespace coro_http;

    server_->set_http_handler<GET>(
        "/segment_view",
        [this](coro_http_request& req, coro_http_response& resp) {
            (void)req;
            std::string json = GetSegmentViewJson();
            if (json.empty()) {
                resp.set_status_and_content(
                    status_type::not_found, "segment view not found");
                return;
            }
            resp.add_header("Content-Type", "application/json");
            resp.set_status_and_content(status_type::ok, json);
        });

    server_->set_http_handler<GET>(
        "/health", [](coro_http_request& req, coro_http_response& resp) {
            (void)req;
            resp.set_status_and_content(status_type::ok, "OK");
        });

    server_->set_http_handler<GET>(
        "/readiness", [this](coro_http_request&, coro_http_response& resp) {
            const bool ready = config_.can_serve && config_.can_serve();
            Json::Value result(Json::objectValue);
            result["ready"] = ready;
            result["leader"] = config_.is_leader && config_.is_leader();
            Json::StreamWriterBuilder builder;
            builder["indentation"] = "";
            resp.add_header("Content-Type", "application/json");
            resp.set_status_and_content(
                ready ? status_type::ok : status_type::service_unavailable,
                Json::writeString(builder, result));
        });

    const auto partition_assignments = [this](coro_http_request&,
                                              coro_http_response& resp) {
        std::string json = GetPartitionAssignmentsJson();
        if (json.empty()) {
            resp.set_status_and_content(
                status_type::internal_server_error,
                "partition assignments unavailable (etcd read failed)");
            return;
        }
        resp.add_header("Content-Type", "application/json");
        resp.set_status_and_content(status_type::ok, json);
    };
    server_->set_http_handler<GET>("/partitions", partition_assignments);
    if (!config_.fixed_partitions) {
        server_->set_http_handler<GET>("/ring_slots", partition_assignments);
    }

    // §16.16.7 管理员 reshard 入口：
    //   POST /reshard?partition_id=<0..1023>&target=<master_id>
    // 源自动取当前 owner，后续由目标侧 driver 断点续传；幂等重发安全。
    server_->set_http_handler<POST>(
        "/reshard",
        [this](coro_http_request& req, coro_http_response& resp) {
            if (!AuthorizeWrite(req, resp, "reshard")) return;
            uint32_t partition_id = 0;
            auto partition_id_arg = req.get_query_value("partition_id");
            if (!config_.fixed_partitions && partition_id_arg.empty()) {
                partition_id_arg = req.get_query_value("partition");
                if (partition_id_arg.empty()) {
                    partition_id_arg = req.get_query_value("rank");
                }
            }
            const auto target_sv = req.get_query_value("target");
            std::string json;
            ErrorCode err = ErrorCode::INVALID_PARAMS;
            const auto limit = config_.fixed_partitions
                                   ? kPartitionCount
                                   : kLegacyHashPartitionCount;
            if (ParseUintParam(partition_id_arg, partition_id) &&
                partition_id < limit) {
                err = TriggerReshard(partition_id, std::string(target_sv), json,
                                     req.get_query_value("force") == "true");
            } else {
                json =
                    R"({"status":"error","reason":"invalid or missing partition_id"})";
            }
            resp.add_header("Content-Type", "application/json");
            switch (err) {
                case ErrorCode::OK:
                    resp.set_status_and_content(status_type::ok, json);
                    break;
                case ErrorCode::INVALID_PARAMS:
                    resp.set_status_and_content(status_type::bad_request,
                                                json);
                    break;
                case ErrorCode::ETCD_KEY_NOT_EXIST:
                    resp.set_status_and_content(status_type::not_found, json);
                    break;
                case ErrorCode::ETCD_TRANSACTION_FAIL:
                case ErrorCode::STALE_ROUTE:
                    resp.set_status_and_content(status_type::conflict, json);
                    break;
                default:
                    resp.set_status_and_content(
                        status_type::internal_server_error, json);
                    break;
            }
        });

    const auto write_status = [](coro_http_response& resp, ErrorCode err) {
        auto status = status_type::internal_server_error;
        if (err == ErrorCode::OK)
            status = status_type::ok;
        else if (err == ErrorCode::INVALID_PARAMS)
            status = status_type::bad_request;
        else if (err == ErrorCode::ETCD_KEY_NOT_EXIST)
            status = status_type::not_found;
        else if (err == ErrorCode::ETCD_TRANSACTION_FAIL)
            status = status_type::conflict;
        resp.add_header("Content-Type", "application/json");
        resp.set_status_and_content(
            status, R"({"status":")" + JsonEscape(toString(err)) + R"("})");
    };
    server_->set_http_handler<POST>(
        "/reshard/batch",
        [this, write_status](coro_http_request& req, coro_http_response& resp) {
            if (!AuthorizeWrite(req, resp, "reshard_batch")) return;
            const std::string_view body = req.get_body();
            Json::Value root;
            Json::CharReaderBuilder builder;
            std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
            std::string errors;
            if (body.empty() ||
                !reader->parse(body.data(), body.data() + body.size(), &root,
                               &errors) ||
                !root.isArray() || root.empty() || root.size() > 1024) {
                return write_status(resp, ErrorCode::INVALID_PARAMS);
            }
            std::vector<PinnedPartition> requests;
            for (const auto& item : root) {
                if (!item.isObject()) {
                    return write_status(resp, ErrorCode::INVALID_PARAMS);
                }
                const auto& id = item[config_.fixed_partitions ||
                                              item.isMember("partition_id")
                                          ? "partition_id"
                                          : "partition"];
                if (!id.isUInt() || !item["target"].isString() ||
                    (item.isMember("force") && !item["force"].isBool())) {
                    return write_status(resp, ErrorCode::INVALID_PARAMS);
                }
                requests.push_back({id.asUInt(), item["target"].asString(),
                                    item["force"].asBool()});
            }
            write_status(resp, QueueMigrations(requests, false));
        });

    server_->set_http_handler<POST>(
        "/rebalance",
        [this, write_status](coro_http_request& req, coro_http_response& resp) {
            if (req.get_query_value("dry_run") == "true") {
                const auto preview = config_.preview_rebalance
                                         ? config_.preview_rebalance()
                                         : RebalancePreview{"unavailable", {}};
                Json::Value result(Json::arrayValue);
                if (preview.move) {
                    Json::Value entry;
                    entry["partition_id"] =
                        Json::UInt(preview.move->partition_id);
                    entry["source"] = preview.move->donor_id;
                    entry["target"] = preview.move->receiver_id;
                    result.append(entry);
                }
                Json::StreamWriterBuilder builder;
                builder["indentation"] = "";
                resp.add_header("Content-Type", "application/json");
                resp.add_header("X-Mooncake-Rebalance-Status", preview.status);
                if (req.get_query_value("format") == "v2") {
                    Json::Value versioned(Json::objectValue);
                    versioned["status"] = preview.status;
                    versioned["leader"] = config_.is_leader && config_.is_leader();
                    versioned["moves"] = std::move(result);
                    result = std::move(versioned);
                }
                resp.set_status_and_content(status_type::ok,
                                            Json::writeString(builder, result));
                return;
            }
            if (!AuthorizeWrite(req, resp, "rebalance")) return;
            write_status(resp, UpdateControl([](RebalanceControl& control) {
                             if (control.request_seq == UINT64_MAX)
                                 return ErrorCode::INVALID_PARAMS;
                             ++control.request_seq;
                             return ErrorCode::OK;
                         }));
        });
    for (const bool paused : {true, false}) {
        server_->set_http_handler<POST>(
            paused ? "/rebalance/pause" : "/rebalance/resume",
            [this, write_status, paused](coro_http_request& req,
                                         coro_http_response& resp) {
                if (!AuthorizeWrite(req, resp,
                                    paused ? "rebalance_pause" : "rebalance_resume"))
                    return;
                write_status(resp,
                             UpdateControl([&](RebalanceControl& control) {
                                 control.paused = paused;
                                 return ErrorCode::OK;
                             }));
            });
    }
    server_->set_http_handler<POST>(
        "/partition/:pid/pin",
        [this, write_status](coro_http_request& req, coro_http_response& resp) {
            if (!AuthorizeWrite(req, resp, "partition_pin")) return;
            uint32_t partition_id = 0;
            const auto pid = req.params_.find("pid");
            if (pid == req.params_.end() ||
                !ParseUintParam(pid->second, partition_id)) {
                return write_status(resp, ErrorCode::INVALID_PARAMS);
            }
            write_status(resp,
                         QueueMigrations(
                             {{partition_id,
                               std::string(req.get_query_value("target")),
                               req.get_query_value("force") == "true"}},
                             true));
        });

    for (const bool unpin : {true, false}) {
        server_->set_http_handler<POST>(
            unpin ? "/partition/:pid/unpin" : "/partition/:pid/cancel",
            [this, unpin, write_status](coro_http_request& req,
                                        coro_http_response& resp) {
                if (!AuthorizeWrite(req, resp, unpin ? "partition_unpin"
                                                     : "partition_cancel"))
                    return;
                const auto pid = req.params_.find("pid");
                const auto target = req.get_query_value("target");
                uint32_t partition_id = 0;
                uint64_t expected = 0;
                const auto limit = config_.fixed_partitions ? kPartitionCount
                                                            : kLegacyHashPartitionCount;
                if (pid == req.params_.end() ||
                    !ParseUintParam(pid->second, partition_id) ||
                    partition_id >= limit || target.empty() ||
                    !ParseUint64Param(req.get_query_value("request_seq"), expected)) {
                    return write_status(resp, ErrorCode::INVALID_PARAMS);
                }
                const auto result = UpdateControl([&](RebalanceControl& control) {
                    if (control.request_seq != expected || expected == UINT64_MAX)
                        return ErrorCode::ETCD_TRANSACTION_FAIL;
                    auto& entries = unpin ? control.pinned : control.manual_queue;
                    const auto found = std::find_if(entries.begin(), entries.end(),
                        [&](const auto& entry) {
                            return entry.partition_id == partition_id &&
                                   entry.target_id == target;
                        });
                    if (found == entries.end()) return ErrorCode::ETCD_KEY_NOT_EXIST;
                    entries.erase(found);
                    ++control.request_seq;
                    return ErrorCode::OK;
                });
                LOG(INFO) << "event=cvm_rebalance_control_update operation="
                          << (unpin ? "unpin" : "cancel")
                          << " partition_id=" << partition_id
                          << " request_seq=" << expected << " result=" << result;
                write_status(resp, result);
            });
    }

    // 管理员在线规划并发布 vsegment 配额（等价 planner CLI 的自动发现 +
    // --publish；etcd/namespace 用本 master 配置，无需调用方传）：
    //   POST /vsegment_quota?member_count=2&stripe_size=65536
    //                      &member_extent_size=1048576
    // 可选：reserved_ratio / initial_vsegment_count / required_medium /
    //       io_alignment / max_etcd_value_bytes（默认 32MiB，16384 partition
    //       的快照实测 ~4.6MB）。快照已存在 → 409（重复发布属预期）。
    server_->set_http_handler<POST>(
        "/vsegment_quota",
        [this](coro_http_request& req, coro_http_response& resp) {
            if (!AuthorizeWrite(req, resp, "vsegment_quota")) return;
            vsegment::VSegmentUserPolicy policy;
            uint64_t max_bytes = vsegment::kDefaultQuotaMaxEtcdValueBytes;
            std::string json;
            ErrorCode err = ErrorCode::INVALID_PARAMS;
            const auto mc_sv = req.get_query_value("member_count");
            const auto ss_sv = req.get_query_value("stripe_size");
            const auto mes_sv = req.get_query_value("member_extent_size");
            const bool required_ok =
                ParseUintParam(mc_sv, policy.member_count) &&
                ParseUint64Param(ss_sv, policy.stripe_size) &&
                ParseUint64Param(mes_sv, policy.member_extent_size);
            bool optional_ok = true;
            const auto rr_sv = req.get_query_value("reserved_ratio");
            if (!rr_sv.empty() &&
                !ParseDoubleParam(rr_sv, policy.reserved_ratio)) {
                optional_ok = false;
            }
            const auto ivc_sv = req.get_query_value("initial_vsegment_count");
            if (!ivc_sv.empty() &&
                !ParseUintParam(ivc_sv, policy.initial_vsegment_count)) {
                optional_ok = false;
            }
            const auto rm_sv = req.get_query_value("required_medium");
            if (!rm_sv.empty()) {
                policy.required_medium = std::string(rm_sv);
            }
            const auto ia_sv = req.get_query_value("io_alignment");
            if (!ia_sv.empty() &&
                !ParseUint64Param(ia_sv, policy.io_alignment)) {
                optional_ok = false;
            }
            const auto mb_sv = req.get_query_value("max_etcd_value_bytes");
            if (!mb_sv.empty() && !ParseUint64Param(mb_sv, max_bytes)) {
                optional_ok = false;
            }
            if (required_ok && optional_ok) {
                err = TriggerVSegmentQuota(policy, max_bytes, json);
            } else {
                json = required_ok
                           ? R"({"status":"error","reason":"invalid optional parameter"})"
                           : R"({"status":"error","reason":"member_count, stripe_size and member_extent_size are required"})";
            }
            resp.add_header("Content-Type", "application/json");
            switch (err) {
                case ErrorCode::OK:
                    resp.set_status_and_content(status_type::ok, json);
                    break;
                case ErrorCode::INVALID_PARAMS:
                    resp.set_status_and_content(status_type::bad_request,
                                                json);
                    break;
                case ErrorCode::ETCD_TRANSACTION_FAIL:
                    resp.set_status_and_content(status_type::conflict, json);
                    break;
                default:
                    resp.set_status_and_content(
                        status_type::internal_server_error, json);
                    break;
            }
        });
}

ErrorCode CvmHttpServer::Start() {
    if (running_.load()) {
        return ErrorCode::OK;
    }

    // async_start() binds synchronously and returns a future that is already
    // resolved (hasResult()) when the bind failed. Mirrors
    // HttpMetadataServer::start().
    auto ec = server_->async_start();
    if (ec.hasResult()) {
        LOG(ERROR) << "CvmHttpServer failed to start on " << config_.host << ":"
                   << config_.port;
        return ErrorCode::RPC_FAIL;
    }
    if (server_->port() == 0 ||
        (config_.port != 0 && server_->port() != config_.port)) {
        server_->stop();
        return ErrorCode::RPC_FAIL;
    }
    running_.store(true);
    LOG(INFO) << "CvmHttpServer started on " << config_.host << ":"
              << server_->port();
    return ErrorCode::OK;
}

void CvmHttpServer::Stop() {
    if (!running_.exchange(false)) {
        return;
    }
    server_->stop();
    LOG(INFO) << "CvmHttpServer stopped";
}

std::string CvmHttpServer::GetSegmentViewJson() const {
    std::vector<SegmentDescriptor> descriptors;
    ViewVersionId desc_version = 0;
    ErrorCode err = EtcdViewStore::LoadAllSegmentDescriptors(
        config_.cluster_namespace, descriptors, desc_version);
    if (err != ErrorCode::OK) {
        LOG(WARNING) << "CvmHttpServer load segment descriptors failed: "
                     << err;
        return "";
    }

    std::vector<std::pair<std::string, MountEntry>> mounts;
    ViewVersionId mount_version = 0;
    err = EtcdViewStore::LoadAllMountEntries(config_.cluster_namespace, mounts,
                                             mount_version);
    if (err != ErrorCode::OK) {
        LOG(WARNING) << "CvmHttpServer load segment mounts failed: " << err;
        return "";
    }

    // 按照 segment_id 聚合：每个 segment 输出其描述符 + 挂载它的 master 列表。
    std::map<std::string, const SegmentDescriptor*> desc_by_id;
    for (const auto& desc : descriptors) {
        desc_by_id[desc.segment_id] = &desc;
    }

    std::map<std::string, std::vector<std::pair<std::string, const MountEntry*>>>
        mounts_by_seg;
    for (const auto& mount : mounts) {
        mounts_by_seg[mount.second.segment_id].emplace_back(mount.first,
                                                            &mount.second);
    }

    // 收集所有 segment_id（描述符 ∪ 挂载记录）并去重，保持稳定排序输出。
    std::vector<std::string> segment_ids;
    segment_ids.reserve(desc_by_id.size() + mounts_by_seg.size());
    for (const auto& kv : desc_by_id) {
        segment_ids.push_back(kv.first);
    }
    for (const auto& kv : mounts_by_seg) {
        segment_ids.push_back(kv.first);
    }
    std::sort(segment_ids.begin(), segment_ids.end());
    segment_ids.erase(std::unique(segment_ids.begin(), segment_ids.end()),
                      segment_ids.end());

    Json::Value root(Json::objectValue);
    Json::Value segments(Json::arrayValue);
    for (const auto& segment_id : segment_ids) {
        Json::Value seg(Json::objectValue);
        seg["segment_id"] = segment_id;

        auto desc_it = desc_by_id.find(segment_id);
        if (desc_it != desc_by_id.end()) {
            const SegmentDescriptor& desc = *desc_it->second;
            seg["segment_name"] = desc.segment_name;
            seg["capacity"] = static_cast<Json::Value::UInt64>(desc.capacity);
            seg["te_endpoint"] = desc.te_endpoint;
            seg["protocol"] = desc.protocol;
            seg["host_id"] = desc.host_id;
            // 资源事实（供 vsegment 自动发现 + 运维查看）
            seg["medium"] = desc.medium;
            seg["io_alignment"] =
                static_cast<Json::Value::UInt64>(desc.io_alignment);
            seg["supports_unaligned_io"] = desc.supports_unaligned_io;
            seg["failure_domain"] = desc.failure_domain;
            seg["vsegment_exclusive"] = desc.vsegment_exclusive;
        }

        Json::Value masters(Json::arrayValue);
        auto mount_it = mounts_by_seg.find(segment_id);
        if (mount_it != mounts_by_seg.end()) {
            for (const auto& m : mount_it->second) {
                Json::Value mount(Json::objectValue);
                mount["master_id"] = m.first;
                mount["mounted_at_ms"] =
                    static_cast<Json::Value::Int64>(m.second->mounted_at_ms);
                Json::Value slot_starts(Json::arrayValue);
                for (uint16_t s : m.second->partition_slot_starts) {
                    slot_starts.append(s);
                }
                mount["partition_slot_starts"] = slot_starts;
                masters.append(mount);
            }
        }
        seg["masters"] = masters;

        segments.append(seg);
    }
    root["segments"] = segments;

    Json::StreamWriterBuilder builder;
    builder["indentation"] = "";
    return Json::writeString(builder, root);
}

std::string CvmHttpServer::GetPartitionAssignmentsJson() const {
    // §16.14.6 观测视图：G + 存活成员 + 每 partition 归属（primary/standbys/
    // state/epoch）+ 进行中的迁移意图。全部只读 etcd，可打向任意 master。
    PartitionLayout meta;
    ViewVersionId version = 0;
    if (!config_.fixed_partitions &&
        EtcdViewStore::LoadClusterMeta(config_.cluster_namespace, meta, version) !=
            ErrorCode::OK) return "";

    std::vector<PartitionAssign> assigns;
    if (EtcdViewStore::LoadAllPartitionAssigns(
            config_.cluster_namespace, assigns, version,
            config_.fixed_partitions) != ErrorCode::OK) {
        LOG(WARNING) << "CvmHttpServer load ring slots failed";
        return "";
    }

    std::vector<ReshardIntent> intents;
    if (EtcdViewStore::LoadAllReshardIntents(
            config_.cluster_namespace, intents, version,
            config_.fixed_partitions) != ErrorCode::OK) {
        LOG(WARNING) << "CvmHttpServer load reshard intents failed";
        return "";
    }

    std::vector<MasterRegistration> masters;
    if (EtcdViewStore::LoadAllMasters(config_.cluster_namespace, masters,
                                      version) != ErrorCode::OK) {
        LOG(WARNING) << "CvmHttpServer load masters failed";
        return "";
    }

    Json::Value root(Json::objectValue);
    root["schema_version"] = Json::UInt(meta.schema_version);
    root["partition_count"] = Json::UInt(meta.assignment_count());
    if (!config_.fixed_partitions) {
        root["slot_group_count"] = Json::UInt(meta.legacy_rank_count);
        root["submaster_count"] = Json::UInt(meta.legacy_primary_count);
        root["slot_count"] = Json::UInt(meta.legacy_hash_partition_count);
    }
    // 与 CvmController::HasCachedPartitionAssigns 同语义：存在归属记录 =
    // 模型启用；false = 旧集群灰度回退中（partitions 为空数组）。
    root["model_active"] = !assigns.empty();

    Json::Value masters_arr(Json::arrayValue);
    for (const auto& m : masters) {
        Json::Value entry(Json::objectValue);
        entry["master_id"] = m.master_id;
        entry["address"] = m.address;
        entry["role"] = static_cast<Json::Value::Int>(m.role);
        masters_arr.append(entry);
    }
    root["masters"] = masters_arr;
    RebalanceControl control;
    std::string control_raw;
    const auto control_err = EtcdViewStore::LoadRebalanceControl(
        config_.cluster_namespace, control, control_raw,
        config_.fixed_partitions);
    if (control_err != ErrorCode::OK &&
        control_err != ErrorCode::ETCD_KEY_NOT_EXIST) {
        return "";
    }
    root["rebalance_paused"] = control.paused;
    root["queued_migrations"] = Json::UInt64(control.manual_queue.size());
    root["request_seq"] = Json::UInt64(control.request_seq);

    Json::Value assignment_entries(Json::arrayValue);
    for (const auto& a : assigns) {
        Json::Value entry(Json::objectValue);
        entry["partition_id"] = Json::UInt(a.partition_id);
        if (!config_.fixed_partitions)
            entry["rank"] = Json::UInt(a.partition_id);
        entry["primary"] = a.primary_id;
        Json::Value standbys(Json::arrayValue);
        for (const auto& sid : a.standby_ids) {
            standbys.append(sid);
        }
        entry["standbys"] = standbys;
        entry["state"] = PartitionStateName(a.state);
        entry["migrating_to"] = a.migrating_to_id;
        entry["epoch"] = Json::UInt64(a.epoch);
        entry["cold_epoch"] = Json::UInt64(a.cold_epoch);
        entry["assignment_revision"] = Json::Int64(a.mod_revision);
        if (!a.recovery_source_id.empty()) {
            entry["recovery_source"] = a.recovery_source_id;
        }
        const auto pin = std::find_if(
            control.pinned.begin(), control.pinned.end(),
            [&](const auto& p) { return p.partition_id == a.partition_id; });
        entry["pinned"] = pin != control.pinned.end();
        if (pin != control.pinned.end()) {
            entry["pinned_target"] = pin->target_id;
        }
        const auto intent = std::find_if(
            intents.begin(), intents.end(),
            [&](const auto& i) { return i.partition_id == a.partition_id; });
        if (intent != intents.end()) {
            entry["migration_target"] = intent->target_primary_id;
            entry["migration_progress"] =
                a.state == static_cast<int32_t>(PartitionState::kStable)
                    ? "queued"
                : a.primary_id == intent->target_primary_id ? "installing"
                                                            : "catching_up";
        } else if (a.state ==
                   static_cast<int32_t>(PartitionState::kMigrating)) {
            entry["migration_progress"] = "recovering";
        }
        assignment_entries.append(entry);
    }
    root["partitions"] = assignment_entries;
    if (!config_.fixed_partitions) root["ranks"] = assignment_entries;

    Json::Value intents_arr(Json::arrayValue);
    for (const auto& i : intents) {
        Json::Value entry(Json::objectValue);
        entry["partition_id"] = Json::UInt(i.partition_id);
        entry["source_primary_id"] = i.source_primary_id;
        entry["target_primary_id"] = i.target_primary_id;
        intents_arr.append(entry);
    }
    root["reshard_intents"] = intents_arr;

    Json::StreamWriterBuilder builder;
    builder["indentation"] = "";
    return Json::writeString(builder, root);
}

ErrorCode CvmHttpServer::UpdateControl(
    const std::function<ErrorCode(RebalanceControl&)>& update) {
    const auto& ns = config_.cluster_namespace;
    for (int attempt = 0; attempt < 4; ++attempt) {
        RebalanceControl control;
        std::string raw;
        const auto load = EtcdViewStore::LoadRebalanceControl(
            ns, control, raw, config_.fixed_partitions);
        if (load != ErrorCode::OK && load != ErrorCode::ETCD_KEY_NOT_EXIST) {
            return load;
        }
        const auto validation = update(control);
        if (validation != ErrorCode::OK) {
            return validation;
        }
        const auto result = EtcdViewStore::CASRebalanceControl(
            ns, control, raw, load == ErrorCode::ETCD_KEY_NOT_EXIST, nullptr,
            config_.fixed_partitions);
        if (result != ErrorCode::ETCD_TRANSACTION_FAIL) {
            return result;
        }
    }
    return ErrorCode::ETCD_TRANSACTION_FAIL;
}

ErrorCode CvmHttpServer::QueueMigrations(
    const std::vector<PinnedPartition>& requests, bool pin) {
    const auto& ns = config_.cluster_namespace;
    std::vector<MasterRegistration> members;
    ViewVersionId revision = 0;
    auto err = EtcdViewStore::LoadAllMasters(ns, members, revision);
    if (err != ErrorCode::OK) {
        return err;
    }
    std::vector<PinnedPartition> pending;
    std::set<uint32_t> seen;
    for (const auto& request : requests) {
        if (request.partition_id >= (config_.fixed_partitions
                                         ? kPartitionCount
                                         : kLegacyHashPartitionCount) ||
            !seen.insert(request.partition_id).second ||
            !IsMemberAlive(members, request.target_id)) {
            return ErrorCode::INVALID_PARAMS;
        }
        PartitionAssign current;
        err = EtcdViewStore::LoadPartitionAssign(ns, request.partition_id,
                                                 current, revision,
                                                 config_.fixed_partitions);
        if (err != ErrorCode::OK) {
            return err;
        }
        if (current.primary_id != request.target_id) {
            pending.push_back(request);
        }
    }
    if (pending.empty() && !pin) {
        return ErrorCode::OK;
    }
    return UpdateControl([&](RebalanceControl& control) {
        if (control.request_seq == UINT64_MAX) return ErrorCode::INVALID_PARAMS;
        const auto original = control;
        for (const auto& request : pending) {
            const auto existing =
                std::find_if(control.manual_queue.begin(),
                             control.manual_queue.end(), [&](const auto& r) {
                                 return r.partition_id == request.partition_id;
                             });
            if (existing == control.manual_queue.end()) {
                control.manual_queue.push_back(request);
            } else if (existing->target_id != request.target_id) {
                return ErrorCode::ETCD_TRANSACTION_FAIL;
            } else {
                existing->force = existing->force || request.force;
            }
            for (auto& pinned : control.pinned) {
                if (pinned.partition_id == request.partition_id) {
                    pinned.target_id = request.target_id;
                }
            }
        }
        if (control.manual_queue.size() > 1024) {
            return ErrorCode::INVALID_PARAMS;
        }
        if (pin) {
            std::erase_if(control.pinned, [&](const auto& current) {
                return current.partition_id == requests.front().partition_id;
            });
            control.pinned.push_back(requests.front());
        }
        const auto equal_pins = [](const auto& left, const auto& right) {
            return std::equal(left.begin(), left.end(), right.begin(), right.end(),
                [](const auto& a, const auto& b) {
                    return a.partition_id == b.partition_id &&
                           a.target_id == b.target_id && a.force == b.force;
                });
        };
        if (!equal_pins(control.manual_queue, original.manual_queue) ||
            !equal_pins(control.pinned, original.pinned)) {
            ++control.request_seq;
        }
        return ErrorCode::OK;
    });
}

ErrorCode CvmHttpServer::TriggerReshard(uint32_t partition_id,
                                        const std::string& target_master_id,
                                        std::string& out_json, bool force) {
    const auto err =
        QueueMigrations({{partition_id, target_master_id, force}}, false);
    out_json = R"({"status":")" +
               JsonEscape(err == ErrorCode::OK ? "accepted" : toString(err)) +
               R"("})";
    return err;
}

ErrorCode CvmHttpServer::TriggerVSegmentQuota(
    const vsegment::VSegmentUserPolicy& policy,
    uint64_t max_etcd_value_bytes, std::string& out_json) {
    out_json.clear();
    std::string detail;
    const ErrorCode err = vsegment::PlanAndPublishDiscoveredQuota(
        config_.cluster_namespace, policy,
        static_cast<size_t>(max_etcd_value_bytes), &detail, &out_json);
    if (err == ErrorCode::OK) {
        return ErrorCode::OK;  // out_json 已是摘要（PlanAndPublish 填好）
    }
    // 失败：详细 detail 进服务端日志，响应体给转义后的短语（409 = 快照
    // 已存在，重复发布同一代属预期，调用方可视为已发布）。
    LOG(ERROR) << "TriggerVSegmentQuota failed: err=" << toString(err)
               << ", detail=" << detail;
    const std::string reason = detail.empty() ? toString(err) : detail;
    out_json = "{\"status\":\"error\",\"reason\":\"" + JsonEscape(reason) +
               "\"}";
    return err;
}

}  // namespace cvm
}  // namespace mooncake
