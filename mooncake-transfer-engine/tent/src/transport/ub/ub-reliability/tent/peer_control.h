// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <algorithm>
#include <atomic>
#include <system_error>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <queue>
#include <thread>
#include <unordered_map>

#include "tent/transport/ub/endpoint.h"

namespace mooncake::tent::ub {

// Only the pooled adapter exposes a partially resolved physical graph.
struct PooledJetty : Jetty {
    std::atomic<bool> incomplete_paths{};
};

// Coalesce cold RPCs by endpoint generation. Periodic metadata refresh is
// independent of data-path probing and never posts a probe WR.
class PeerControl {
    using Clock = std::chrono::steady_clock;
    using Ms = std::chrono::milliseconds;
    using Endpoint = std::shared_ptr<UbEndpoint>;
    struct Job {
        std::weak_ptr<UbEndpoint> endpoint;
        std::function<Status(const Endpoint&)> exchange;
        std::function<void(const Endpoint&)> withdraw;
        uint32_t misses{};
    };
    using Due = std::pair<Clock::time_point, uint64_t>;
    std::priority_queue<Due, std::vector<Due>, std::greater<Due>> due_;
    std::unordered_map<uint64_t, Job> jobs_;
    // bind() can leave an endpoint failed. The store may replace it
    // before a worker observes the error, so pass it back by peer key.
    std::unordered_map<UbEndpointKey, Status, UbEndpointKeyHash> failures_;
    std::vector<std::thread> threads_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool stopping_{};
    size_t limit_{};
    Ms interval_{}, backoff_{}, timeout_{};
    uint32_t grace_{};

    void loop() {
        std::unique_lock lock(mutex_);
        while (!stopping_) {
            if (due_.empty()) {
                cv_.wait(lock);
                continue;
            }
            auto [time, id] = due_.top();
            if (time > Clock::now()) {
                cv_.wait_until(lock, time);
                continue;
            }
            due_.pop();
            auto it = jobs_.find(id);
            if (it == jobs_.end()) continue;
            auto ep = it->second.endpoint.lock();
            if (!ep || !ep->reusable()) {
                jobs_.erase(it);
                continue;
            }
            auto job = it->second;
            lock.unlock();
            const auto begin = Clock::now();
            bool cold = !ep->ready();
            auto result = job.exchange(ep);
            if (result.ok() && Clock::now() - begin > timeout_)
                result = Status::RpcServiceError("UB peer handshake timed out");
            // The former ReadyPaths table rechecked an incomplete graph
            // after one second. Resolve missing pairs on the control thread.
            auto refresh = interval_;
            if (result.ok()) {
                for (const auto& jetty : ep->jetties()) {
                    auto* pooled = dynamic_cast<PooledJetty*>(jetty.get());
                    if (pooled && pooled->incomplete_paths.load()) {
                        refresh = std::min(refresh, Ms(1000));
                        break;
                    }
                }
            }
            lock.lock();
            if (stopping_) break;
            if (result.ok()) {
                jobs_.at(id).misses = 0;
                due_.emplace(Clock::now() + refresh, id);
            } else if (ep->ready() && result.IsRpcServiceError() &&
                       ++jobs_.at(id).misses < grace_) {
                due_.emplace(Clock::now() + backoff_, id);
            } else {
                // Do not retire a replacement installed by a racing RPC.
                jobs_.erase(id);
                if (cold) {
                    if (failures_.size() >= limit_)
                        failures_.erase(failures_.begin());
                    failures_.insert_or_assign(ep->key(), result);
                }
                lock.unlock();
                job.withdraw(ep);
                lock.lock();
            }
        }
    }

   public:
    ~PeerControl() { stop(); }
    bool start(size_t limit, uint32_t threads, uint32_t interval,
               uint32_t backoff, uint32_t timeout, uint32_t grace) {
        limit_ = limit;
        interval_ = Ms(interval);
        backoff_ = Ms(backoff);
        timeout_ = Ms(timeout);
        grace_ = grace;
        try {
            for (uint32_t i = 0; i < threads; ++i)
                threads_.emplace_back([this] { loop(); });
        } catch (const std::system_error&) {
            stop();
            return false;
        }
        return true;
    }
    void stop() {
        {
            std::lock_guard guard(mutex_);
            stopping_ = true;
        }
        cv_.notify_all();
        for (auto& thread : threads_)
            if (thread.joinable()) thread.join();
        threads_.clear();
    }

    Status request(const Endpoint& ep,
                   std::function<Status(const Endpoint&)> exchange,
                   std::function<void(const Endpoint&)> withdraw) {
        std::unique_lock lock(mutex_);
        if (stopping_)
            return Status::InvalidArgument("UB peer control stopped");
        auto id = ep->generation();
        auto it = jobs_.find(id);
        if (auto f = failures_.find(ep->key()); f != failures_.end()) {
            auto failure = f->second;
            failures_.erase(f);
            if (!ep->ready()) return failure;
        }
        if (it == jobs_.end()) {
            if (jobs_.size() >= limit_) {
                for (auto j = jobs_.begin(); j != jobs_.end();) {
                    if (j->second.endpoint.expired())
                        j = jobs_.erase(j);
                    else
                        ++j;
                }
                if (jobs_.size() >= limit_)
                    return Status::TooManyRequests("UB peer control busy");
            }
            jobs_.emplace(id,
                          Job{ep, std::move(exchange), std::move(withdraw), 0});
            due_.emplace(Clock::now(), id);
            cv_.notify_one();
        }
        return ep->ready()
                   ? Status::OK()
                   : Status::TooManyRequests("UB bootstrap in progress");
    }
};

}  // namespace mooncake::tent::ub
