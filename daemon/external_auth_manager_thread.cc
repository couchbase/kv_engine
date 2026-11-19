/*
 *     Copyright 2018-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */
#include "external_auth_manager_thread.h"

#include "connection.h"
#include "cookie.h"
#include "decode_token_task.h"
#include "front_end_thread.h"
#include "get_authorization_task.h"
#include "platform/timeutils.h"
#include "sasl_auth_task.h"
#include "tracing.h" // SlowMutexThreshold

#include <cblogger/logger.h>
#include <mcbp/protocol/framebuilder.h>
#include <nlohmann/json.hpp>
#include <phosphor/phosphor.h>
#include <platform/base64.h>
#include <algorithm>

/// The one and only handle to the external authentication manager
std::unique_ptr<ExternalAuthManagerThread> externalAuthManager;

void ExternalAuthManagerThread::add(Connection& connection) {
    std::lock_guard<std::mutex> guard(mutex);

    connection.setAuthenticationProvider(true);
    connection.incrementRefcount();
    connections.push_back(&connection);
}

void ExternalAuthManagerThread::remove(Connection& connection) {
    std::lock_guard<std::mutex> guard(mutex);

    auto iter = std::ranges::find(connections, &connection);
    if (iter != connections.end()) {
        connection.setAuthenticationProvider(false);
        pendingRemoveConnection.push_back(&connection);
        connections.erase(iter);
        condition_variable.notify_all();
    }
}

void ExternalAuthManagerThread::enqueueRequest(AuthnAuthzServiceTask& request) {
    std::lock_guard<std::mutex> guard(mutex);
    incomingRequests.push(&request);
    updateQueueStats();
    condition_variable.notify_all();
}

void ExternalAuthManagerThread::responseReceived(
        const cb::mcbp::Response& response) {
    // We need to keep the RBAC db in sync to avoid race conditions where
    // the response message is delayed and not handled until the auth
    // thread is scheduled. The reason we set it here is because
    // if we receive an update on the same connection the last one wins
    if (isStatusSuccess(response.getStatus())) {
        auto decoded = nlohmann::json::parse(response.getValueString());
        auto rbac = decoded.find("rbac");
        if (rbac != decoded.end()) {
            try {
                cb::rbac::updateExternalUser(rbac->dump());
            } catch (const std::runtime_error& exception) {
                LOG_WARNING_CTX("Failed to update RBAC entry",
                                {"payload", *rbac},
                                {"exception", exception.what()});
            }
        }
    }

    // Enqueue the response and let the auth thread deal with it
    std::lock_guard<std::mutex> guard(mutex);
    incommingResponse.emplace_back(
            std::make_unique<AuthResponse>(response.getOpaque(),
                                           response.getStatus(),
                                           response.getValueString()));
    condition_variable.notify_all();
}

void ExternalAuthManagerThread::run() {
    setRunning();
    std::unique_lock<std::mutex> lock(mutex);
    activeUsersLastSent = std::chrono::steady_clock::now();
    while (running) {
        // Requests may be stuck in the incoming queue when we've reached
        // the cap of pending requests. Spinning would hold the mutex and
        // block responseReceived() which is needed to free up a slot
        // (MB-74514), so only skip the wait if we can make progress.
        const bool canProcessRequests =
                !incomingRequests.empty() &&
                (connections.empty() || requestMap.size() < maxPendingRequests);
        if (!canProcessRequests && incommingResponse.empty()) {
            const auto now = std::chrono::steady_clock::now();

            // Calculate time required to sleep until the next active users list
            // push event
            const auto nextPushSleepTime = activeUsersPushInterval.load() -
                                           (now - activeUsersLastSent);

            if (!pendingRequests.empty()) {
                auto nextTimeout = pendingRequests.begin()->first;

                // Sleep until the next time dependent task is required to run
                auto sleepTime = std::min(nextPushSleepTime, nextTimeout - now);
                condition_variable.wait_for(lock, sleepTime);
            } else {
                // Sleep until we need to push the next active users list, as
                // there are no requests to timeout
                condition_variable.wait_for(lock, nextPushSleepTime);
            }

            if (!running) {
                // We're supposed to terminate
                return;
            }
        }

        // Purge the pending remove lists
        purgePendingDeadConnections();

        if (!incomingRequests.empty()) {
            processRequestQueue();
        }

        if (!incommingResponse.empty()) {
            processResponseQueue();
        }

        if (!requestMap.empty()) {
            handleTimeoutRequest();
        }

        const auto now = std::chrono::steady_clock::now();
        if ((now - activeUsersLastSent) >= activeUsersPushInterval.load()) {
            pushActiveUsers();
            activeUsersLastSent = now;
        }

        updateQueueStats();
    }
}

void ExternalAuthManagerThread::shutdown() {
    std::lock_guard<std::mutex> guard(mutex);
    running = false;
    condition_variable.notify_all();
}

void ExternalAuthManagerThread::pushActiveUsers() {
    for (auto* provider : connections) {
        std::string payload = activeUsers.to_json().dump();
        provider->getThread().eventBase.runInEventBaseThread(
                [provider, p = std::move(payload)]() {
                    TRACE_LOCKGUARD_TIMED(provider->getThread().mutex,
                                          "mutex",
                                          "pushActiveUsers",
                                          SlowMutexThreshold);
                    std::string buffer;
                    buffer.resize(sizeof(cb::mcbp::Request) + p.size());
                    cb::mcbp::RequestBuilder builder(buffer);
                    builder.setMagic(cb::mcbp::Magic::ServerRequest);
                    builder.setDatatype(provider->getEnabledDatatypes(
                            cb::mcbp::Datatype::JSON));
                    builder.setOpcode(
                            cb::mcbp::ServerOpcode::ActiveExternalUsers);
                    builder.setValue(p);
                    // Inject our packet into the stream!
                    provider->copyToOutputStream(
                            builder.getFrame()->getFrame());
                });
    }
}

void ExternalAuthManagerThread::processRequestQueue() {
    if (authprovider.empty()) {
        // we don't have a provider, we need to cancel the request!
        while (!incomingRequests.empty()) {
            const std::string msg =
                    R"({"error":{"context":"External auth service is down"}})";
            incommingResponse.emplace_back(
                    std::make_unique<AuthResponse>(next, msg));
            requestMap[next++].task = incomingRequests.front();
            ++totalAuthRequestSent;
            popIncomingRequest();
        }
        return;
    }

    while (!incomingRequests.empty()) {
        auto currentRequest = incomingRequests.front();
        auto key = currentRequest->getDeduplicationKey();
        if (attachToInflightRequest(*currentRequest, key)) {
            popIncomingRequest();
            continue;
        }

        if (requestMap.size() >= maxPendingRequests) {
            // The requests further back in the queue identical to a
            // request in flight don't need a slot. Attach them now, as
            // the request they match may have completed once they reach
            // the front of the queue
            attachQueuedDuplicates();

            // All of the requests still in the queue have to wait for a
            // free slot. Count the ones we haven't counted before
            totalAuthRequestLimitReached +=
                    incomingRequests.size() - numLimitReachedCounted;
            numLimitReachedCounted = incomingRequests.size();
            break;
        }

        auto* provider = authprovider.next();
        currentRequest->recordStartTime();

        if (auto* getAuthz =
                    dynamic_cast<GetAuthorizationTask*>(currentRequest);
            getAuthz != nullptr) {
            provider->getThread().eventBase.runInEventBaseThread(
                    [provider,
                     id = next,
                     user = std::string(getAuthz->getUsername())]() {
                        TRACE_LOCKGUARD_TIMED(provider->getThread().mutex,
                                              "mutex",
                                              "processRequestQueue",
                                              SlowMutexThreshold);
                        std::string buffer;
                        buffer.resize(sizeof(cb::mcbp::Request) + user.size());
                        cb::mcbp::RequestBuilder builder(buffer);
                        builder.setMagic(cb::mcbp::Magic::ServerRequest);
                        builder.setDatatype(cb::mcbp::Datatype::Raw);
                        builder.setOpcode(
                                cb::mcbp::ServerOpcode::GetAuthorization);
                        builder.setOpaque(id);
                        builder.setKey(user);

                        // Inject our packet into the stream!
                        provider->copyToOutputStream(
                                builder.getFrame()->getFrame());
                    });
        } else if (auto* decodeTokenTask =
                           dynamic_cast<DecodeTokenTask*>(currentRequest);
                   decodeTokenTask != nullptr) {
            nlohmann::json json;
            json["mechanism"] = decodeTokenTask->getMechanism();
            json["challenge"] =
                    cb::base64::encode(decodeTokenTask->getChallenge());
            auto payload = json.dump();
            if (isLoggingEnabled()) {
                LOG_INFO_CTX("External auth request",
                             {"conn_id",
                              decodeTokenTask->getCookie().getConnectionId()},
                             {"payload", json});
            }

            provider->getThread().eventBase.runInEventBaseThread(
                    [provider, id = next, p = std::move(payload)]() {
                        const size_t needed =
                                sizeof(cb::mcbp::Request) + p.size();
                        std::string buffer;
                        buffer.resize(needed);
                        cb::mcbp::RequestBuilder builder(buffer);
                        builder.setMagic(cb::mcbp::Magic::ServerRequest);
                        builder.setDatatype(provider->getEnabledDatatypes(
                                cb::mcbp::Datatype::JSON));
                        builder.setOpcode(cb::mcbp::ServerOpcode::Authenticate);
                        builder.setOpaque(id);
                        builder.setValue(p);
                        // Inject our packet into the stream!
                        provider->copyToOutputStream(
                                builder.getFrame()->getFrame());
                    });
        } else if (auto* saslTask = dynamic_cast<SaslAuthTask*>(currentRequest);
                   saslTask != nullptr) {
            nlohmann::json json;
            json["peer"] = saslTask->getPeer();
            if (!saslTask->getContext().empty()) {
                json["context"] = saslTask->getContext();
            }
            json["mechanism"] = saslTask->getMechanism();
            json["challenge"] = cb::base64::encode(saslTask->getChallenge());
            json["authentication-only"] =
                    haveRbacEntryForUser(saslTask->getUsername());
            auto payload = json.dump();
            if (isLoggingEnabled()) {
                LOG_INFO_CTX(
                        "External auth request",
                        {"conn_id", saslTask->getCookie().getConnectionId()},
                        {"payload", json});
            }

            provider->getThread().eventBase.runInEventBaseThread(
                    [provider, id = next, p = std::move(payload)]() {
                        const size_t needed =
                                sizeof(cb::mcbp::Request) + p.size();
                        std::string buffer;
                        buffer.resize(needed);
                        cb::mcbp::RequestBuilder builder(buffer);
                        builder.setMagic(cb::mcbp::Magic::ServerRequest);
                        builder.setDatatype(provider->getEnabledDatatypes(
                                cb::mcbp::Datatype::JSON));
                        builder.setOpcode(cb::mcbp::ServerOpcode::Authenticate);
                        builder.setOpaque(id);
                        builder.setValue(p);
                        // Inject our packet into the stream!
                        provider->copyToOutputStream(
                                builder.getFrame()->getFrame());
                    });
        } else {
            LOG_CRITICAL_RAW(
                    "ExternalAuthManagerThread::processRequestQueue(): "
                    "Invalid entry found in request queue!");
            popIncomingRequest();
            continue;
        }
        if (!key.empty()) {
            inflightRequests[key] = next;
        }
        auto& entry = requestMap[next];
        entry.provider = provider;
        entry.task = currentRequest;
        entry.key = std::move(key);
        auto timeout = currentRequest->getStartTime() +
                       getExternalAuthRequestTimeout();
        pendingRequests.emplace(timeout, next++);
        ++totalAuthRequestSent;
        popIncomingRequest();
    }
}

bool ExternalAuthManagerThread::attachToInflightRequest(
        AuthnAuthzServiceTask& request, const std::string& key) {
    if (key.empty()) {
        return false;
    }
    auto found = inflightRequests.find(key);
    if (found == inflightRequests.end()) {
        return false;
    }
    // An identical request is already in flight; wait for its response
    // instead of sending another request
    request.recordStartTime();
    requestMap[found->second].followers.push_back(&request);
    ++totalAuthRequestDeduplicated;
    return true;
}

void ExternalAuthManagerThread::attachQueuedDuplicates() {
    if (inflightRequests.empty()) {
        return;
    }

    // Keep the order of the requests left in the queue, and the number of
    // requests at the front of the queue already counted as having to
    // wait for a free slot
    std::queue<AuthnAuthzServiceTask*> remaining;
    size_t counted = 0;
    for (size_t position = 0; !incomingRequests.empty(); ++position) {
        auto* request = incomingRequests.front();
        incomingRequests.pop();
        if (!attachToInflightRequest(*request,
                                     request->getDeduplicationKey())) {
            if (position < numLimitReachedCounted) {
                ++counted;
            }
            remaining.push(request);
        }
    }
    incomingRequests.swap(remaining);
    numLimitReachedCounted = counted;
}

void ExternalAuthManagerThread::popIncomingRequest() {
    incomingRequests.pop();
    if (numLimitReachedCounted > 0) {
        --numLimitReachedCounted;
    }
}

void ExternalAuthManagerThread::setRbacCacheEpoch(
        std::chrono::steady_clock::time_point tp) {
    using namespace std::chrono;
    const auto age = duration_cast<seconds>(tp.time_since_epoch()).count();
    rbacCacheEpoch.store(static_cast<uint64_t>(age), std::memory_order_release);
}

void ExternalAuthManagerThread::processResponseQueue() {
    decltype(incommingResponse) responses;
    responses.swap(incommingResponse);
    while (!responses.empty()) {
        const auto& entry = responses.front();
        auto iter = requestMap.find(entry->opaque);
        if (iter == requestMap.end()) {
            // Unknown id.. ignore
            LOG_WARNING_CTX("processResponseQueue(): Ignoring unknown opaque",
                            {"opaque", entry->opaque});
        } else {
            auto* task = iter->second.task;
            auto followers = std::move(iter->second.followers);
            removeDeduplicationKey(iter->second);
            auto responseTime =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                            std::chrono::steady_clock::now() -
                            task->getStartTime());
            // GetAuthorization is the only authorization request, all of
            // the other requests are sent as Authenticate
            if (dynamic_cast<GetAuthorizationTask*>(task) != nullptr) {
                authorizationResponseTimes.add(responseTime);
            } else {
                authenticationResponseTimes.add(responseTime);
            }

            requestMap.erase(iter);
            auto timeout =
                    task->getStartTime() + getExternalAuthRequestTimeout();
            auto [begin, end] = pendingRequests.equal_range(timeout);
            for (auto it = begin; it != end; ++it) {
                if (it->second == entry->opaque) {
                    pendingRequests.erase(it);
                    break;
                }
            }

            ++totalAuthRequestReceived;
            mutex.unlock();
            task->externalResponse(entry->status, entry->payload);
            for (auto* follower : followers) {
                follower->externalResponse(entry->status, entry->payload);
            }
            mutex.lock();
        }
        responses.pop_front();
    }
}

void ExternalAuthManagerThread::handleTimeoutRequest() {
    const auto now = std::chrono::steady_clock::now();
    for (auto iter = pendingRequests.begin(); iter != pendingRequests.end();) {
        if (iter->first <= now) {
            // Time out response if we have not received a response after
            // externalAuthRequestTimeout duration
            // We need to fix this if we want to redistribute them over to
            // another provider
            LOG_WARNING_CTX(
                    "Request timed out, external authentication manager did "
                    "not respond in",
                    {"external_auth_request_timeout",
                     getExternalAuthRequestTimeout()});
            const std::string msg =
                    R"({"error":{"context":"No response from external auth service"}})";
            incommingResponse.emplace_back(
                    std::make_unique<AuthResponse>(iter->second, msg));
            auto request = requestMap.find(iter->second);
            if (request != requestMap.end()) {
                removeDeduplicationKey(request->second);
            }
            iter = pendingRequests.erase(iter);
        } else {
            break;
        }
    }
}

void ExternalAuthManagerThread::purgePendingDeadConnections() {
    decltype(pendingRemoveConnection) pending;
    pending.swap(pendingRemoveConnection);
    for (const auto& connection : pending) {
        LOG_WARNING_RAW(
                "External authentication manager died. Expect "
                "authentication failures");
        const std::string msg =
                R"({"error":{"context":"External auth service is down"}})";

        for (auto& req : requestMap) {
            if (req.second.provider == connection) {
                // We don't need to check if we've got a response queued
                // already, as we'll ignore unknown responses..
                // We need to fix this if we want to redistribute
                // them over to another provider
                incommingResponse.emplace_back(
                        std::make_unique<AuthResponse>(req.first, msg));
                req.second.provider = nullptr;
                removeDeduplicationKey(req.second);
            }
        }

        // Notify the thread so that it may complete it's shutdown logic
        connection->getThread().eventBase.runInEventBaseThread([connection]() {
            TRACE_LOCKGUARD_TIMED(connection->getThread().mutex,
                                  "mutex",
                                  "purgePendingDeadConnections",
                                  SlowMutexThreshold);
            connection->decrementRefcount();
            connection->triggerCallback();
        });
    }
}

void ExternalAuthManagerThread::login(const std::string& user) {
    activeUsers.login(user);
}

void ExternalAuthManagerThread::logoff(const std::string& user) {
    activeUsers.logoff(user);
}

void ExternalAuthManagerThread::addStats(const StatCollector& collector) const {
    using namespace cb::stats;
    collector.addStat(Key::auth_external_sent, totalAuthRequestSent);
    collector.addStat(Key::auth_external_received, totalAuthRequestReceived);
    collector.addStat(Key::auth_external_deduplicated,
                      totalAuthRequestDeduplicated);
    collector.addStat(Key::auth_external_limit_reached,
                      totalAuthRequestLimitReached);
    collector.addStat(Key::auth_external_pending, numPendingRequests);
    collector.addStat(Key::auth_external_queued, numQueuedRequests);
}

void ExternalAuthManagerThread::removeDeduplicationKey(
        PendingRequest& request) {
    if (!request.key.empty()) {
        inflightRequests.erase(request.key);
        request.key.clear();
    }
}

void ExternalAuthManagerThread::updateQueueStats() {
    numPendingRequests = requestMap.size();
    numQueuedRequests = incomingRequests.size();
}

bool ExternalAuthManagerThread::haveRbacEntryForUser(
        const std::string& user) const {
    const auto then = std::chrono::steady_clock::now() -
                      2 * activeUsersPushInterval.load();
    using namespace std::chrono;
    const auto ts = cb::rbac::getExternalUserTimestamp(user);
    const auto timestamp = ts.value_or(steady_clock::time_point{});
    const uint64_t age = static_cast<uint64_t>(
            duration_cast<seconds>(timestamp.time_since_epoch()).count());

    return (timestamp > then) &&
           (age >= rbacCacheEpoch.load(std::memory_order_acquire));
}

void ExternalAuthManagerThread::ActiveUsers::login(const std::string& user) {
    std::lock_guard<std::mutex> guard(mutex);
    users[user]++;
}

void ExternalAuthManagerThread::ActiveUsers::logoff(const std::string& user) {
    std::lock_guard<std::mutex> guard(mutex);
    auto iter = users.find(user);
    if (iter == users.end()) {
        throw std::runtime_error("ActiveUsers::logoff: Failed to find user");
    }
    iter->second--;
    if (iter->second == 0) {
        users.erase(iter);
    }
}

nlohmann::json ExternalAuthManagerThread::ActiveUsers::to_json() const {
    std::lock_guard<std::mutex> guard(mutex);
    auto ret = nlohmann::json::array();

    for (const auto& entry : users) {
        ret.push_back(entry.first);
    }

    return ret;
}
