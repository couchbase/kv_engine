/*
 *     Copyright 2018-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */

#pragma once

#include "platform/roundrobin.h"
#include "timings.h"

#include <mcbp/protocol/response.h>
#include <mcbp/protocol/status.h>
#include <nlohmann/json_fwd.hpp>
#include <platform/thread.h>
#include <statistics/collector.h>
#include <chrono>
#include <deque>
#include <mutex>
#include <optional>
#include <queue>
#include <unordered_map>
#include <vector>

class Connection;
class AuthnAuthzServiceTask;

/**
 * The ExternalAuthManagerThread class takes care of the scheduling between
 * the authentication requests and the responses received.
 *
 * One of the problems is that we try to communicate between multiple
 * frontend threads, which could cause deadlocks. To avoid locking
 * problems we're using a dedicated thread to communicate with the
 * other threads.
 */
class ExternalAuthManagerThread : public Couchbase::Thread {
public:
    ExternalAuthManagerThread()
        : Thread("mcd:ext_auth"), authprovider(connections) {
    }
    ExternalAuthManagerThread(const ExternalAuthManagerThread&) = delete;

    /**
     * The named (external) user logged on to the system
     */
    void login(const std::string& user);

    /**
     * The named (external) user logged off the system
     */
    void logoff(const std::string& user);

    /**
     * Add the provided connection to the list of available authentication
     * providers
     */
    void add(Connection& connection);

    /**
     * Remove the connection from the list of available providers (the
     * connection may not be registered)
     */
    void remove(Connection& connection);

    /**
     * Enqueue a SASL request to the list of requests to send to the
     * RBAC provider. NOTE: This method must _NOT_ be called from the
     * worker threads as that may result in a deadlock (should be
     * called from the tasks execute() method when running on the
     * executor threads)
     *
     * @param request the task to notify when the result comes back
     */
    void enqueueRequest(AuthnAuthzServiceTask& request);

    /**
     * Received an authentication response on the provided connection
     *
     * @param connection the connection the message was received on
     * @param response
     */
    void responseReceived(const cb::mcbp::Response& response);

    /**
     * Response times for authentication requests.
     */
    Hdr1sfMicroSecHistogram authenticationResponseTimes;

    /**
     * Response times for authorization requests.
     */
    Hdr1sfMicroSecHistogram authorizationResponseTimes;

    /**
     * Request the authentication daemon to stop
     */
    void shutdown();

    void setPushActiveUsersInterval(std::chrono::microseconds interval) {
        activeUsersPushInterval.store(interval);
        condition_variable.notify_one();
    }

    std::chrono::microseconds getExternalAuthSlowDuration() const {
        return externalAuthSlowDuration.load();
    }

    void setExternalAuthSlowDuration(std::chrono::microseconds duration) {
        externalAuthSlowDuration.store(duration);
        condition_variable.notify_one();
    }

    std::chrono::microseconds getExternalAuthRequestTimeout() const {
        return externalAuthRequestTimeout.load();
    }

    void setExternalAuthRequestTimeout(std::chrono::microseconds duration) {
        externalAuthRequestTimeout.store(duration);
        condition_variable.notify_one();
    }

    void setRbacCacheEpoch(std::chrono::steady_clock::time_point tp);

    /// Check to see if we've got an up to date RBAC entry for the user
    bool haveRbacEntryForUser(const std::string& user) const;

    void addStats(const StatCollector& collector) const;

    bool isLoggingEnabled() const {
        return loggingEnabled.load();
    }

    void setLoggingEnabled(bool enabled) {
        loggingEnabled.store(enabled);
    }

protected:
    /// The main loop of the thread
    void run() override;

    /**
     * Process all of the requests added by the various SaslTasks by putting
     * them into the queue of messages to send to the Authentication Provider.
     */
    void processRequestQueue();
    /**
     * Process all of the response messages enqueued and notify the SaslTask
     */
    void processResponseQueue();

    /**
     * Timeout a request if a response has not been received within
     * the duration defined by externalAuthRequestTimeout, and requests
     * held back in deferredRequests which have waited for that duration
     * since they were queued
     */
    void handleTimeoutRequest();

    /**
     * Iterate over all of the connections marked as closed. Generate
     * error responses for all outstanding requests; decrement the reference
     * count and tell the thread to complete its shutdown logic.
     */
    void purgePendingDeadConnections();

    /// Push the list of active users to the authentication provider
    void pushActiveUsers();

    /// Let the daemon thread run as long as this member is set to true
    bool running = true;

    /// The next value to use in the opaque field
    uint32_t next = 0;

    /** Book-keeping for a request sent to the authentication provider */
    struct PendingRequest {
        /**
         * The provider the request was sent to (nullptr if the provider
         * is gone and a response is queued)
         */
        Connection* provider = nullptr;
        /** The task which requested the operation */
        AuthnAuthzServiceTask* task = nullptr;
        /**
         * The deduplication key for the request (empty if the request
         * can't be deduplicated)
         */
        std::string key;
        /** Tasks with an identical request waiting for the same response */
        std::vector<AuthnAuthzServiceTask*> followers;
        /**
         * The user the request is for (empty if not subject to the per
         * user limit)
         */
        std::string username;
    };

    /**
     * The map between the opaque field being used and the request.
     * We keep track of the connection used so that when we remove a
     * connection we can iterate over the entire map and create aborts
     * for the one we don't have anymore (or we could redistribute them O:)
     */
    std::unordered_map<uint32_t, PendingRequest> requestMap;

    /**
     * The map between the deduplication key of the requests currently
     * in flight and the opaque used for the request
     */
    std::unordered_map<std::string, uint32_t> inflightRequests;

    /**
     * Stop new requests from being attached to the provided request (it
     * timed out, or the provider it was sent to is gone). Must be called
     * with the mutex held.
     */
    void removeDeduplicationKey(PendingRequest& request);

    /** The number of requests in flight per user */
    std::unordered_map<std::string, size_t> pendingRequestsPerUser;

    /**
     * Requests held back as the user had reached the limit of requests
     * in flight (maxPendingRequestsPerUser)
     */
    std::unordered_map<std::string, std::deque<AuthnAuthzServiceTask*>>
            deferredRequests;

    /** The total number of requests in deferredRequests */
    size_t numDeferredRequests = 0;

    /**
     * Get the time when the next request in flight (or held back in
     * deferredRequests) times out. Must be called with the mutex held.
     *
     * @return the time point, or an empty optional if there are no
     *         requests which may time out
     */
    [[nodiscard]] std::optional<std::chrono::steady_clock::time_point>
    getNextTimeout() const;

    /**
     * A request for the user completed. Release its slot and move the
     * next request held back for the user (if any), and the requests
     * held back for the user identical to it, to the queue of requests
     * to send. Must be called with the mutex held.
     */
    void releaseUserSlot(const std::string& username);

    // The multimap to store the opaque of pending requests sorted by their
    // timeout times
    std::multimap<std::chrono::steady_clock::time_point, uint32_t>
            pendingRequests;

    /// The mutex variable used to protect access to _all_ the internal
    /// members
    std::mutex mutex;
    /// The daemon thread will block and wait on this variable when there
    /// isn't any work to do
    std::condition_variable condition_variable;

    /// A list of available connections to use as authentication providers
    std::vector<Connection*> connections;
    /// The RoundRobin dispatcher used to iterate over the auth providers
    /// to use
    cb::RoundRobin<decltype(connections)> authprovider;

    /**
     * All of the various tasks enqueue their SASL request in this queue
     * to allow the authentication provider thread to inject them into
     * the worker thread (to avoid a possible deadlock)
     */
    std::queue<AuthnAuthzServiceTask*> incomingRequests;

    /**
     * We need to pass the response information from one of the frontend
     * thread back to the sasl task, and we'd like to use the same
     * logic when we're terminating the connections.
     */
    struct AuthResponse {
        AuthResponse(uint32_t opaque, std::string payload)
            : opaque(opaque),
              status(cb::mcbp::Status::Etmpfail),
              payload(std::move(payload)) {
        }
        AuthResponse(uint32_t opaque,
                     cb::mcbp::Status status,
                     std::string_view value)
            : opaque(opaque), status(status), payload(value) {
        }
        uint32_t opaque;
        cb::mcbp::Status status;
        std::string payload;
    };

    /**
     * All of the various responses is stored within this queue to
     * be handled by the daemon thread
     */
    std::deque<std::unique_ptr<AuthResponse>> incommingResponse;

    std::vector<Connection*> pendingRemoveConnection;

    // Counter incremented for each request added to the requestMap
    cb::RelaxedAtomic<size_t> totalAuthRequestSent;

    // Counter incremented for each request removed from the requestMap
    cb::RelaxedAtomic<size_t> totalAuthRequestReceived;

    /**
     * Counter incremented for each request attached to an identical
     * request already in flight
     */
    cb::RelaxedAtomic<size_t> totalAuthRequestDeduplicated;

    /**
     * Counter incremented for each request held back as the user had
     * reached the limit of requests in flight
     */
    cb::RelaxedAtomic<size_t> totalAuthRequestFairnessDeferred;

    /**
     * Counter incremented for each request which had to wait in
     * incomingRequests as all of the slots for pending requests were in use
     */
    cb::RelaxedAtomic<size_t> totalAuthRequestLimitReached;

    /**
     * The number of requests at the front of incomingRequests already
     * counted in totalAuthRequestLimitReached (so that we count each
     * request only once)
     */
    size_t numLimitReachedCounted = 0;

    /**
     * Remove the request at the front of incomingRequests. Must be called
     * with the mutex held
     */
    void popIncomingRequest();

    /**
     * Attach the request to an identical request in flight (if any) so
     * that it receives the same response. Must be called with the mutex
     * held.
     *
     * @param request the request to attach
     * @param key the deduplication key of the request
     * @return true if the request was attached (and must be removed from
     *         incomingRequests), false if it must be sent
     */
    bool attachToInflightRequest(AuthnAuthzServiceTask& request,
                                 const std::string& key);

    /**
     * Attach all of the requests in incomingRequests identical to a
     * request in flight to that request (and remove them from the queue),
     * keeping the order of the remaining requests. Used when the limit of
     * requests in flight is reached, as the requests at the end of the
     * queue would otherwise have to wait until the request they match
     * has completed. Must be called with the mutex held
     */
    void attachQueuedDuplicates();

    /**
     * The number of requests currently in flight (the size of requestMap).
     * Kept separately so that addStats() doesn't need to acquire the mutex
     */
    cb::RelaxedAtomic<size_t> numPendingRequests;

    /**
     * The number of requests waiting to be sent (the size of
     * incomingRequests and deferredRequests). Kept separately so that
     * addStats() doesn't need to acquire the mutex
     */
    cb::RelaxedAtomic<size_t> numQueuedRequests;

    /**
     * Update the gauges for the number of pending and queued requests.
     * Must be called with the mutex held
     */
    void updateQueueStats();

    class ActiveUsers {
    public:
        void login(const std::string& user);

        void logoff(const std::string& user);

        nlohmann::json to_json() const;

    private:
        mutable std::mutex mutex;
        std::unordered_map<std::string, uint32_t> users;
    } activeUsers;

    /**
     * The interval we'll push the current active users to the external
     * authentication service.
     *
     * The list can't be considered as "absolute" as memcached is a
     * highly multithreaded application and we may have disconnects
     * happening in multiple threads at the same time and we might
     * have login messages waiting to acquire the lock for the map.
     * The intention with the list is that we'll poll the users from
     * LDAP to check if the group membership has changed since the last
     * time we checked. Given that LDAP is an external system and it
     * can't push change notifications to our system our guarantee
     * is that the change is reflected in memcached at within 2 times
     * of the interval we push these users.
     *
     * We don't need microseconds resolution "in production", but
     * we don't want to have our unit tests wait multiple seconds
     * for this message to be sent
     */
    std::atomic<std::chrono::microseconds> activeUsersPushInterval{
            std::chrono::minutes(5)};

    /**
     * The duration indicating when a response from the external auth provider
     * is considered slow.
     */
    std::atomic<std::chrono::microseconds> externalAuthSlowDuration{
            std::chrono::seconds(5)};

    /**
     * The duration to determine when to timeout a request to external auth
     */
    std::atomic<std::chrono::microseconds> externalAuthRequestTimeout{
            std::chrono::seconds(60)};

    /**
     * The time point we last sent the list of active users to the auth
     * provider
     */
    std::chrono::steady_clock::time_point activeUsersLastSent;

    /**
     * It should be possible for the authentication provider to
     * invalidate the entire cache, but we can't simply drop the
     * current cache as that would cause all of the connected clients
     * to be disconnected. Instead the authentication provider may
     * tell us to start requesting a new RBAC entry if the cached
     * one is older than a given time point. Combined with the logic
     * that we'll push all of the connected users the authentication
     * provider can make sure that all of the connections use the
     * correct RBAC definition. Ideally we would have stored this
     * as a std::chrono::steady_clock::TimePoint, but that don't
     * play well with std::atomic, so we're storing the raw
     * number of seconds instead.
     */
    std::atomic<uint64_t> rbacCacheEpoch{{}};

    std::atomic_bool loggingEnabled{false};

    // Cap the number of pending requests to set a cap on max data sent to
    // ns_server
    static constexpr size_t maxPendingRequests = 100;

    /**
     * Cap the number of pending requests for a single user so that a
     * single user can't consume all of the slots (identical requests are
     * deduplicated and don't count towards the limit)
     */
    static constexpr size_t maxPendingRequestsPerUser = 10;
};

extern std::unique_ptr<ExternalAuthManagerThread> externalAuthManager;
