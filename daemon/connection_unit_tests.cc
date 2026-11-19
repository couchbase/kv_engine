/*
 *     Copyright 2019-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */

#include "authn_authz_service_task.h"
#include "bucket_manager.h"
#include "connection_libevent.h"
#include "daemon/external_auth_manager_thread.h"
#include "enginemap.h"
#include "front_end_thread.h"
#include "log_macros.h"
#include "nobucket_taskable.h"
#include "protocol/mcbp/sasl_start_command_context.h"
#include "protocol/mcbp/sasl_step_command_context.h"
#include "settings.h"

#include <daemon/cookie.h>
#include <executor/executorpool.h>
#include <executor/fake_executorpool.h>
#include <mcbp/protocol/framebuilder.h>
#include <platform/socket.h>

#include <folly/ScopeGuard.h>
#include <folly/portability/GTest.h>
#include <folly/synchronization/Baton.h>
#include <future>
#include <thread>

/// A mock connection
class MockConnection : public LibeventConnection {
public:
    explicit MockConnection(FrontEndThread& frontEndThread)
        : LibeventConnection(frontEndThread) {
        constexpr auto options = BEV_OPT_UNLOCK_CALLBACKS |
                                 BEV_OPT_CLOSE_ON_FREE |
                                 BEV_OPT_DEFER_CALLBACKS;
        bev.reset(bufferevent_socket_new(
                frontEndThread.eventBase.getLibeventBase(), -1, options));
        bufferevent_setcb(bev.get(),
                          LibeventConnection::rw_callback,
                          LibeventConnection::rw_callback,
                          LibeventConnection::event_callback,
                          this);

        bufferevent_enable(bev.get(), EV_READ);
        BucketManager::instance().associateInitialBucket(*this);
    }

    /// Simulates a connection reset.
    void mockConnReset() {
        EVUTIL_SET_SOCKET_ERROR(ECONNRESET);
        event_callback(BEV_EVENT_EOF | BEV_EVENT_ERROR);
    }

    /// Allocates a cookie.
    Cookie& allocateCookie() {
        cookies.emplace_back(std::make_unique<Cookie>(*this));
        return *cookies.back();
    }

    using Connection::checkRemainingThrottledCookies;
    using Connection::executeCommandsCallback;

    /// Observe the order connections are woken up in in the provided vector
    void recordCallbacks(std::vector<Connection*>& order) {
        callbackOrder = &order;
        bufferevent_setcb(bev.get(), recordCallback, nullptr, nullptr, this);
    }

    Cookie& getFirstCookie() {
        Expects(!cookies.empty());
        return *cookies.front();
    }

    void forEachCookie(const std::function<void(Cookie&)>& callback) {
        for (auto& c : cookies) {
            callback(*c);
        }
    }

    /// Detach the read/write/event callbacks from the underlying
    /// bufferevent so that draining any bufferevent callback which was
    /// triggered (but not yet run) via triggerCallback() is side-effect
    /// free, rather than running the connection's real packet execution
    /// pipeline.
    void detachBuffereventCallbacks() {
        bufferevent_setcb(bev.get(), nullptr, nullptr, nullptr, nullptr);
    }

    /// Returns the current state of the connection.
    auto getState() const {
        return state;
    }

    /// Mark the DCP stream as throttled (this is normally done from
    /// tryToProgressDcpStream() when the engine returns throttled)
    void throttleDcpStream() {
        setDcpStreamThrottled(true);
    }

    bool isDcpStreamThrottled() const {
        return dcpStreamThrottled;
    }

    /// Rewind DCP stream throttle to provided duration ago
    void rewindDcpThrottleStart(std::chrono::milliseconds duration) {
        dcpThrottleStart -= duration;
    }

    /// Rewind the last change of the send queue size by the provided duration
    void rewindSendQueueProgress(std::chrono::seconds duration) {
        sendQueueInfo.last -= duration;
    }

    /// Append data to the input buffer, as if the client had sent it
    void addInput(cb::const_byte_buffer data) {
        evbuffer_add(
                bufferevent_get_input(bev.get()), data.data(), data.size());
    }

    bool isReadEnabled() const {
        return (bufferevent_get_enabled(bev.get()) & EV_READ) != 0;
    }

protected:
    /// A callback which records the connection and (like the real callback
    /// in processAllReadyCookies(), without executing the commands)
    /// re-evaluates its throttled commands after it was woken by the tick
    static void recordCallback(bufferevent*, void* arg) {
        auto* self = static_cast<MockConnection*>(arg);
        self->callbackOrder->push_back(self);
        for (auto& c : self->cookies) {
            self->reEvaluateThrottledCookie(*c);
        }
        self->checkRemainingThrottledCookies();
    }

    std::vector<Connection*>* callbackOrder = nullptr;
};

class MockFrontEndThread : public FrontEndThread {
public:
    /// Adds a mock connection to the front end thread.
    MockConnection& addMockConnection() {
        auto connection = std::make_unique<MockConnection>(*this);
        auto* conn = connection.get();
        add_connection(std::move(connection));
        return *conn;
    }

    void removeMockConnection(MockConnection& connection) {
        destroy_connection(connection);
    }

    /// Get the queue of throttled connections (as a vector to compare with)
    std::vector<Connection*> getThrottledQueue() const {
        return getThrottledConnections();
    }

    /// Run wakeThrottledConnections() and return the order the connections'
    /// callbacks ran in
    std::vector<Connection*> getThrottledWakeOrder() {
        std::vector<Connection*> order;
        iterate_connections([&order](Connection& c) {
            static_cast<MockConnection&>(c).recordCallbacks(order);
        });
        wakeThrottledConnections();
        // Run the deferred callbacks triggered by the wake up
        eventBase.loopOnce(EVLOOP_NONBLOCK);
        return order;
    }
};

/// Exposes the protected internals of ExternalAuthManagerThread needed to
/// drive handleTimeoutRequest() directly from a test, without having to
/// start the real background thread.
class TestableExternalAuthManagerThread : public ExternalAuthManagerThread {
public:
    void testHandleTimeoutRequest() {
        std::lock_guard<std::mutex> guard(mutex);
        handleTimeoutRequest();
    }

    /// Insert an entry directly into pendingRequests, bypassing the normal
    /// request flow, so tests can force a chosen deadline (in particular,
    /// two entries sharing the exact same deadline).
    void insertPendingRequest(std::chrono::steady_clock::time_point deadline,
                              uint32_t opaque) {
        std::lock_guard<std::mutex> guard(mutex);
        pendingRequests.emplace(deadline, opaque);
    }

    size_t getPendingRequestsSize() {
        std::lock_guard<std::mutex> guard(mutex);
        return pendingRequests.size();
    }

    size_t countPendingRequestsAt(
            std::chrono::steady_clock::time_point deadline) {
        std::lock_guard<std::mutex> guard(mutex);
        return pendingRequests.count(deadline);
    }

    size_t getIncomingResponseSize() {
        std::lock_guard<std::mutex> guard(mutex);
        return incommingResponse.size();
    }
};

class ConnectionUnitTests : public ::testing::Test {
public:
    static void SetUpTestCase() {
        cb::logger::createBlackholeLogger();
        // Initialize the RBAC subsystem.
        cb::rbac::initialize();
        if (!externalAuthManager) {
            // Initialize the external authentication manager.
            externalAuthManager = std::make_unique<ExternalAuthManagerThread>();
        }
        // Make sure that we have the buckets submodule initialized and
        // have no-bucket available.
        BucketManager::instance();
    }

    void SetUp() override {
        frontEndThread = std::make_unique<MockFrontEndThread>();
        connection = &frontEndThread->addMockConnection();
    }

    void TearDown() override {
        // Tests which need throttling enable it explicitly
        Settings::instance().setThrottleEnabled(false);
        try {
            frontEndThread->removeMockConnection(*connection);
        } catch (const std::logic_error&) {
            // Mock connection was already removed.
        }
        connection = nullptr;
        frontEndThread.reset();
    }

    static void TearDownTestCase() {
        BucketManager::instance().shutdown();
    }

    void resetConnectionTest(bool emptySendQueue);

    void expectDcpStepRescheduled();

    std::size_t countTickCallbacks(int ticks);

    /// Throttle the provided command (cookie) of the connection
    void throttleCommand(MockConnection& c, Cookie& cookie) {
        initializeGet(cookie);
        cookie.setEwouldblock();
        cookie.setThrottled(true);
        frontEndThread->addThrottledConnection(c);
    }

    /// Give the cookie a GET command to "execute"
    void initializeGet(Cookie& cookie) {
        using namespace cb::mcbp;
        // processNotifiedCookie() records into this histogram (normally
        // sized during front-end thread startup)
        cookie_notification_histogram.resize(1);
        RequestBuilder builder({requestBuffer.data(), requestBuffer.size()});
        builder.setMagic(Magic::ClientRequest);
        builder.setOpcode(ClientOpcode::Get);
        builder.setKey("key");
        const auto now = std::chrono::steady_clock::now();
        cookie.initialize(
                now, now, *reinterpret_cast<const Header*>(builder.getFrame()));
    }

    /// Is the connection still owned by the front end thread (not freed)
    bool isConnectionAlive(const Connection* c) const {
        bool found = false;
        frontEndThread->iterate_connections(
                [c, &found](Connection& conn) { found |= (&conn == c); });
        return found;
    }

    /**
     * Expect the connection to have been freed. If it wasn't (it leaked
     * with a blocked command) release its blocked commands so that TearDown
     * may destroy it without hitting the would-block check in ~Cookie.
     */
    void expectConnectionFreed(MockConnection* c) {
        if (!isConnectionAlive(c)) {
            return;
        }
        ADD_FAILURE() << "The connection was not freed. State: "
                      << int(c->getState());
        c->detachBuffereventCallbacks();
        c->forEachCookie([](Cookie& cookie) {
            cookie.setThrottled(false);
            cookie.clearEwouldblock();
            cookie.reset();
        });
    }

    /// Make the connection a DCP connection and throttle its stream
    static void throttleDcp(MockConnection& c) {
        c.setDcpConnHandler({}, {});
        c.throttleDcpStream();
    }

    std::array<uint8_t, 256> requestBuffer{};

    void saslTaskSkippedAfterDisconnectTest(cb::mcbp::ClientOpcode opcode);

protected:
    std::unique_ptr<MockFrontEndThread> frontEndThread;
    MockConnection* connection{nullptr};
};

TEST_F(ConnectionUnitTests, MB43374) {
    EXPECT_STREQ("unknown:0", connection->getConnectionId().data());
    // Verify that the client can't mess up the output by providing "
    connection->setConnectionId(R"(This "is" my life)");
    auto msg = fmt::format("{}", connection->getConnectionId().data());
    EXPECT_EQ("This  is  my life", msg);
}

TEST_F(ConnectionUnitTests, CpuTime) {
    using namespace std::chrono_literals;
    connection->addCpuTime(40ns);
    connection->addCpuTime(30ns);
    connection->addCpuTime(10ns);
    connection->addCpuTime(20ns);

    nlohmann::json json = *connection;
    EXPECT_EQ("10", json["min_sched_time"]);
    EXPECT_EQ("40", json["max_sched_time"]);
    EXPECT_EQ("100", json["total_cpu_time"]);
}

TEST_F(ConnectionUnitTests, NotificationOrder) {
    // Test mimicking what would happen if a frontend thread was the last
    // owner of a ConnHandler. There may be pending callbacks from
    // scheduleDcpStep, and these must execute _before_ the callback scheduled
    // by ~ConnHandler in cookieIface->release(*cookie).

    // Connection::executeCommandsCallback may record stats,
    // make sure the appropriate histogram exists.
    scheduler_info.resize(1);
    // start a simplified frontend thread
    auto& evb = frontEndThread->eventBase;
    std::thread fakeFrontendThread([&] { evb.loopForever(); });

    auto cookie = std::make_unique<Cookie>(*connection);
    // fake the engine creating a ConnHandler and reserving the cookie
    cookie->reserve();

    folly::Baton<> eventBaseThreadBusy;
    folly::Baton<> callbackOneScheduled;
    folly::Baton<> callbackOneComplete;

    // set up some work running in the event base thread
    evb.runInEventBaseThread([&] {
        eventBaseThreadBusy.post();
        // Wait for the main test thread to schedule callback 1.
        // That way, 1 was _definitely_ scheduled before the cookie
        // release call below.
        callbackOneScheduled.wait();

        // Inside release(), a callback is provided to be run in the event
        // base thread.
        // The expectation is that this will be executed _after_ any previously
        // queued callbacks - e.g., scheduleDcpStep captures a Connection by
        // reference, and this is only safe as long as the cookie refcount
        // is above zero.

        // If this ordering expectation is not met, the cookie could be
        // released, and the connection destroyed, while other queued callbacks
        // still reference the connection.

        // MB-50967: cookie release previously called
        //   eventBase.runInEventBaseThread(...)
        // Normally this function will enqueue the callback in a
        // NotificationQueue.
        // _However_, if the calling thread _is_ the event base thread,
        // the queue may be short circuited and the callback triggered sooner.
        // This would break the expected ordering, and could make later
        // callbacks unsafe.
        // Instead:
        //   eventBase.runInEventBaseThreadAlwaysEnqueue(...)
        // can be called. This will not short circuit if in the event base
        // thread.

        // *Callback 2* queued inside release
        ASSERT_TRUE(evb.inRunningEventBaseThread());
        cookie->release();
    });

    // wait for the event base thread to have started draining the
    // NotificationQueue. This splices out the pending notifications to work on.
    // Anything queued after that will be run in a later loop iteration.
    eventBaseThreadBusy.wait();

    // now schedule a callback which we expect will be executed _before_ the
    // cookie refcount is decreased
    // *Callback 1*
    ASSERT_FALSE(evb.inRunningEventBaseThread());
    evb.runInEventBaseThread([&] {
        // MB-50967: the callback inside `cookie->release()` skipped the queue
        // and was executed before this one, meaning the refcount was zero
        // (and the connection could potentially be destroyed).
        EXPECT_EQ(1, cookie->getRefcount());
        callbackOneComplete.post();
    });
    callbackOneScheduled.post();

    callbackOneComplete.wait();
    evb.terminateLoopSoon();
    fakeFrontendThread.join();

    // confirm that the cookie _was_ actually released
    EXPECT_EQ(0, cookie->getRefcount());
}

/**
 * Tests that a connection is closed promptly when the connection is reset.
 *
 * Bug: When the connection is reset with non-empty send queue, we did not
 * trigger a libevent callback to fully close the connection.
 *
 * @param emptySendQueue Whether the send queue should be empty.
 */
void ConnectionUnitTests::resetConnectionTest(bool emptySendQueue) {
    if (!emptySendQueue) {
        connection->copyToOutputStream(std::string_view("hello"));
    }

    auto& cookie = connection->allocateCookie();
    // Reserve the cookie to ensure that the connection reset happens with
    // a blocked command (could be DCP also).
    cookie.reserve();
    cookie.setEwouldblock();

    auto& evb = frontEndThread->eventBase;

    bool releaseCalled = false;
    evb.runInEventBaseThread([&] {
        // Send CONNRESET to the connection while we have a blocked cookie.
        ASSERT_EQ(Connection::State::running, connection->getState());
        connection->mockConnReset();
        ASSERT_EQ(Connection::State::pending_close, connection->getState());

        // Clear the blocked state, and release the cookie.
        cookie.clearEwouldblock();
        // The blocked cookie has only 1 reference, since we called .reserve().
        // We call release() to drop the reference, however note that this
        // schedules a callback to be run later on the front-end thread.
        ASSERT_EQ(1, cookie.getRefcount());
        cookie.release();
        // Expect no change in the refcount, since the callback has not been
        // run yet.
        ASSERT_EQ(1, cookie.getRefcount());
        releaseCalled = true;
        // The connection is still pending close, since the callback has not
        // been run yet.
        EXPECT_EQ(Connection::State::pending_close, connection->getState());
    });

    EXPECT_FALSE(releaseCalled);
    // The first loop iteration will run our callback above, which will
    // trigger the connection reset and call cookie.release().
    evb.loopOnce(EVLOOP_NONBLOCK);
    EXPECT_TRUE(releaseCalled);
    // The second loop iteration is needed to run the connection callback
    // libevent read callback, which will move the connection to
    // immediate_close.
    evb.loopOnce(EVLOOP_NONBLOCK);

    // The connection should be closed and the object will be deleted.
    // If we try to delete the connection object again, it should throw an
    // exception since it was already deleted.
    EXPECT_THROW(frontEndThread->destroy_connection(*connection),
                 std::logic_error);
}

TEST_F(ConnectionUnitTests, MB_67796_emptySendQueue) {
    resetConnectionTest(true);
}

TEST_F(ConnectionUnitTests, MB_67796_nonEmptySendQueue) {
    resetConnectionTest(false);
}

/**
 * MB-75165: the DCP step loop stops early when the time slice or the
 * request budget is used up. If it stops before queuing anything, no
 * write-drain callback will run it again and the engine only notifies
 * paused producers, so it must schedule the next callback itself.
 *
 * Run one callback on a DCP connection and check that another one was
 * scheduled.
 */
void ConnectionUnitTests::expectDcpStepRescheduled() {
    // Connection::executeCommandsCallback records into this histogram
    scheduler_info.resize(1);
    connection->setDcpConnHandler({}, {});

    connection->executeCommandsCallback();
    ASSERT_EQ(Connection::State::running, connection->getState());
    ASSERT_EQ(0, connection->getSendQueueSize());

    std::vector<Connection*> order;
    connection->recordCallbacks(order);
    frontEndThread->eventBase.loopOnce(EVLOOP_NONBLOCK);
    EXPECT_EQ(1, order.size())
            << "The step loop stopped early with nothing queued and nothing "
               "will run it again";
}

TEST_F(ConnectionUnitTests, MB75165_DcpStepTimeSliceUsedUp) {
    // The callback starts with its time slice already used up (as if the
    // thread was descheduled), so the loop stops before calling step()
    auto& settings = Settings::instance();
    const auto oldTimeSlice = settings.getCommandTimeSlice();
    settings.setCommandTimeSlice(std::chrono::milliseconds{0});
    expectDcpStepRescheduled();
    settings.setCommandTimeSlice(oldTimeSlice);
}

TEST_F(ConnectionUnitTests, MB75165_DcpStepRequestBudgetUsedUp) {
    // In production inbound packets with no response (e.g. buffer acks)
    // use up the budget; a budget of zero gets the loop to the same state
    // without an engine to execute them
    auto& settings = Settings::instance();
    const auto oldRequests =
            settings.getRequestsPerEventNotification(EventPriority::Low);
    settings.setRequestsPerEventNotification(0, EventPriority::Low);
    connection->setPriority(ConnectionPriority::Low);
    expectDcpStepRescheduled();
    settings.setRequestsPerEventNotification(oldRequests, EventPriority::Low);
}

/**
 * MB-75178: A notified cookie no longer runs in processNotifiedCookie(), but
 * in the callback it triggers. If that callback's time slice is used up
 * before it reaches the cookie, the cookie must not be left without another
 * callback, even when the connection is at its command limit (so no new
 * commands may be started).
 */
TEST_F(ConnectionUnitTests, MB75178_ReadyCookieAtCommandLimitIsRescheduled) {
    using namespace cb::mcbp;
    auto& settings = Settings::instance();
    const auto oldMax = settings.getMaxConcurrentCommandsPerConnection();
    const auto oldSlice = settings.getCommandTimeSlice();
    settings.setMaxConcurrentCommandsPerConnection(2);
    // Connection::executeCommandsCallback records into this histogram
    scheduler_info.resize(1);

    RequestBuilder builder({requestBuffer.data(), requestBuffer.size()});
    builder.setMagic(Magic::ClientRequest);
    builder.setOpcode(ClientOpcode::Get);
    builder.setKey("key");
    const auto& header = *reinterpret_cast<const Header*>(builder.getFrame());

    // Two commands which completed their engine I/O: processNotifiedCookie()
    // cleared ewouldblock, so both are ready to execute
    auto& first = connection->getFirstCookie();
    auto& second = connection->allocateCookie();
    const auto now = std::chrono::steady_clock::now();
    first.initialize(now, now, header);
    second.initialize(now, now, header);

    const auto guard = folly::makeGuard([&] {
        settings.setCommandTimeSlice(oldSlice);
        settings.setMaxConcurrentCommandsPerConnection(oldMax);
        first.reset();
        second.reset();
    });

    // The callback starts with its time slice already used up (e.g. the
    // thread was descheduled), so processAllReadyCookies() runs nothing
    settings.setCommandTimeSlice(std::chrono::milliseconds{0});
    connection->executeCommandsCallback();
    settings.setCommandTimeSlice(oldSlice);

    ASSERT_EQ(0, connection->getSendQueueSize());
    ASSERT_FALSE(first.empty());
    ASSERT_FALSE(second.empty());

    std::vector<Connection*> order;
    connection->recordCallbacks(order);
    frontEndThread->eventBase.loopOnce(EVLOOP_NONBLOCK);
    EXPECT_EQ(1, order.size())
            << "Ready cookies were not executed and no callback is scheduled";
}

/**
 * Connection::reEvaluateThrottledCookie() must un-throttle a cookie
 * synchronously (rather than via a deferred event base callback) so that
 * the cookie's state cannot be invalidated by a connection reset or bucket
 * teardown before the unthrottle completes.
 *
 * If this regresses back to going via Cookie::notifyIoComplete(), the
 * cookie would still be in the ewouldblock state immediately after
 * reEvaluateThrottledCookie() returns; ~Cookie() calls std::terminate() if
 * a cookie is destroyed while still marked ewouldblock, so TearDown() would
 * abort the test process in that case.
 */
TEST_F(ConnectionUnitTests, MB73414_ReEvaluateThrottledCookieIsSynchronous) {
    using namespace cb::mcbp;

    // processNotifiedCookie() records into this histogram, indexed by
    // thread.index; normally sized during front-end thread startup, which
    // MockFrontEndThread bypasses.
    cookie_notification_histogram.resize(1);
    std::array<uint8_t, 256> requestBuffer{};
    RequestBuilder builder({requestBuffer.data(), requestBuffer.size()});
    builder.setMagic(Magic::ClientRequest);
    builder.setOpcode(ClientOpcode::Get);
    builder.setKey("key");

    auto& cookie = connection->getFirstCookie();
    const auto now = std::chrono::steady_clock::now();
    cookie.initialize(
            now, now, *reinterpret_cast<const Header*>(builder.getFrame()));
    cookie.setEwouldblock();
    cookie.setThrottled(true);

    ASSERT_TRUE(cookie.isThrottled());
    ASSERT_TRUE(cookie.isEwouldblock());

    // Throttling is disabled by default, so once the tick woke the
    // connection Bucket::shouldThrottle() will return false and the cookie
    // should be un-throttled immediately (and may run)
    connection->setRecheckThrottledCookies(true);
    connection->reEvaluateThrottledCookie(cookie);

    EXPECT_FALSE(cookie.isThrottled());
    EXPECT_FALSE(cookie.isEwouldblock());
    EXPECT_EQ(cb::engine_errc::success, cookie.getAiostat());

    // processNotifiedCookie() calls triggerCallback(), which schedules the
    // connection's read callback as a deferred libevent callback rather than
    // running it inline. Until that deferred callback actually runs, libevent
    // holds an extra reference on the connection's bufferevent to keep it
    // alive - freeing the connection (in TearDown()) before draining it here
    // leaves that reference dangling and the bufferevent (and its evbuffers)
    // leaked. Detach the callbacks first so draining it doesn't try to run
    // the connection's real packet execution pipeline against a cookie that
    // was never fully set up for that (e.g. never authenticated/validated).
    connection->detachBuffereventCallbacks();
    frontEndThread->eventBase.loopOnce(EVLOOP_NONBLOCK);

    cookie.reset();
}

/**
 * MB-74226: Cookie::setThrottled() used to add (now - start) to
 * total_throttle_time when un-throttling, instead of
 * (now - throttle_start). That measured the command's entire elapsed
 * execution time rather than just the time spent throttled. Verify that
 * time spent processing before throttling begins is excluded.
 */
TEST_F(ConnectionUnitTests, MB74226_TotalThrottleTimeExcludesPreThrottleTime) {
    using namespace cb::mcbp;
    using namespace std::chrono_literals;

    std::array<uint8_t, 256> requestBuffer{};
    RequestBuilder builder({requestBuffer.data(), requestBuffer.size()});
    builder.setMagic(Magic::ClientRequest);
    builder.setOpcode(ClientOpcode::Get);
    builder.setKey("key");

    auto& cookie = connection->getFirstCookie();
    const auto start = std::chrono::steady_clock::now();
    cookie.initialize(
            start, start, *reinterpret_cast<const Header*>(builder.getFrame()));

    // Simulate time spent processing the command before it gets throttled.
    std::this_thread::sleep_for(100ms);
    cookie.setThrottled(true);

    // Simulate time spent throttled.
    std::this_thread::sleep_for(20ms);
    cookie.setThrottled(false);
    const auto end = std::chrono::steady_clock::now();

    const auto totalThrottleTime = cookie.getTotalThrottleTime();
    const auto totalElapsed =
            std::chrono::duration_cast<std::chrono::microseconds>(end - start);

    // With the bug, totalThrottleTime would be (end - start), i.e. roughly
    // the full 120ms elapsed. Fixed, it should only reflect the ~20ms
    // spent throttled - well under half of the total elapsed time.
    EXPECT_GT(totalThrottleTime.count(), 0);
    EXPECT_LT(totalThrottleTime.count(), totalElapsed.count() / 2);

    cookie.reset();
}

/**
 * Verify that resuming a throttled DCP stream records the wait in the
 * buckets throttle histogram.
 */
TEST_F(ConnectionUnitTests, MB74217_DcpThrottleTimeIsRecorded) {
    using namespace std::chrono_literals;

    auto& threadStats =
            connection->getBucket()
                    .low_resolution_stats[connection->getThread().index];
    auto& histogram = threadStats.throttle_times;
    const auto initialCount = histogram.getValueCount();

    connection->throttleDcpStream();
    ASSERT_TRUE(connection->isDcpStreamThrottled());
    // Pretend the stream has been throttled for 100ms
    connection->rewindDcpThrottleStart(100ms);

    connection->resumeThrottledDcpStream();
    EXPECT_FALSE(connection->isDcpStreamThrottled());

    // Verify count added to historgram
    ASSERT_EQ(initialCount + 1, histogram.getValueCount());
    EXPECT_LE(50ms, std::chrono::microseconds(histogram.getMaxValue()));

    // BucketManager::tick() calls resumeThrottledDcpStream() for _all_
    // throttleable DCP connections; one which isn't throttled should not
    // add a sample.
    connection->resumeThrottledDcpStream();
    EXPECT_EQ(initialCount + 1, histogram.getValueCount());
}

/**
 * MB-73412: pendingRequests used to be a std::map keyed by deadline. Two
 * requests sharing the exact same deadline would collide, and the second
 * emplace() would silently be dropped (map::emplace is a no-op on a
 * duplicate key), losing timeout tracking for that request. Verify the
 * multimap retains both entries.
 */
TEST(ExternalAuthManagerThreadUnitTest,
     MB73412_PendingRequestsAllowsSameDeadline) {
    TestableExternalAuthManagerThread mgr;
    const auto deadline = std::chrono::steady_clock::now();

    mgr.insertPendingRequest(deadline, 1);
    mgr.insertPendingRequest(deadline, 2);

    EXPECT_EQ(2, mgr.countPendingRequestsAt(deadline));
}

/**
 * MB-73412: handleTimeoutRequest() used to leave timed-out entries in
 * pendingRequests, so the same entry would be timed out again (and another
 * synthetic response queued) on every subsequent call until a real response
 * arrived. Verify a second call finds nothing left to time out.
 */
TEST(ExternalAuthManagerThreadUnitTest,
     MB73412_HandleTimeoutRequestErasesEntry) {
    TestableExternalAuthManagerThread mgr;
    const auto deadline = std::chrono::steady_clock::now();
    mgr.insertPendingRequest(deadline, 1);

    mgr.testHandleTimeoutRequest();
    EXPECT_EQ(0, mgr.getPendingRequestsSize());
    EXPECT_EQ(1, mgr.getIncomingResponseSize());

    // Prior to the fix this would have found the same (never erased) entry
    // still expired, and queued a second, duplicate synthetic response.
    mgr.testHandleTimeoutRequest();
    EXPECT_EQ(0, mgr.getPendingRequestsSize());
    EXPECT_EQ(1, mgr.getIncomingResponseSize());
}

/** A task which only records that it received a response */
class MockAuthnAuthzServiceTask : public AuthnAuthzServiceTask {
public:
    void externalResponse(cb::mcbp::Status, std::string_view) override {
        baton.post();
    }
    folly::Baton<> baton;
};

/**
 * Exposes the internals of ExternalAuthManagerThread so that the test
 * may put it in the state where the cap of pending requests is reached.
 */
class MockExternalAuthManagerThread : public ExternalAuthManagerThread {
public:
    void fillRequestMap(Connection& provider,
                        AuthnAuthzServiceTask& pending,
                        AuthnAuthzServiceTask& queued) {
        std::lock_guard<std::mutex> guard(mutex);
        connections.push_back(&provider);
        while (requestMap.size() < maxPendingRequests) {
            auto& entry = requestMap[next++];
            entry.provider = &provider;
            entry.task = &pending;
        }
        incomingRequests.push(&queued);
    }
};

/**
 * MB-74514: When the cap of pending requests was reached and there were
 * more requests queued, the thread would spin while holding the mutex,
 * blocking responseReceived() forever (and the front end thread calling
 * it). Verify that a response is still delivered in that state.
 */
TEST_F(ConnectionUnitTests, MB74514_ResponseDeliveredWhenRequestCapReached) {
    MockAuthnAuthzServiceTask pending;
    MockAuthnAuthzServiceTask queued;
    MockExternalAuthManagerThread manager;
    // Avoid trying to push the active users to our mock provider
    manager.setPushActiveUsersInterval(std::chrono::hours(1));
    manager.fillRequestMap(*connection, pending, queued);
    manager.start();

    std::vector<uint8_t> buffer(sizeof(cb::mcbp::Response));
    cb::mcbp::ResponseBuilder builder({buffer.data(), buffer.size()});
    builder.setMagic(cb::mcbp::Magic::ServerResponse);
    builder.setOpcode(cb::mcbp::ServerOpcode::Authenticate);
    builder.setStatus(cb::mcbp::Status::Etmpfail);
    builder.setOpaque(0);

    auto future = std::async(std::launch::async, [&manager, &builder]() {
        manager.responseReceived(*builder.getFrame());
    });
    if (future.wait_for(std::chrono::seconds(30)) !=
        std::future_status::ready) {
        // The thread holds the mutex forever so we can't shut it down
        fmt::print(stderr, "MB74514: responseReceived() blocked\n");
        std::abort();
    }
    EXPECT_TRUE(pending.baton.try_wait_for(std::chrono::seconds(30)));

    manager.shutdown();
    manager.waitForState(Couchbase::ThreadState::Zombie);
}

/**
 * Throttled connections (both connections with throttled commands and
 * throttled DCP connections) share one queue per front end thread. The tick
 * removes all of them from the queue and wakes them in the order they were
 * throttled: DCP streams are resumed and throttled commands re-evaluated.
 */
TEST_F(ConnectionUnitTests, ThrottledConnectionsWokenInQueueOrder) {
    auto& second = frontEndThread->addMockConnection();
    auto& third = frontEndThread->addMockConnection();

    // A throttled DCP stream followed by connections with throttled commands
    throttleDcp(second);
    throttleCommand(third, third.getFirstCookie());
    throttleCommand(*connection, connection->getFirstCookie());

    using Order = std::vector<Connection*>;
    EXPECT_EQ((Order{&second, &third, connection}),
              frontEndThread->getThrottledQueue());
    EXPECT_EQ((Order{&second, &third, connection}),
              frontEndThread->getThrottledWakeOrder());

    // The woken connections are no longer queued and may progress
    EXPECT_TRUE(frontEndThread->getThrottledConnections().empty());
    EXPECT_FALSE(second.isThrottled());
    EXPECT_FALSE(second.isDcpStreamThrottled());
    EXPECT_FALSE(third.isThrottled());
    EXPECT_FALSE(third.getFirstCookie().isThrottled());
    EXPECT_FALSE(connection->isThrottled());
    EXPECT_FALSE(connection->getFirstCookie().isThrottled());

    // Nothing is woken if nothing is throttled
    EXPECT_TRUE(frontEndThread->getThrottledWakeOrder().empty());

    third.getFirstCookie().reset();
    connection->getFirstCookie().reset();
    frontEndThread->removeMockConnection(second);
    frontEndThread->removeMockConnection(third);
}

/**
 * A woken connection which gets throttled again is added to the back of the
 * queue (behind the connections throttled again before it).
 */
TEST_F(ConnectionUnitTests, ThrottledAgainAddedToBack) {
    auto& second = frontEndThread->addMockConnection();
    auto& third = frontEndThread->addMockConnection();
    throttleCommand(*connection, connection->getFirstCookie());
    throttleCommand(second, second.getFirstCookie());
    throttleDcp(third);

    using Order = std::vector<Connection*>;
    EXPECT_EQ((Order{connection, &second, &third}),
              frontEndThread->getThrottledWakeOrder());

    // They're added to the back of the queue in the order they get
    // throttled again
    third.throttleDcpStream();
    frontEndThread->addThrottledConnection(second);
    frontEndThread->addThrottledConnection(*connection);
    EXPECT_EQ((Order{&third, &second, connection}),
              frontEndThread->getThrottledQueue());

    connection->getFirstCookie().reset();
    second.getFirstCookie().reset();
    frontEndThread->removeMockConnection(second);
    frontEndThread->removeMockConnection(third);
}

/**
 * A connection is only queued once, even if it has both throttled commands
 * and a throttled DCP stream.
 */
TEST_F(ConnectionUnitTests, ThrottledConnectionQueuedOnce) {
    throttleDcp(*connection);
    throttleCommand(*connection, connection->getFirstCookie());
    frontEndThread->addThrottledConnection(*connection);
    EXPECT_EQ(1, frontEndThread->getThrottledConnections().size());
    EXPECT_TRUE(connection->isThrottled());

    // Throttling the already throttled stream doesn't queue it again
    connection->throttleDcpStream();
    EXPECT_EQ(1, frontEndThread->getThrottledConnections().size());

    // Both the stream and the command are woken
    frontEndThread->getThrottledWakeOrder();
    EXPECT_TRUE(frontEndThread->getThrottledConnections().empty());
    EXPECT_FALSE(connection->isDcpStreamThrottled());
    EXPECT_FALSE(connection->getFirstCookie().isThrottled());

    connection->getFirstCookie().reset();
}

/**
 * The tick removes all of the throttled connections from the queue A
 * connection whose commands are still throttled when they're re-evaluated
 * adds itself to the back of the queue again, while a resumed DCP connection
 * is only added again when its stream gets throttled again.
 */
TEST_F(ConnectionUnitTests, ThrottledAgainWhileBucketThrottled) {
    auto& bucket = BucketManager::instance().getNoBucket();
    const auto reserved = bucket.getThrottleReservedLimit();
    const auto hardLimit = bucket.getThrottleHardLimit();
    Settings::instance().setThrottleEnabled(true);
    ASSERT_EQ(cb::engine_errc::success, bucket.setThrottleLimits(0, 0));

    auto& dcp = frontEndThread->addMockConnection();
    auto& third = frontEndThread->addMockConnection();
    throttleCommand(*connection, connection->getFirstCookie());
    throttleDcp(dcp);
    throttleCommand(third, third.getFirstCookie());

    using Order = std::vector<Connection*>;
    EXPECT_EQ((Order{connection, &dcp, &third}),
              frontEndThread->getThrottledQueue());

    // All are removed from the queue and woken. The bucket is still over its
    // limit so the commands are throttled again when re-evaluated in their
    // callbacks (and their connections added back in the order they were
    // woken), while the DCP stream is resumed
    EXPECT_EQ((Order{connection, &dcp, &third}),
              frontEndThread->getThrottledWakeOrder());
    EXPECT_EQ((Order{connection, &third}), frontEndThread->getThrottledQueue());
    EXPECT_TRUE(connection->getFirstCookie().isThrottled());
    EXPECT_TRUE(third.getFirstCookie().isThrottled());
    EXPECT_FALSE(dcp.isThrottled());
    EXPECT_FALSE(dcp.isDcpStreamThrottled());

    // The DCP stream gets throttled again and is queued behind them
    dcp.throttleDcpStream();
    EXPECT_EQ((Order{connection, &third, &dcp}),
              frontEndThread->getThrottledQueue());

    ASSERT_EQ(cb::engine_errc::success,
              bucket.setThrottleLimits(reserved, hardLimit));
    bucket.resetThrottledCommands(*frontEndThread);
    frontEndThread->removeMockConnection(dcp);
    frontEndThread->removeMockConnection(third);
}

/**
 * The throttled commands are only re-evaluated in a callback after the tick
 * woke the connection (so a connection getting a callback for some other
 * reason can't jump the queue).
 */
TEST_F(ConnectionUnitTests, ThrottledOnlyReEvaluatedAfterTick) {
    throttleCommand(*connection, connection->getFirstCookie());
    auto& cookie = connection->getFirstCookie();

    // A callback which isn't from the tick leaves the command throttled
    std::vector<Connection*> order;
    connection->recordCallbacks(order);
    connection->triggerCallback(false);
    frontEndThread->eventBase.loopOnce(EVLOOP_NONBLOCK);
    using Order = std::vector<Connection*>;
    ASSERT_EQ((Order{connection}), order);
    EXPECT_TRUE(cookie.isThrottled());
    EXPECT_TRUE(cookie.isEwouldblock());
    EXPECT_TRUE(connection->isThrottled());

    // Once woken by the tick it is re-evaluated and may run
    EXPECT_EQ((Order{connection}), frontEndThread->getThrottledWakeOrder());
    EXPECT_FALSE(cookie.isThrottled());
    EXPECT_FALSE(cookie.isEwouldblock());
    EXPECT_FALSE(connection->isThrottled());

    cookie.reset();
}

/**
 * A woken connection which didn't get to re-evaluate all of its throttled
 * commands (e.g. it used up its time slice) adds itself back to throttled
 * list and waits for next tick to process them.
 */
TEST_F(ConnectionUnitTests, ThrottledNotReEvaluatedWaitsForNextTick) {
    throttleCommand(*connection, connection->getFirstCookie());
    auto& cookie = connection->getFirstCookie();
    frontEndThread->wakeThrottledConnections();
    EXPECT_FALSE(connection->isThrottled());

    // The callback ran out of time before getting to the throttled command
    connection->checkRemainingThrottledCookies();
    EXPECT_TRUE(cookie.isThrottled());
    using Order = std::vector<Connection*>;
    EXPECT_EQ((Order{connection}), frontEndThread->getThrottledQueue());

    // and it's re-evaluated after the next tick
    EXPECT_EQ((Order{connection}), frontEndThread->getThrottledWakeOrder());
    EXPECT_FALSE(cookie.isThrottled());
    EXPECT_TRUE(frontEndThread->getThrottledConnections().empty());

    cookie.reset();
}

/**
 * A connection is removed from the queue when it is destroyed (a throttled
 * DCP connection may be closed by the client while queued).
 */
TEST_F(ConnectionUnitTests, ThrottledRemovedWhenDestroyed) {
    auto& second = frontEndThread->addMockConnection();
    second.throttleDcpStream();
    frontEndThread->addThrottledConnection(*connection);
    ASSERT_EQ(2, frontEndThread->getThrottledConnections().size());

    frontEndThread->removeMockConnection(second);

    using Order = std::vector<Connection*>;
    EXPECT_EQ((Order{connection}), frontEndThread->getThrottledQueue());
}

/**
 * When the bucket is deleted its throttled connections are removed from the
 * queue, their throttled commands are reset and their DCP streams resumed.
 */
TEST_F(ConnectionUnitTests, ThrottledResetWhenBucketDeleted) {
    auto& dcp = frontEndThread->addMockConnection();
    throttleCommand(*connection, connection->getFirstCookie());
    throttleDcp(dcp);
    auto& cookie = connection->getFirstCookie();
    ASSERT_EQ(2, frontEndThread->getThrottledConnections().size());

    BucketManager::instance().getNoBucket().resetThrottledCommands(
            *frontEndThread);
    EXPECT_TRUE(frontEndThread->getThrottledConnections().empty());
    EXPECT_FALSE(connection->isThrottled());
    EXPECT_FALSE(cookie.isThrottled());
    EXPECT_FALSE(cookie.isEwouldblock());
    EXPECT_FALSE(dcp.isThrottled());
    EXPECT_FALSE(dcp.isDcpStreamThrottled());

    frontEndThread->removeMockConnection(dcp);
}

/**
 * A throttled command is marked would-block, which keeps a closing
 * connection in pending_close. Closing connections never run to
 * re-evaluate cookies so close() must release them.
 * The client disconnects while one of its commands is throttled.
 */
TEST_F(ConnectionUnitTests, ClosedWhileThrottledIsFreed) {
    // Connection::executeCommandsCallback records into this histogram
    scheduler_info.resize(1);
    throttleCommand(*connection, connection->getFirstCookie());

    connection->mockConnReset();
    expectConnectionFreed(connection);
    EXPECT_TRUE(frontEndThread->getThrottledConnections().empty());
}

/**
 * The tick takes the connection off the queue and schedules its callback,
 * but the client disconnects before the callback runs (so the connection is
 * no longer running when it is woken).
 */
TEST_F(ConnectionUnitTests, ThrottledWokenThenClosedIsFreed) {
    scheduler_info.resize(1);
    throttleCommand(*connection, connection->getFirstCookie());

    frontEndThread->wakeThrottledConnections();
    ASSERT_TRUE(frontEndThread->getThrottledConnections().empty());
    connection->mockConnReset();
    // Run the callback scheduled by the tick
    frontEndThread->eventBase.loopOnce(EVLOOP_NONBLOCK);
    expectConnectionFreed(connection);
    EXPECT_TRUE(frontEndThread->getThrottledConnections().empty());
}

/**
 * close() stops at the first would-block command. A throttled command
 * behind a command waiting for the engine must be released too.
 */
TEST_F(ConnectionUnitTests, ClosedWhileThrottledBehindBlockedCommandIsFreed) {
    scheduler_info.resize(1);
    // The first command waits for the engine, a reorderable command started
    // after it is throttled
    auto& blocked = connection->getFirstCookie();
    initializeGet(blocked);
    blocked.setEwouldblock();
    throttleCommand(*connection, connection->allocateCookie());

    connection->mockConnReset();
    EXPECT_EQ(Connection::State::pending_close, connection->getState());
    EXPECT_TRUE(frontEndThread->getThrottledConnections().empty());

    // The engine completes the first command
    connection->processNotifiedCookie(blocked,
                                      cb::engine_errc::success,
                                      std::chrono::steady_clock::now());
    frontEndThread->eventBase.loopOnce(EVLOOP_NONBLOCK);
    expectConnectionFreed(connection);
}

/**
 * The server shuts the connection down outside of its callback (e.g. its
 * port was removed, see reEvaluateParentPort()). signalIfIdle() doesn't run
 * the callback of a connection with a would-block (throttled) command, but
 * the connection is still in the throttled queue, so the tick runs its
 * callback, which closes it.
 */
TEST_F(ConnectionUnitTests, ShutdownWhileThrottledIsFreedByTick) {
    scheduler_info.resize(1);
    throttleCommand(*connection, connection->getFirstCookie());

    connection->shutdown();
    EXPECT_FALSE(connection->signalIfIdle());
    EXPECT_TRUE(isConnectionAlive(connection));
    frontEndThread->wakeThrottledConnections();
    frontEndThread->eventBase.loopOnce(EVLOOP_NONBLOCK);
    expectConnectionFreed(connection);
    EXPECT_TRUE(frontEndThread->getThrottledConnections().empty());
}

/**
 * A DCP connection's cookie is reserved by the engine's connection handler
 * until the handler is destroyed after the disconnect, so it is in
 * pending_close until then. A throttled DCP stream doesn't block a cookie,
 * so it doesn't stop it from being freed, but it should leave the queue
 * and record the throttled time when it closes.
 */
TEST_F(ConnectionUnitTests, DcpClosedWhileThrottledIsFreed) {
    scheduler_info.resize(1);
    auto& histogram =
            connection->getBucket()
                    .low_resolution_stats[connection->getThread().index]
                    .throttle_times;
    const auto samples = histogram.getValueCount();
    throttleDcp(*connection);
    auto& cookie = connection->getFirstCookie();
    cookie.reserve();

    connection->mockConnReset();
    EXPECT_EQ(Connection::State::pending_close, connection->getState());
    EXPECT_FALSE(connection->isThrottled());
    EXPECT_FALSE(connection->isDcpStreamThrottled());
    EXPECT_TRUE(frontEndThread->getThrottledConnections().empty());
    EXPECT_EQ(samples + 1, histogram.getValueCount());

    // The engine destroys the connection handler, which releases the cookie
    // (run the release, then the connection's callback)
    cookie.release();
    frontEndThread->eventBase.loopOnce(EVLOOP_NONBLOCK);
    frontEndThread->eventBase.loopOnce(EVLOOP_NONBLOCK);
    expectConnectionFreed(connection);
}

/**
 * MB-75177, MB-75246: a running connection whose peer stopped reading gets
 * no write-drain callback, and triggerCallback() waits for one, so only the
 * tick runs it (and its stuck send queue check). The mock bufferevent has no
 * socket, so queued bytes never drain, as with such a peer.
 *
 * Run the tick the provided number of times and return how many callbacks
 * it caused.
 */
std::size_t ConnectionUnitTests::countTickCallbacks(int ticks) {
    std::vector<Connection*> order;
    connection->recordCallbacks(order);
    for (int ii = 0; ii < ticks; ++ii) {
        frontEndThread->wakeStalledConnections();
        frontEndThread->eventBase.loopOnce(EVLOOP_NONBLOCK);
    }
    connection->detachBuffereventCallbacks();
    return order.size();
}

TEST_F(ConnectionUnitTests, MB75177_TickWakesDcpConnectionWithStalledQueue) {
    connection->setDcpConnHandler({}, {});
    connection->copyToOutputStream(std::string_view("hello"));
    // The first tick records the size, the second sees no progress
    EXPECT_EQ(1, countTickCallbacks(2));
}

TEST_F(ConnectionUnitTests, MB75246_TickWakesConnectionWithReadsDisabled) {
    using namespace cb::mcbp;
    // Connection::executeCommandsCallback records into this histogram
    scheduler_info.resize(1);

    // The send queue is over max_send_queue_size, so the callback disables
    // reads (MB-62722) and the client's further requests don't wake it
    auto& settings = Settings::instance();
    const auto oldMax = settings.getMaxSendQueueSize();
    settings.setMaxSendQueueSize(1);
    connection->copyToOutputStream(std::string_view("hello"));
    RequestBuilder builder({requestBuffer.data(), requestBuffer.size()});
    builder.setMagic(Magic::ClientRequest);
    builder.setOpcode(ClientOpcode::Noop);
    connection->addInput(builder.getFrame()->getFrame());

    connection->executeCommandsCallback();
    const auto state = connection->getState();
    const auto readEnabled = connection->isReadEnabled();
    // The callback recorded the size, so the first tick sees no progress
    const auto callbacks = countTickCallbacks(1);
    settings.setMaxSendQueueSize(oldMax);

    ASSERT_EQ(Connection::State::running, state);
    EXPECT_FALSE(readEnabled);
    EXPECT_EQ(1, callbacks);
}

TEST_F(ConnectionUnitTests, TickDoesNotWakeConnectionWithProgress) {
    // An empty send queue
    EXPECT_EQ(0, countTickCallbacks(2));

    // A send queue which changes size between ticks (the write-drain
    // callback runs the connection once it is empty)
    std::vector<Connection*> order;
    connection->recordCallbacks(order);
    for (int ii = 0; ii < 3; ++ii) {
        connection->copyToOutputStream(std::string_view("hello"));
        frontEndThread->wakeStalledConnections();
        frontEndThread->eventBase.loopOnce(EVLOOP_NONBLOCK);
    }
    connection->detachBuffereventCallbacks();
    EXPECT_TRUE(order.empty());
}

TEST_F(ConnectionUnitTests, MB75246_TickShutsDownConnectionWithStuckQueue) {
    // Connection::executeCommandsCallback records into this histogram
    scheduler_info.resize(1);
    connection->copyToOutputStream(std::string_view("hello"));

    frontEndThread->wakeStalledConnections();
    // As if the send queue made no progress for longer than the limit
    connection->rewindSendQueueProgress(std::chrono::seconds{361});
    frontEndThread->wakeStalledConnections();
    // Run the real callback, which shuts down and destroys the connection
    frontEndThread->eventBase.loopOnce(EVLOOP_NONBLOCK);

    EXPECT_THROW(frontEndThread->destroy_connection(*connection),
                 std::logic_error);
}

void ConnectionUnitTests::saslTaskSkippedAfterDisconnectTest(
        cb::mcbp::ClientOpcode opcode) {
    using namespace cb::mcbp;

    ExecutorPool::shutdown();
    ExecutorPool::create(ExecutorPool::Backend::Fake);
    auto& executor =
            dynamic_cast<SingleThreadedExecutorPool&>(*ExecutorPool::get());
    executor.registerTaskable(NoBucketTaskable::instance());

    const auto restorePool = folly::makeGuard([&executor] {
        executor.cancelAndClearAll();
        executor.unregisterTaskable(NoBucketTaskable::instance(), true);
        ExecutorPool::shutdown();
        ExecutorPool::create(ExecutorPool::Backend::Folly,
                             0,
                             ThreadPoolConfig::ThreadCount::Balanced,
                             ThreadPoolConfig::ThreadCount::Balanced,
                             ThreadPoolConfig::AuxIoThreadCount::Default,
                             ThreadPoolConfig::NonIoThreadCount::Default,
                             ThreadPoolConfig::QuickNonIoThreadCount::Default,
                             ThreadPoolConfig::SlowIoThreadCount::Default,
                             ThreadPoolConfig::IOThreadsPerCore::Default);
    });
    cookie_notification_histogram.resize(1);
    scheduler_info.resize(1);

    RequestBuilder builder({requestBuffer.data(), requestBuffer.size()});
    builder.setMagic(Magic::ClientRequest);
    builder.setOpcode(opcode);
    std::string taskName;
    if (opcode == ClientOpcode::SaslAuth) {
        taskName = "SASL Start";
        builder.setKey("PLAIN");
        builder.setValue(std::string_view{"\0user\0password", 14});
    } else {
        taskName = "SASL Step";
        connection->createSaslServerContext();
        ASSERT_EQ(cb::sasl::Error::CONTINUE,
                  connection->getSaslServerContext()
                          ->start("SCRAM-SHA512", {}, "n,,n=user,r=nonce")
                          .first);
        builder.setKey("SCRAM-SHA512");
        builder.setValue("c=biws,r=nonce,p=proof");
    }
    auto& cookie = connection->getFirstCookie();
    const auto now = std::chrono::steady_clock::now();
    cookie.initialize(
            now, now, *reinterpret_cast<const Header*>(builder.getFrame()));

    if (opcode == ClientOpcode::SaslAuth) {
        cookie.obtainContext<SaslStartCommandContext>(cookie).drive();
    } else {
        cookie.obtainContext<SaslStepCommandContext>(cookie).drive();
    }
    ASSERT_TRUE(cookie.isEwouldblock());

    // The client disconnects while the task waits in the queue
    connection->mockConnReset();
    ASSERT_EQ(Connection::State::pending_close, connection->getState());

    executor.runNextTask(TaskType::NonIO, taskName);
    for (const auto& span : cookie.getTracer().takeSpans()) {
        EXPECT_NE(cb::tracing::Code::Sasl, span.code)
                << "The task computed the password hash";
    }

    // Run the notification, then the connection's callback
    frontEndThread->eventBase.loopOnce(EVLOOP_NONBLOCK);
    frontEndThread->eventBase.loopOnce(EVLOOP_NONBLOCK);
    expectConnectionFreed(connection);
}

TEST_F(ConnectionUnitTests, SaslStartSkippedAfterDisconnect) {
    saslTaskSkippedAfterDisconnectTest(cb::mcbp::ClientOpcode::SaslAuth);
}

TEST_F(ConnectionUnitTests, SaslStepSkippedAfterDisconnect) {
    saslTaskSkippedAfterDisconnectTest(cb::mcbp::ClientOpcode::SaslStep);
}
