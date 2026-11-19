/*
 *     Copyright 2018-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */

#include "auth_provider.h"
#include "testapp.h"
#include "testapp_audit.h"
#include "testapp_client_test.h"

#include <auditd/couchbase_audit_events.h>
#include <mcbp/codec/frameinfo.h>
#include <mcbp/protocol/framebuilder.h>
#include <platform/dirutils.h>
#include <memory>

class TestappAuthProvider : public AuthProvider {
protected:
    std::pair<cb::sasl::Error, nlohmann::json> validatePassword(
            const std::string& username, const std::string& password) override {
        if (username != "osbourne") {
            if (username == "undefined") {
                return std::make_pair<cb::sasl::Error, nlohmann::json>(
                        cb::sasl::Error::NO_RBAC_PROFILE, {});
            }
            return std::make_pair<cb::sasl::Error, nlohmann::json>(
                    cb::sasl::Error::NO_USER, {});
        }

        if (password != "password") {
            return std::make_pair<cb::sasl::Error, nlohmann::json>(
                    cb::sasl::Error::PASSWORD_ERROR, {});
        }

        auto ret = nlohmann::json::parse(
                R"({"osbourne" : {
  "domain" : "external",
  "buckets": {
    "default": ["Read","SimpleStats","Insert","Delete","Upsert"]
  },
  "privileges": []
}})");

        return std::make_pair<cb::sasl::Error, nlohmann::json>(
                cb::sasl::Error::OK, std::move(ret));
    }

    std::pair<cb::sasl::Error, nlohmann::json> getUserEntry(
            const std::string& username) override {
        if (username == "satchel") {
            auto ret = nlohmann::json::parse(
                    R"({"satchel" : {
  "domain" : "external",
  "buckets": {
    "default": ["Read","Insert","Delete","Upsert"]
  },
  "privileges": []
}})");

            return std::make_pair<cb::sasl::Error, nlohmann::json>(
                    cb::sasl::Error::OK, std::move(ret));
        }

        return std::make_pair<cb::sasl::Error, nlohmann::json>(
                cb::sasl::Error::NO_RBAC_PROFILE, {});
    }
};

class ExternalAuthTest : public TestappClientTest {
protected:
    void SetUp() override {
        TestappTest::SetUp();
        memcached_cfg["external_auth_service"] = true;
        memcached_cfg["active_external_users_push_interval"] = "100 ms";
        reconfigure();

        auto& conn = getConnection();
        provider = conn.clone();
        // Register as RBAC provider
        provider->authenticate("@admin");
        provider->setDatatypeJson(true);
        provider->setDuplexSupport(true);
        const auto response = provider->execute(BinprotAuthProviderCommand{});
        ASSERT_TRUE(response.isSuccess());
    }

    void TearDown() override {
        provider.reset();
        memcached_cfg["external_auth_service"] = false;
        memcached_cfg["active_external_users_push_interval"] = "30 m";
        reconfigure();
        TestappTest::TearDown();
    }

    void stepAuthProvider(std::optional<std::chrono::microseconds> delay = {}) {
        Frame frame;
        do {
            provider->recvFrame(frame);
        } while (frame.getRequest()->getServerOpcode() ==
                 cb::mcbp::ServerOpcode::ActiveExternalUsers);
        // Perform the authentication

        TestappAuthProvider authProvider;
        const auto result = authProvider.process(*frame.getRequest());

        // Sleep after receiving the request but before sending the response
        if (delay && delay.value().count() != 0) {
            std::this_thread::sleep_for(*delay);
        }

        const auto opaque = frame.getRequest()->getOpaque();
        const auto opcode = frame.getRequest()->getServerOpcode();
        frame.reset();
        frame.payload.resize(sizeof(cb::mcbp::Response) + result.second.size());

        using namespace cb::mcbp;
        ResponseBuilder builder({frame.payload.data(), frame.payload.size()});
        builder.setMagic(Magic::ServerResponse);
        builder.setDatatype(cb::mcbp::Datatype::JSON);
        builder.setOpcode(opcode);
        builder.setOpaque(opaque);
        builder.setValue(
                {reinterpret_cast<const uint8_t*>(result.second.data()),
                 result.second.size()});
        builder.setStatus(result.first);
        provider->sendFrame(frame);
    }

    std::unique_ptr<MemcachedConnection> loginOsbourne() {
        auto ret = getConnection().clone();

        const BinprotSaslAuthCommand saslAuthCommand{
                "PLAIN", {"\0osbourne\0password", 18}};
        ret->sendCommand(saslAuthCommand);

        stepAuthProvider();

        // Now read out the response from the client
        BinprotResponse response;
        ret->recvResponse(response);
        if (!response.isSuccess()) {
            return {};
        }

        return ret;
    }

    /**
     * The authentication provider should push the list of active users
     * every 20ms, so we should be able to pick the list up pretty fast.
     *
     * @param content what we want the content of the users list to be
     */
    void waitForUserList(const std::string& content) {
        while (true) {
            Frame frame;
            provider->recvFrame(frame);

            auto& request = *frame.getRequest();
            ASSERT_EQ(cb::mcbp::Magic::ServerRequest, request.getMagic());
            ASSERT_EQ(cb::mcbp::ServerOpcode::ActiveExternalUsers,
                      request.getServerOpcode());
            auto value = request.getValue();
            std::string users(reinterpret_cast<const char*>(value.data()),
                              value.size());
            if (users == content) {
                return;
            }
        }
    }

    std::unique_ptr<MemcachedConnection> provider;
};

class ExternalAuthSingleThreadTest : public ExternalAuthTest {
public:
    static void SetUpTestCase() {
        auto cfg = generate_config();
        cfg["threads"] = 1;
        cfg["external_auth_slow_duration"] = "100 ms";
        doSetUpTestCaseWithConfiguration(cfg);
    }
};

INSTANTIATE_TEST_SUITE_P(TransportProtocols,
                         ExternalAuthSingleThreadTest,
                         ::testing::Values(TransportProtocols::McbpPlain),
                         ::testing::PrintToStringParamName());

INSTANTIATE_TEST_SUITE_P(TransportProtocols,
                         ExternalAuthTest,
                         ::testing::Values(TransportProtocols::McbpPlain),
                         ::testing::PrintToStringParamName());

TEST_P(ExternalAuthTest, TestAllMechsOffered) {
    auto& conn = getConnection();
    auto rsp = conn.execute(
            BinprotGenericCommand{cb::mcbp::ClientOpcode::SaslListMechs});
    EXPECT_EQ("SCRAM-SHA512 SCRAM-SHA256 SCRAM-SHA1 PLAIN", rsp.getDataView());
}

TEST_P(ExternalAuthTest, TestExternalAuthWithNoExternalProvider) {
    // Drop the provider
    provider.reset();
    try {
        auto& conn = getConnection();
        conn.authenticate("osbourne", "password", "PLAIN");
        FAIL() << "Should not be able to authenticate with external user "
                  "without external auth service";
    } catch (ConnectionError& error) {
        EXPECT_TRUE(error.isTemporaryFailure());
        EXPECT_EQ("External auth service is down", error.getErrorContext());
    }
}

TEST_P(ExternalAuthTest, TestExternalAuthSuccessful) {
    const BinprotSaslAuthCommand saslAuthCommand{"PLAIN",
                                                 {"\0osbourne\0password", 18}};
    for (int ii = 0; ii < 10; ++ii) {
        auto& conn = getConnection();

        conn.sendCommand(saslAuthCommand);

        stepAuthProvider();

        // Now read out the response from the client
        BinprotResponse response;
        conn.recvResponse(response);
        EXPECT_TRUE(response.isSuccess());
    }
}

TEST_P(ExternalAuthTest, TestExternalAuthUnknownUser) {
    const BinprotSaslAuthCommand saslAuthCommand{"PLAIN",
                                                 {"\0foo\0password", 13}};
    for (int ii = 0; ii < 10; ++ii) {
        auto& conn = getConnection();

        conn.sendCommand(saslAuthCommand);

        stepAuthProvider();

        // Now read out the response from the client
        BinprotResponse response;
        conn.recvResponse(response);
        EXPECT_FALSE(response.isSuccess());
        EXPECT_EQ(cb::mcbp::Status::AuthError, response.getStatus());
    }
}

TEST_P(ExternalAuthTest, TestExternalAuthIncorrectPasword) {
    const BinprotSaslAuthCommand saslAuthCommand{"PLAIN",
                                                 {"\0osbourne\0bubba", 15}};
    for (int ii = 0; ii < 10; ++ii) {
        auto& conn = getConnection();

        conn.sendCommand(saslAuthCommand);

        stepAuthProvider();

        // Now read out the response from the client
        BinprotResponse response;
        conn.recvResponse(response);
        EXPECT_FALSE(response.isSuccess());
        EXPECT_EQ(cb::mcbp::Status::AuthError, response.getStatus());
    }
}

TEST_P(ExternalAuthTest, TestExternalAuthNoRbacUser) {
    const BinprotSaslAuthCommand saslAuthCommand{"PLAIN",
                                                 {"\0undefined\0bubba", 16}};
    for (int ii = 0; ii < 10; ++ii) {
        auto& conn = getConnection();

        conn.sendCommand(saslAuthCommand);

        stepAuthProvider();

        // Now read out the response from the client
        BinprotResponse response;
        conn.recvResponse(response);
        EXPECT_FALSE(response.isSuccess());
        EXPECT_EQ(cb::mcbp::Status::AuthError, response.getStatus());
    }
}

TEST_P(ExternalAuthTest, TestExternalAuthServiceDying) {
    const BinprotSaslAuthCommand saslAuthCommand{"PLAIN",
                                                 {"\0undefined\0bubba", 16}};
    auto& conn = getConnection();

    conn.sendCommand(saslAuthCommand);

    // kill the connection
    provider.reset();

    // Now read out the response from the client
    BinprotResponse response;
    conn.recvResponse(response);
    EXPECT_FALSE(response.isSuccess());
    EXPECT_EQ(cb::mcbp::Status::Etmpfail, response.getStatus());
}

TEST_P(ExternalAuthTest, TestReloadRbacDbDontNukeExternalUsers) {
    auto auth = [this]() {
        auto& conn = getConnection();

        const BinprotSaslAuthCommand saslAuthCommand{
                "PLAIN", {"\0osbourne\0password", 18}};
        conn.sendCommand(saslAuthCommand);

        stepAuthProvider();

        // Now read out the response from the client
        BinprotResponse response;
        conn.recvResponse(response);
        EXPECT_TRUE(response.isSuccess()) << "Failed to authenticate";
    };

    // Do one authentication so that we know that the user is there
    auth();

    // Now lets's reload the RBAC database
    auto response = adminConnection->execute(BinprotRbacRefreshCommand{});
    EXPECT_TRUE(response.isSuccess()) << "Failed to refresh DB";

    // Verify that the user is still there...
    auth();
}

TEST_P(ExternalAuthTest, GetActiveUsers) {
    // Log in a few "local" users
    auto& conn = getConnection();
    auto clone1 = conn.clone();
    auto clone2 = conn.clone();
    auto clone3 = conn.clone();
    auto clone4 = conn.clone();

    clone1->authenticate("smith");
    clone2->authenticate("smith");
    clone3->authenticate("jones");
    clone4->authenticate("@admin");

    // Log in 2 external ones
    auto osbourne1 = loginOsbourne();
    EXPECT_TRUE(osbourne1);

    auto osbourne2 = loginOsbourne();
    EXPECT_TRUE(osbourne2);

    waitForUserList(R"(["osbourne"])");

    // Log out one of the external users
    osbourne1.reset();

    waitForUserList(R"(["osbourne"])");

    // Log out the second external user
    osbourne2.reset();

    waitForUserList(R"([])");
}

TEST_P(ExternalAuthTest, TestImpersonateExternalUser) {
    using cb::mcbp::request::ImpersonateUserFrameInfo;
    auto connection = adminConnection->clone();
    connection->authenticate("almighty");
    connection->executeInBucket(bucketName, [this](auto& c) {
        BinprotGenericCommand cmd(cb::mcbp::ClientOpcode::Noop);
        cmd.addFrameInfo(ImpersonateUserFrameInfo{"^satchel"});
        c.sendCommand(cmd);

        // Step the auth provider as we're expecting it to fetch the rbac
        // profile for satchel
        stepAuthProvider();

        BinprotResponse rsp;
        c.recvResponse(rsp);

        // The next time we call the op it should hit it in the cache..
        c.execute(cmd);

        // Now that we have the entry in cache, verify that we can
        // add privileges as part of impersonate
        BinprotGenericCommand stat(cb::mcbp::ClientOpcode::Stat);
        stat.addFrameInfo(ImpersonateUserFrameInfo{"^satchel"});
        rsp = c.execute(stat);
        EXPECT_EQ(cb::mcbp::Status::Eaccess, rsp.getStatus());
        stat.addFrameInfo(
                cb::mcbp::request::ImpersonateUserExtraPrivilegeFrameInfo{
                        "SimpleStats"});
        rsp = c.execute(stat);
        EXPECT_TRUE(rsp.isSuccess())
                << rsp.getStatus() << " " << rsp.getDataView();

        // A stat call would return multiple packets. We need to drain
        // all of them to avoid getting "out of sync" with later use of the
        // client
        while (!rsp.getKey().empty() || !rsp.getDataView().empty()) {
            c.recvResponse(rsp);
        }
    });
}

/**
 * Verify that the payload in the auth error include if LDAP is configured
 * or not. The payload should look like:
 *  {
 *      "error": {
 *         "ref": "4d58151c-b452-45c8-1d63-ff69a5dd7f44",
 *         "context" : "Authentication failed. This could be due ...."
 *      }
 *  }
 */
TEST_P(ExternalAuthTest, TestErrorIncludeLdapInfo) {
    auto& conn = getConnection();
    try {
        conn.authenticate("foo", "bar", "SCRAM-SHA512");
        FAIL() << "scram should not work";
    } catch (const ConnectionError& e) {
        const auto json = e.getErrorJsonContext();
        ASSERT_TRUE(json.contains("error") && json["error"].contains("context"))
                << json.dump(2);
        auto message = json["error"]["context"].get<std::string>();
        const std::string blueprint =
                "Authentication failed. This could be due to invalid "
                "credentials or if the user is an external user the "
                "external authentication service may not support the "
                "selected authentication mechanism.";
        EXPECT_EQ(blueprint, message);
    }
}

TEST_P(ExternalAuthTest, TestExternalAuthAudit) {
    auto logdir = mcd_env->getAuditLogDir();
    cb::io::remove_with_retry(logdir);
    std::filesystem::create_directories(logdir);

    auto& json = mcd_env->getAuditConfig();
    json["auditd_enabled"] = true;
    json["event_states"]
        [std::to_string(MEMCACHED_AUDIT_AUTHENTICATION_FAILED)] = "enabled";
    AuditTest::reconfigureAudit();

    auto& conn = getConnection();

    BinprotSaslAuthCommand saslAuthCommand{
            "PLAIN", {"\0TestExternalAuthAudit\0password", 31}};
    conn.sendCommand(saslAuthCommand);

    stepAuthProvider();

    // Now read out the response from the client
    BinprotResponse response;
    conn.recvResponse(response);
    EXPECT_FALSE(response.isSuccess());
    EXPECT_EQ(cb::mcbp::Status::AuthError, response.getStatus());

    // Audit is async.. so we need to wait for the audit to appear..
    bool found = false;
    AuditTest::iterate([&found](const nlohmann::json& entry) -> bool {
        if (entry.value("id", 0) == MEMCACHED_AUDIT_AUTHENTICATION_FAILED) {
            EXPECT_EQ("external",
                      entry["real_userid"]["domain"].get<std::string>());
            EXPECT_EQ("TestExternalAuthAudit",
                      entry["real_userid"]["user"].get<std::string>());
            found = true;
            return true;
        }
        return false;
    });

    EXPECT_TRUE(found) << "Timed out waiting for log entry to appear";
    found = false;
    json["auditd_enabled"] = false;
    AuditTest::reconfigureAudit();
}

TEST_P(ExternalAuthSingleThreadTest, TestCountersForExternalAuthentication) {
    auto conn = getConnection().clone();
    auto& adminConnection = getAdminConnection();
    adminConnection.selectBucket(bucketName);

    // Initialise local counters from stats
    auto authRequestsSent =
            getStat<size_t>(adminConnection, "", "auth_external_sent");
    auto authRequestsRecieved =
            getStat<size_t>(adminConnection, "", "auth_external_sent");

    const BinprotSaslAuthCommand saslAuthCommand{"PLAIN",
                                                 {"\0osbourne\0password", 18}};
    for (int ii = 0; ii < 10; ++ii) {
        conn->sendCommand(saslAuthCommand);
        ++authRequestsSent;

        waitForStatToBe(
                adminConnection, "", "auth_external_sent", authRequestsSent);

        stepAuthProvider();

        // Now read out the response from the client
        BinprotResponse response;
        conn->recvResponse(response);
        ++authRequestsRecieved;

        EXPECT_TRUE(response.isSuccess());

        // Check if the correct stat has been updated
        EXPECT_EQ(
                authRequestsRecieved,
                getStat<size_t>(adminConnection, "", "auth_external_received"));
    }
}

TEST_P(ExternalAuthSingleThreadTest, TestSlowResponseFromAuthProvider) {
    auto& conn = getConnection();
    const BinprotSaslAuthCommand saslAuthCommand{"PLAIN",
                                                 {"\0osbourne\0password", 18}};
    conn.sendCommand(saslAuthCommand);

    // Delay 101ms to force slow response
    stepAuthProvider(std::chrono::milliseconds(101));

    // Now read out the response from the client
    BinprotResponse response;
    conn.recvResponse(response);

    EXPECT_TRUE(response.isSuccess());

    // Check for slow operation log message
    bool found = false;
    const auto timeout =
            std::chrono::steady_clock::now() + std::chrono::seconds{30};
    while (!found && std::chrono::steady_clock::now() < timeout) {
        mcd_env->iterateLogLines([&found](auto line) {
            if (line.find("Slow external user authentication") !=
                std::string::npos) {
                found = true;
                return false;
            }
            return true;
        });
        // Logging is async so back off and wait a short while
        if (!found) {
            std::this_thread::sleep_for(std::chrono::milliseconds{50});
        }
    }
    EXPECT_TRUE(found) << "Log message not found";
}

TEST_P(ExternalAuthSingleThreadTest, TestTimeOutRequestToAuthProvider) {
    // Test specific configuration
    memcached_cfg["external_auth_request_timeout"] = "100 ms";
    reconfigure();

    auto& conn = getConnection();
    const BinprotSaslAuthCommand saslAuthCommand{"PLAIN",
                                                 {"\0osbourne\0password", 18}};
    conn.sendCommand(saslAuthCommand);

    // Delay 101ms (timeout) + 20ms (max ExternalAuthManagerThread::run() will
    // sleep), due to potential race and intimittent failure increase to 130ms
    stepAuthProvider(std::chrono::milliseconds(130));

    // Now read out the response from the client
    BinprotResponse response;
    conn.recvResponse(response);

    // response will fail due to timeout
    EXPECT_FALSE(response.isSuccess());

    // Check for timeout request log message
    bool found = false;
    const auto timeout =
            std::chrono::steady_clock::now() + std::chrono::seconds{30};
    while (!found && std::chrono::steady_clock::now() < timeout) {
        mcd_env->iterateLogLines([&found](auto line) {
            if (line.find("Request timed out, external authentication manager "
                          "did not respond") != std::string::npos) {
                found = true;
                return false;
            }
            return true;
        });
        // Logging is async so back off and wait a short while
        if (!found) {
            std::this_thread::sleep_for(std::chrono::milliseconds{50});
        }
    }
    EXPECT_TRUE(found) << "Log message not found";
}

TEST_P(ExternalAuthSingleThreadTest, TestExposedExternalAuthTimings) {
    auto conn = getConnection().clone();
    auto& adminConnection = getAdminConnection();
    adminConnection.selectBucket(bucketName);

    auto getNumDurations = [&adminConnection](std::string_view key) -> int {
        try {
            auto hist = getStat<nlohmann::json>(
                    adminConnection, "external-auth-timings", key);
            return hist["total"];
        } catch (const nlohmann::json::type_error&) {
            // Histogram is undefined
            return 0;
        }
    };

    // Initialise local counters from stats
    int numAuthenticationDurations =
            getNumDurations("auth-external-authentication-durations");
    const int numAuthorizationDurations =
            getNumDurations("auth-external-authorization-durations");

    const BinprotSaslAuthCommand saslAuthCommand{"PLAIN",
                                                 {"\0osbourne\0password", 18}};
    for (int ii = 0; ii < 10; ++ii) {
        conn->sendCommand(saslAuthCommand);

        stepAuthProvider();
        numAuthenticationDurations++;

        // Now read out the response from the client
        BinprotResponse response;
        conn->recvResponse(response);
        EXPECT_TRUE(response.isSuccess());

        // SASL authentication is timed in the authentication histogram,
        // and must not be counted as an authorization request
        EXPECT_EQ(numAuthenticationDurations,
                  getNumDurations("auth-external-authentication-durations"));
        EXPECT_EQ(numAuthorizationDurations,
                  getNumDurations("auth-external-authorization-durations"));
    }
}

/// MB-63934: cbstats.py can only parse the legacy flat histogram format, so
/// external-auth-timings must honour the cbstats agent name like other
/// histogram stats rather than always returning JSON.
TEST_P(ExternalAuthSingleThreadTest, TestExternalAuthTimingsCbstatsFormat) {
    auto conn = getConnection().clone();
    conn->sendCommand(
            BinprotSaslAuthCommand{"PLAIN", {"\0osbourne\0password", 18}});
    stepAuthProvider();
    BinprotResponse response;
    conn->recvResponse(response);
    ASSERT_TRUE(response.isSuccess());

    auto cbstatsConn = getConnection().clone();
    cbstatsConn->setAgentName("cbstats 1.0");
    cbstatsConn->setFeature(cb::mcbp::Feature::XERROR, true);
    cbstatsConn->authenticate("@admin");
    cbstatsConn->selectBucket(bucketName);

    const auto stats = cbstatsConn->stats("external-auth-timings");
    const std::string prefix = "auth-external-authentication-durations_";
    // A cbstats client gets the legacy flat format (<key>_mean,
    // <key>_<low>,<high>, ...) rather than the single <key> holding the JSON
    // histogram which other clients receive.
    EXPECT_FALSE(stats.contains("auth-external-authentication-durations"));
    EXPECT_TRUE(stats.contains(prefix + "mean")) << stats.dump();

    bool foundBucket = false;
    for (const auto& [key, value] : stats.items()) {
        EXPECT_FALSE(value.is_object()) << key << ": " << value.dump();
        if (key.starts_with(prefix) && key.find(',') != std::string::npos) {
            foundBucket = true;
        }
    }
    EXPECT_TRUE(foundBucket) << stats.dump();
}

/** Identical requests in flight share a single request to the provider */
TEST_P(ExternalAuthTest, DeduplicateIdenticalRequests) {
    auto admin = getConnection().clone();
    admin->authenticate("@admin");
    auto& adminConnection = *admin;
    const auto sent =
            getStat<size_t>(adminConnection, "", "auth_external_sent");
    const auto deduplicated =
            getStat<size_t>(adminConnection, "", "auth_external_deduplicated");

    const BinprotSaslAuthCommand saslAuthCommand{"PLAIN",
                                                 {"\0osbourne\0password", 18}};
    std::vector<std::unique_ptr<MemcachedConnection>> connections;
    for (int ii = 0; ii < 5; ++ii) {
        connections.emplace_back(getConnection().clone());
        connections.back()->sendCommand(saslAuthCommand);
    }

    // One of the requests is sent to the provider, and the rest wait
    // for its response
    waitForStatToBe(adminConnection,
                    "",
                    "auth_external_deduplicated",
                    deduplicated + 4);
    EXPECT_EQ(sent + 1,
              getStat<size_t>(adminConnection, "", "auth_external_sent"));

    stepAuthProvider();
    for (auto& connection : connections) {
        BinprotResponse response;
        connection->recvResponse(response);
        EXPECT_TRUE(response.isSuccess()) << response.getStatus();
    }
}

/** Requests with different credentials must not be deduplicated */
TEST_P(ExternalAuthTest, DontDeduplicateDifferentPasswords) {
    auto admin = getConnection().clone();
    admin->authenticate("@admin");
    auto& adminConnection = *admin;
    const auto sent =
            getStat<size_t>(adminConnection, "", "auth_external_sent");
    const auto deduplicated =
            getStat<size_t>(adminConnection, "", "auth_external_deduplicated");

    auto good = getConnection().clone();
    good->sendCommand(
            BinprotSaslAuthCommand{"PLAIN", {"\0osbourne\0password", 18}});
    auto bad = getConnection().clone();
    bad->sendCommand(
            BinprotSaslAuthCommand{"PLAIN", {"\0osbourne\0passw0rd", 18}});

    waitForStatToBe(adminConnection, "", "auth_external_sent", sent + 2);
    stepAuthProvider();
    stepAuthProvider();

    BinprotResponse response;
    good->recvResponse(response);
    EXPECT_TRUE(response.isSuccess()) << response.getStatus();
    bad->recvResponse(response);
    EXPECT_EQ(cb::mcbp::Status::AuthError, response.getStatus());

    EXPECT_EQ(
            deduplicated,
            getStat<size_t>(adminConnection, "", "auth_external_deduplicated"));
}

/**
 * Requests waiting for an identical request get the same error when it
 * times out, and the next identical request is sent to the provider
 */
TEST_P(ExternalAuthTest, DeduplicatedRequestsTimeOut) {
    memcached_cfg["external_auth_request_timeout"] = "500 ms";
    reconfigure();

    auto admin = getConnection().clone();
    admin->authenticate("@admin");
    auto& adminConnection = *admin;
    const auto sent =
            getStat<size_t>(adminConnection, "", "auth_external_sent");
    const auto deduplicated =
            getStat<size_t>(adminConnection, "", "auth_external_deduplicated");

    const BinprotSaslAuthCommand saslAuthCommand{"PLAIN",
                                                 {"\0osbourne\0password", 18}};
    std::vector<std::unique_ptr<MemcachedConnection>> connections;
    for (int ii = 0; ii < 3; ++ii) {
        connections.emplace_back(getConnection().clone());
        connections.back()->sendCommand(saslAuthCommand);
    }
    waitForStatToBe(adminConnection,
                    "",
                    "auth_external_deduplicated",
                    deduplicated + 2);

    // Don't respond; all of the requests time out
    for (auto& connection : connections) {
        BinprotResponse response;
        connection->recvResponse(response);
        EXPECT_FALSE(response.isSuccess()) << response.getStatus();
    }

    memcached_cfg["external_auth_request_timeout"] = "30 s";
    reconfigure();

    // The timed out request no longer accepts followers
    auto conn = getConnection().clone();
    conn->sendCommand(saslAuthCommand);
    waitForStatToBe(adminConnection, "", "auth_external_sent", sent + 2);

    // The first step responds to the timed out request (and is ignored)
    stepAuthProvider();
    stepAuthProvider();
    BinprotResponse response;
    conn->recvResponse(response);
    EXPECT_TRUE(response.isSuccess()) << response.getStatus();
}

/**
 * Requests waiting for an identical request fail if the provider the
 * request was sent to goes away
 */
TEST_P(ExternalAuthTest, DeduplicatedRequestsProviderGone) {
    auto admin = getConnection().clone();
    admin->authenticate("@admin");
    auto& adminConnection = *admin;
    const auto deduplicated =
            getStat<size_t>(adminConnection, "", "auth_external_deduplicated");

    const BinprotSaslAuthCommand saslAuthCommand{"PLAIN",
                                                 {"\0osbourne\0password", 18}};
    std::vector<std::unique_ptr<MemcachedConnection>> connections;
    for (int ii = 0; ii < 3; ++ii) {
        connections.emplace_back(getConnection().clone());
        connections.back()->sendCommand(saslAuthCommand);
    }
    waitForStatToBe(adminConnection,
                    "",
                    "auth_external_deduplicated",
                    deduplicated + 2);

    provider.reset();
    for (auto& connection : connections) {
        BinprotResponse response;
        connection->recvResponse(response);
        EXPECT_FALSE(response.isSuccess()) << response.getStatus();
    }
}

/**
 * Verify the stats for the requests in flight and the requests waiting
 * for a free slot once the limit of requests in flight is reached
 */
TEST_P(ExternalAuthTest, StatsWhenLimitReached) {
    // The limit of requests in flight (maxPendingRequests)
    constexpr size_t limit = 100;
    auto admin = getConnection().clone();
    admin->authenticate("@admin");
    auto& adminConnection = *admin;
    const auto limitReached =
            getStat<size_t>(adminConnection, "", "auth_external_limit_reached");

    // Use unique users so that no requests are deduplicated
    std::vector<std::unique_ptr<MemcachedConnection>> connections;
    for (size_t ii = 0; ii < limit + 1; ++ii) {
        const auto user = fmt::format("user-{}", ii);
        std::string challenge;
        challenge.push_back('\0');
        challenge.append(user);
        challenge.push_back('\0');
        challenge.append("password");
        connections.emplace_back(getConnection().clone());
        connections.back()->sendCommand(
                BinprotSaslAuthCommand{"PLAIN", challenge});
    }

    waitForStatToBe(adminConnection, "", "auth_external_pending", limit);
    waitForStatToBe(adminConnection, "", "auth_external_queued", size_t{1});
    waitForStatToBe(adminConnection,
                    "",
                    "auth_external_limit_reached",
                    limitReached + 1);

    for (size_t ii = 0; ii < limit + 1; ++ii) {
        stepAuthProvider();
    }
    for (auto& connection : connections) {
        BinprotResponse response;
        connection->recvResponse(response);
        EXPECT_EQ(cb::mcbp::Status::AuthError, response.getStatus());
    }

    waitForStatToBe(adminConnection, "", "auth_external_pending", size_t{0});
    EXPECT_EQ(0, getStat<size_t>(adminConnection, "", "auth_external_queued"));
    EXPECT_EQ(limitReached + 1,
              getStat<size_t>(
                      adminConnection, "", "auth_external_limit_reached"));
}

/**
 * A single user may only occupy a limited number of the slots for
 * requests in flight, and requests held back for the user don't block
 * the requests for other users
 */
TEST_P(ExternalAuthTest, LimitRequestsPerUser) {
    // The limit of requests in flight per user (maxPendingRequestsPerUser)
    constexpr size_t limit = 10;
    auto admin = getConnection().clone();
    admin->authenticate("@admin");
    auto& adminConnection = *admin;
    const auto sent =
            getStat<size_t>(adminConnection, "", "auth_external_sent");
    const auto deferred = getStat<size_t>(
            adminConnection, "", "auth_external_fairness_deferred");

    // Use unique passwords so that no requests are deduplicated
    std::vector<std::unique_ptr<MemcachedConnection>> connections;
    for (size_t ii = 0; ii < limit + 1; ++ii) {
        std::string challenge;
        challenge.push_back('\0');
        challenge.append("osbourne");
        challenge.push_back('\0');
        challenge.append(fmt::format("password-{}", ii));
        connections.emplace_back(getConnection().clone());
        connections.back()->sendCommand(
                BinprotSaslAuthCommand{"PLAIN", challenge});
    }

    waitForStatToBe(adminConnection,
                    "",
                    "auth_external_fairness_deferred",
                    deferred + 1);
    waitForStatToBe(adminConnection, "", "auth_external_sent", sent + limit);
    waitForStatToBe(adminConnection, "", "auth_external_queued", size_t{1});

    // Requests for other users are still sent
    auto other = getConnection().clone();
    other->sendCommand(
            BinprotSaslAuthCommand{"PLAIN", {"\0satchel\0password", 17}});
    waitForStatToBe(
            adminConnection, "", "auth_external_sent", sent + limit + 1);
    waitForStatToBe(adminConnection, "", "auth_external_queued", size_t{1});

    // Once a response is received the request held back is sent
    for (size_t ii = 0; ii < limit + 2; ++ii) {
        stepAuthProvider();
    }
    for (auto& connection : connections) {
        BinprotResponse response;
        connection->recvResponse(response);
        EXPECT_EQ(cb::mcbp::Status::AuthError, response.getStatus());
    }
    BinprotResponse response;
    other->recvResponse(response);
    EXPECT_EQ(cb::mcbp::Status::AuthError, response.getStatus());

    waitForStatToBe(adminConnection, "", "auth_external_pending", size_t{0});
    EXPECT_EQ(0, getStat<size_t>(adminConnection, "", "auth_external_queued"));
    EXPECT_EQ(sent + limit + 2,
              getStat<size_t>(adminConnection, "", "auth_external_sent"));
}

/**
 * Send a PLAIN authentication for osbourne with a unique password (so
 * that it isn't deduplicated) on a new connection
 */
static std::unique_ptr<MemcachedConnection> sendUniqueOsbourneLogin(
        MemcachedConnection& connection, size_t id) {
    std::string challenge;
    challenge.push_back('\0');
    challenge.append("osbourne");
    challenge.push_back('\0');
    challenge.append(fmt::format("password-{}", id));
    auto ret = connection.clone();
    ret->sendCommand(BinprotSaslAuthCommand{"PLAIN", challenge});
    return ret;
}

/**
 * A request held back for a user at the limit times out based on the
 * time it was queued, even if the requests in flight don't time out
 */
TEST_P(ExternalAuthTest, DeferredRequestTimesOut) {
    // The limit of requests in flight per user (maxPendingRequestsPerUser)
    constexpr size_t limit = 10;
    auto admin = getConnection().clone();
    admin->authenticate("@admin");
    auto& adminConnection = *admin;
    const auto sent =
            getStat<size_t>(adminConnection, "", "auth_external_sent");
    const auto deferred = getStat<size_t>(
            adminConnection, "", "auth_external_fairness_deferred");

    std::vector<std::unique_ptr<MemcachedConnection>> connections;
    for (size_t ii = 0; ii < limit; ++ii) {
        connections.emplace_back(sendUniqueOsbourneLogin(getConnection(), ii));
    }
    waitForStatToBe(adminConnection, "", "auth_external_sent", sent + limit);

    // The requests in flight keep the timeout they were sent with
    memcached_cfg["external_auth_request_timeout"] = "500 ms";
    reconfigure();

    auto held = sendUniqueOsbourneLogin(getConnection(), limit);
    waitForStatToBe(adminConnection,
                    "",
                    "auth_external_fairness_deferred",
                    deferred + 1);
    BinprotResponse response;
    held->recvResponse(response);
    EXPECT_FALSE(response.isSuccess()) << response.getStatus();
    EXPECT_EQ(sent + limit,
              getStat<size_t>(adminConnection, "", "auth_external_sent"));
    EXPECT_EQ(0, getStat<size_t>(adminConnection, "", "auth_external_queued"));

    memcached_cfg["external_auth_request_timeout"] = "30 s";
    reconfigure();

    for (size_t ii = 0; ii < limit; ++ii) {
        stepAuthProvider();
    }
    for (auto& connection : connections) {
        connection->recvResponse(response);
        EXPECT_EQ(cb::mcbp::Status::AuthError, response.getStatus());
    }
}

/**
 * Requests held back for a user at the limit fail if the provider goes
 * away, even if there are more of them than requests in flight
 */
TEST_P(ExternalAuthTest, DeferredRequestsProviderGone) {
    // The limit of requests in flight per user (maxPendingRequestsPerUser)
    constexpr size_t limit = 10;
    constexpr size_t held = 15;
    auto admin = getConnection().clone();
    admin->authenticate("@admin");
    auto& adminConnection = *admin;
    const auto deferred = getStat<size_t>(
            adminConnection, "", "auth_external_fairness_deferred");

    std::vector<std::unique_ptr<MemcachedConnection>> connections;
    for (size_t ii = 0; ii < limit + held; ++ii) {
        connections.emplace_back(sendUniqueOsbourneLogin(getConnection(), ii));
    }
    waitForStatToBe(adminConnection,
                    "",
                    "auth_external_fairness_deferred",
                    deferred + held);

    provider.reset();
    for (auto& connection : connections) {
        BinprotResponse response;
        connection->recvResponse(response);
        EXPECT_FALSE(response.isSuccess()) << response.getStatus();
    }
    waitForStatToBe(adminConnection, "", "auth_external_queued", size_t{0});
}

/**
 * A request identical to a request in flight is attached to it even if it
 * is queued behind requests waiting for a free slot (once the limit of
 * requests in flight is reached), instead of waiting for a slot of its own
 * (by which time the request it matched may have completed)
 */
TEST_P(ExternalAuthTest, DeduplicateQueuedRequestsWhenLimitReached) {
    // The limit of requests in flight (maxPendingRequests)
    constexpr size_t limit = 100;
    auto admin = getConnection().clone();
    admin->authenticate("@admin");
    auto& adminConnection = *admin;
    const auto sent =
            getStat<size_t>(adminConnection, "", "auth_external_sent");
    const auto deduplicated =
            getStat<size_t>(adminConnection, "", "auth_external_deduplicated");

    const BinprotSaslAuthCommand osbourne{"PLAIN",
                                          {"\0osbourne\0password", 18}};
    auto createUniqueRequest = [](size_t index) {
        const auto user = fmt::format("user-{}", index);
        std::string challenge;
        challenge.push_back('\0');
        challenge.append(user);
        challenge.push_back('\0');
        challenge.append("password");
        return BinprotSaslAuthCommand{"PLAIN", challenge};
    };

    // Fill all of the slots, with the first one used by osbourne
    std::vector<std::unique_ptr<MemcachedConnection>> connections;
    connections.emplace_back(getConnection().clone());
    connections.back()->sendCommand(osbourne);
    waitForStatToBe(adminConnection, "", "auth_external_pending", size_t{1});
    for (size_t ii = 1; ii < limit; ++ii) {
        connections.emplace_back(getConnection().clone());
        connections.back()->sendCommand(createUniqueRequest(ii));
    }
    waitForStatToBe(adminConnection, "", "auth_external_pending", limit);

    // A unique request has to wait for a free slot
    connections.emplace_back(getConnection().clone());
    connections.back()->sendCommand(createUniqueRequest(limit));
    waitForStatToBe(adminConnection, "", "auth_external_queued", size_t{1});

    // The duplicate queued behind it is attached to the request in flight
    // without waiting for a free slot
    auto duplicate = getConnection().clone();
    duplicate->sendCommand(osbourne);
    waitForStatToBe(adminConnection,
                    "",
                    "auth_external_deduplicated",
                    deduplicated + 1);
    EXPECT_EQ(1, getStat<size_t>(adminConnection, "", "auth_external_queued"));
    EXPECT_EQ(sent + limit,
              getStat<size_t>(adminConnection, "", "auth_external_sent"));

    // The duplicate gets the response for the request in flight (the
    // only one which succeeds)
    stepAuthProvider();
    BinprotResponse response;
    duplicate->recvResponse(response);
    EXPECT_TRUE(response.isSuccess()) << response.getStatus();
    connections.front()->recvResponse(response);
    EXPECT_TRUE(response.isSuccess()) << response.getStatus();

    for (size_t ii = 1; ii < limit + 1; ++ii) {
        stepAuthProvider();
    }
    for (size_t ii = 1; ii < connections.size(); ++ii) {
        connections[ii]->recvResponse(response);
        EXPECT_EQ(cb::mcbp::Status::AuthError, response.getStatus());
    }

    waitForStatToBe(adminConnection, "", "auth_external_pending", size_t{0});
    EXPECT_EQ(0, getStat<size_t>(adminConnection, "", "auth_external_queued"));
    EXPECT_EQ(sent + limit + 1,
              getStat<size_t>(adminConnection, "", "auth_external_sent"));
}

/**
 * Requests held back for a user at the limit which are identical to the
 * request released by a response are released along with it (and attached
 * to it once it is sent), so that they don't use up the slots released by
 * later responses while the other requests for the user stay held back
 */
TEST_P(ExternalAuthTest, DeduplicateDeferredRequests) {
    // The limit of requests in flight per user (maxPendingRequestsPerUser)
    constexpr size_t limit = 10;
    constexpr size_t numDuplicates = 3;
    auto admin = getConnection().clone();
    admin->authenticate("@admin");
    auto& adminConnection = *admin;
    const auto sent =
            getStat<size_t>(adminConnection, "", "auth_external_sent");
    const auto deferred = getStat<size_t>(
            adminConnection, "", "auth_external_fairness_deferred");
    const auto deduplicated =
            getStat<size_t>(adminConnection, "", "auth_external_deduplicated");

    // Fill all of the slots for osbourne
    std::vector<std::unique_ptr<MemcachedConnection>> connections;
    for (size_t ii = 0; ii < limit; ++ii) {
        connections.emplace_back(sendUniqueOsbourneLogin(getConnection(), ii));
    }
    waitForStatToBe(adminConnection, "", "auth_external_sent", sent + limit);

    // Hold back identical requests, followed by a unique request
    std::vector<std::unique_ptr<MemcachedConnection>> duplicates;
    for (size_t ii = 0; ii < numDuplicates; ++ii) {
        duplicates.emplace_back(getConnection().clone());
        duplicates.back()->sendCommand(
                BinprotSaslAuthCommand{"PLAIN", {"\0osbourne\0password", 18}});
    }
    waitForStatToBe(adminConnection,
                    "",
                    "auth_external_fairness_deferred",
                    deferred + numDuplicates);
    auto unique = sendUniqueOsbourneLogin(getConnection(), limit);
    waitForStatToBe(adminConnection,
                    "",
                    "auth_external_fairness_deferred",
                    deferred + numDuplicates + 1);
    EXPECT_EQ(numDuplicates + 1,
              getStat<size_t>(adminConnection, "", "auth_external_queued"));

    // The first response releases all of the identical requests. One of
    // them is sent, and the others are attached to it
    stepAuthProvider();
    waitForStatToBe(
            adminConnection, "", "auth_external_sent", sent + limit + 1);
    waitForStatToBe(adminConnection,
                    "",
                    "auth_external_deduplicated",
                    deduplicated + numDuplicates - 1);
    EXPECT_EQ(1, getStat<size_t>(adminConnection, "", "auth_external_queued"));

    // So that the next response releases the unique request
    stepAuthProvider();
    waitForStatToBe(
            adminConnection, "", "auth_external_sent", sent + limit + 2);
    waitForStatToBe(adminConnection, "", "auth_external_queued", size_t{0});

    for (size_t ii = 2; ii < limit + 2; ++ii) {
        stepAuthProvider();
    }
    BinprotResponse response;
    for (auto& connection : connections) {
        connection->recvResponse(response);
        EXPECT_EQ(cb::mcbp::Status::AuthError, response.getStatus());
    }
    for (auto& connection : duplicates) {
        connection->recvResponse(response);
        EXPECT_TRUE(response.isSuccess()) << response.getStatus();
    }
    unique->recvResponse(response);
    EXPECT_EQ(cb::mcbp::Status::AuthError, response.getStatus());

    waitForStatToBe(adminConnection, "", "auth_external_pending", size_t{0});
    EXPECT_EQ(sent + limit + 2,
              getStat<size_t>(adminConnection, "", "auth_external_sent"));
}
