/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *     Copyright 2020-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */
#include "ssl_utils.h"
#include <folly/portability/GTest.h>
#include <openssl/ssl.h>

TEST(ssl_decode_protocol, EmptyString) {
    EXPECT_EQ(TLS1_2_VERSION, decode_tls_protocol_version(""));
}

TEST(ssl_decode_protocol, TLSv1) {
    try {
        decode_tls_protocol_version("TLS 1");
        FAIL() << "TLS 1 is no longer supported!";
    } catch (const std::invalid_argument& e) {
        EXPECT_STREQ("Unknown protocol: TLS 1", e.what());
    }
}

TEST(ssl_decode_protocol, TLSv1_1) {
    try {
        decode_tls_protocol_version("TLS 1.1");
        FAIL() << "TLS 1.1 is no longer supported!";
    } catch (const std::invalid_argument& e) {
        EXPECT_STREQ("Unknown protocol: TLS 1.1", e.what());
    }
}

TEST(ssl_decode_protocol, TLSv1_2) {
    EXPECT_EQ(TLS1_2_VERSION, decode_tls_protocol_version("TLS 1.2"));
}

TEST(ssl_decode_protocol, TLSv1_3) {
    EXPECT_EQ(TLS1_3_VERSION, decode_tls_protocol_version("TLS 1.3"));
}

/**
 * Tests for the functions configuring an SSL_CTX. They verify that the
 * protocol versions are controlled through the min/max protocol version
 * API and not the deprecated SSL_OP_NO_TLSv1_x options.
 */
class SslCtxTest : public ::testing::Test {
protected:
    void SetUp() override {
        ctx.reset(SSL_CTX_new(TLS_server_method()));
        ASSERT_TRUE(ctx);
    }

    /** The deprecated protocol version options which should not be used */
    static constexpr uint64_t VersionOptions =
            SSL_OP_NO_SSLv3 | SSL_OP_NO_TLSv1 | SSL_OP_NO_TLSv1_1 |
            SSL_OP_NO_TLSv1_2 | SSL_OP_NO_TLSv1_3;

    void expectProtocolOptions() {
        const uint64_t options = SSL_CTX_get_options(ctx.get());
        EXPECT_EQ(SSL_OP_NO_RENEGOTIATION, options & SSL_OP_NO_RENEGOTIATION);
        EXPECT_EQ(SSL_OP_NO_TICKET, options & SSL_OP_NO_TICKET);
        EXPECT_EQ(0, options & VersionOptions);
    }

    struct SslCtxDeleter {
        void operator()(SSL_CTX* context) {
            SSL_CTX_free(context);
        }
    };
    std::unique_ptr<SSL_CTX, SslCtxDeleter> ctx;
};

TEST_F(SslCtxTest, SetProtocolTLSv1_2) {
    set_ssl_ctx_protocol(ctx.get(), "TLS 1.2");
    EXPECT_EQ(TLS1_2_VERSION, SSL_CTX_get_min_proto_version(ctx.get()));
    EXPECT_EQ(0, SSL_CTX_get_max_proto_version(ctx.get()));
    expectProtocolOptions();
}

TEST_F(SslCtxTest, SetProtocolTLSv1_3) {
    set_ssl_ctx_protocol(ctx.get(), "TLS 1.3");
    EXPECT_EQ(TLS1_3_VERSION, SSL_CTX_get_min_proto_version(ctx.get()));
    EXPECT_EQ(0, SSL_CTX_get_max_proto_version(ctx.get()));
    expectProtocolOptions();
}

TEST_F(SslCtxTest, SetProtocolUnknown) {
    EXPECT_THROW(set_ssl_ctx_protocol(ctx.get(), "TLS 1.1"),
                 std::invalid_argument);
}

TEST_F(SslCtxTest, CiphersForBothVersions) {
    set_ssl_ctx_protocol(ctx.get(), "TLS 1.2");
    set_ssl_ctx_ciphers(ctx.get(), "HIGH", "TLS_AES_256_GCM_SHA384");
    EXPECT_EQ(TLS1_2_VERSION, SSL_CTX_get_min_proto_version(ctx.get()));
    EXPECT_EQ(0, SSL_CTX_get_max_proto_version(ctx.get()));
    expectProtocolOptions();
}

TEST_F(SslCtxTest, NoTLSv1_2Ciphers) {
    set_ssl_ctx_protocol(ctx.get(), "TLS 1.2");
    set_ssl_ctx_ciphers(ctx.get(), "", "TLS_AES_256_GCM_SHA384");
    EXPECT_EQ(TLS1_3_VERSION, SSL_CTX_get_min_proto_version(ctx.get()));
    EXPECT_EQ(0, SSL_CTX_get_max_proto_version(ctx.get()));
    expectProtocolOptions();
}

TEST_F(SslCtxTest, NoTLSv1_3Ciphersuites) {
    set_ssl_ctx_protocol(ctx.get(), "TLS 1.2");
    set_ssl_ctx_ciphers(ctx.get(), "HIGH", "");
    EXPECT_EQ(TLS1_2_VERSION, SSL_CTX_get_min_proto_version(ctx.get()));
    EXPECT_EQ(TLS1_2_VERSION, SSL_CTX_get_max_proto_version(ctx.get()));
    expectProtocolOptions();
}
