/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *     Copyright 2016-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */
#pragma once

#include <memory>
#include <string>
#include <string_view>

struct ssl_ctx_st;
typedef ssl_ctx_st SSL_CTX;
struct ssl_st;
typedef ssl_st SSL;

/**
 * Decode the textual representation of a TLS protocol version to the
 * corresponding OpenSSL version constant.
 *
 * @param protocol "TLS 1.2", "TLS 1.3" or an empty string (same as "TLS 1.2")
 * @return TLS1_2_VERSION or TLS1_3_VERSION
 * @throws std::invalid_argument if the protocol is unknown
 */
int decode_tls_protocol_version(std::string_view protocol);

/**
 * Configure the minimum TLS protocol version for the provided SSL_CTX
 * (by using SSL_CTX_set_min_proto_version rather than the deprecated
 * SSL_OP_NO_TLSv1_x options) and disable renegotiation and session tickets.
 *
 * @param ctx the context to update
 * @param minimum_version the minimum TLS version ("TLS 1.2" or "TLS 1.3")
 * @throws std::invalid_argument if minimum_version is unknown
 * @throws std::runtime_error if OpenSSL fails to set the version
 */
void set_ssl_ctx_protocol(SSL_CTX* ctx, std::string_view minimum_version);

/**
 * Update the SSL_CTX with the provided SSL ciphers. An empty list
 * disables TLS < 1.3 (by raising the minimum protocol version to TLS 1.3),
 * and an empty suites disables TLS 1.3 (by limiting the maximum protocol
 * version to TLS 1.2).
 *
 * @param ctx the context to update
 * @param list the list of ciphers to use for TLS < 1.3
 * @param suites the ciphersuites to use for TLS >= 1.3
 * @throws std::runtime_error if we fail to set the provided ciphers or
 *         the protocol version bounds
 */
void set_ssl_ctx_ciphers(SSL_CTX* ctx,
                         const std::string& list,
                         const std::string& suites);

struct ssl_st;
struct ssl_st_deleter {
    void operator()(SSL* st);
};

using uniqueSslPtr = std::unique_ptr<SSL, ssl_st_deleter>;
