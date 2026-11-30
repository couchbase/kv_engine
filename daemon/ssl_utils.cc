/*
 *     Copyright 2016-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */

#include "ssl_utils.h"

#include <fmt/format.h>
#include <openssl/ssl.h>
#include <stdexcept>

int decode_tls_protocol_version(std::string_view protocol) {
    if (protocol.empty() || protocol == "TLS 1.2") {
        return TLS1_2_VERSION;
    }
    if (protocol == "TLS 1.3") {
        return TLS1_3_VERSION;
    }
    throw std::invalid_argument(fmt::format("Unknown protocol: {}", protocol));
}

void set_ssl_ctx_protocol(SSL_CTX* ctx, std::string_view minimum_version) {
    const auto version = decode_tls_protocol_version(minimum_version);
    if (!SSL_CTX_set_min_proto_version(ctx, version)) {
        throw std::runtime_error(
                fmt::format("Failed to set minimum TLS protocol version to {}",
                            minimum_version));
    }

    // MB-41757 - Disable renegotiation
    //
    // MB-57002: Disable issuing session tickets to client for session
    // resumption, as (a) KV-Engine doesn't fully enable them, (b) neither
    // do the vast majority of our SDKs (only .NET on Windows using Schannel),
    // and (c) they are potentially security risks before TLSv1.3.
    // If we wanted to reduce the cost of a TLS client connecting to the same
    // server a subsequent time we could look into re-enabling this, but needs
    // explicit support on most of our SDKs. See MB for lots more detail.
    SSL_CTX_set_options(ctx, SSL_OP_NO_RENEGOTIATION | SSL_OP_NO_TICKET);
}

void set_ssl_ctx_ciphers(SSL_CTX* ctx,
                         const std::string& list,
                         const std::string& suites) {
    if (list.empty()) {
        // No ciphers configured for TLS < 1.3; only allow TLS 1.3
        if (!SSL_CTX_set_min_proto_version(ctx, TLS1_3_VERSION)) {
            throw std::runtime_error(
                    "Failed to set minimum TLS protocol version to TLS 1.3");
        }
        SSL_CTX_set_cipher_list(ctx, "");
    } else if (SSL_CTX_set_cipher_list(ctx, list.c_str()) == 0) {
        throw std::runtime_error(
                "Failed to select any of the requested TLS < 1.3 ciphers (" +
                list + ")");
    }

    if (suites.empty()) {
        // No ciphersuites configured for TLS 1.3; only allow up to TLS 1.2
        if (!SSL_CTX_set_max_proto_version(ctx, TLS1_2_VERSION)) {
            throw std::runtime_error(
                    "Failed to set maximum TLS protocol version to TLS 1.2");
        }
        SSL_CTX_set_ciphersuites(ctx, "");
    } else if (SSL_CTX_set_ciphersuites(ctx, suites.c_str()) == 0) {
        throw std::runtime_error(
                "Failed to select any of the requested TLS > 1.2 ciphers (" +
                suites + ")");
    }
}

void ssl_st_deleter::operator()(SSL* st) {
    SSL_free(st);
}
