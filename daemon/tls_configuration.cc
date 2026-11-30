/*
 *     Copyright 2021-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */
#include "tls_configuration.h"

#include "mcaudit.h"
#include "network_interface_manager.h"
#include "server_lifecycle.h"
#include "settings.h"
#include "ssl_utils.h"
#include "stats.h"

#include <cblogger/logger.h>
#include <folly/ScopeGuard.h>
#include <nlohmann/json.hpp>
#include <openssl/bio.h>
#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>
#include <platform/base64.h>
#include <platform/dirutils.h>
#include <stdexcept>

using cb::openssl::CreateSslContextException;
using cb::openssl::getOpenSslError;
using cb::openssl::loadCrlFromMemory;

std::string getString(const nlohmann::json& spec,
                      const std::string key,
                      bool optional = false) {
    auto iter = spec.find(key);
    if (iter == spec.cend()) {
        if (!optional) {
            throw std::invalid_argument("TLS configuration must contain \"" +
                                        key + "\" which must be a string");
        }
        return {};
    }

    if (!iter->is_string()) {
        throw std::invalid_argument("TLS configuration for \"" + key +
                                    "\" must be a string");
    }

    return iter->get<std::string>();
}

std::string getCipherList(const nlohmann::json& spec,
                          const std::string key,
                          bool optional = false) {
    auto cipher = spec.find("cipher list");
    if (cipher == spec.cend()) {
        if (!optional) {
            throw std::invalid_argument(
                    "TLS configuration must contain \"cipher list\" which must "
                    "be an object");
        }
        return {};
    }

    auto iter = cipher->find(key);
    if (iter == cipher->cend()) {
        if (!optional) {
            throw std::invalid_argument(
                    R"(The TLS configurations "cipher list" section must contain ")" +
                    key + "\" which must be a string");
        }
        return {};
    }

    if (!iter->is_string()) {
        throw std::invalid_argument(
                R"(The TLS configurations "cipher list" for ")" + key +
                "\" must be a string");
    }

    return iter->get<std::string>();
}

std::string getTlsMinVersion(const nlohmann::json& spec) {
    auto val = getString(spec, "minimum version");
    for (const auto& v : {"TLS 1.2", "TLS 1.3"}) {
        if (val == v) {
            return val;
        }
    }

    throw std::invalid_argument(
            R"("minimum version" must be one of "TLS 1.2" or "TLS 1.3")");
}

bool getBoolean(const nlohmann::json& spec, const std::string key) {
    auto iter = spec.find(key);
    if (iter == spec.cend()) {
        throw std::invalid_argument("TLS configuration must contain \"" + key +
                                    "\" which must be a boolean value");
    }

    if (!iter->is_boolean()) {
        throw std::invalid_argument("TLS configuration for \"" + key +
                                    "\" must be a boolean value");
    }

    return iter->get<bool>();
}

std::vector<std::string> getClrFiles(const nlohmann::json& spec) {
    if (!spec.contains("crl_files") || !spec["crl_files"].is_array() ||
        spec["crl_files"].empty()) {
        return {};
    }
    return spec["crl_files"].get<std::vector<std::string>>();
}

nlohmann::json TlsConfiguration::to_json() const {
    return {{"private key", private_key},
            {"certificate chain", certificate_chain},
            {"CA file", ca_file},
            {"password", password ? "set" : "not set"},
            {"minimum version", minimum_version},
            {"cipher list",
             {{"TLS 1.2", cipher_list}, {"TLS 1.3", cipher_suites}}},
            {"cipher order", cipher_order},
            {"client cert auth", to_string(clientCertMode)},
            {"security level", security_level},
            {"crl_policies", crl_policies},
            {"crl_files", crl_files},
            {"crl_check_intermediate", crl_check_intermediate}};
}

TlsConfiguration::TlsConfiguration(const nlohmann::json& spec)
    : private_key(getString(spec, "private key")),
      certificate_chain(getString(spec, "certificate chain")),
      ca_file(getString(spec, "CA file")),
      password(!getString(spec, "password", true).empty()),
      minimum_version(getTlsMinVersion(spec)),
      cipher_list(getCipherList(spec, "TLS 1.2")),
      cipher_suites(getCipherList(spec, "TLS 1.3", false)),
      cipher_order(getBoolean(spec, "cipher order")),
      clientCertMode(from_string(getString(spec, "client cert auth"))),
      security_level(
              spec.value("security level", OpenSSL_DefaultSecurityLevel)),
      crl_policies(spec.value("crl_policies", CrlPolicyPerScope{})),
      crl_files(spec.value("crl_files", std::vector<std::string>{})),
      crl_check_intermediate(spec.value("crl_check_intermediate", false)),
      serverContext(createServerContext(spec)) {
}

/**
 * Password callback used by OpenSSL when loading the private key.
 *
 * This function is called from OpenSSL (C code) and must not let any
 * exceptions escape, as that would cause OpenSSL to leak memory (or worse).
 * Failures are reported to OpenSSL by returning 0.
 */
static int my_pem_password_cb(char* buf, int size, int, void* userdata) {
    if (!userdata) {
        return 0;
    }
    const auto& password = *static_cast<const std::string*>(userdata);
    if (password.size() > std::size_t(size)) {
        try {
            LOG_WARNING_CTX("The provided password is too long for OpenSSL",
                            {"input_size", password.size()},
                            {"max_size", size});
        } catch (...) {
            // Ignore; we cannot throw from the callback
        }
        return 0;
    }

    std::ranges::copy(password, buf);
    return gsl::narrow_cast<int>(password.size());
}

/// Check if the certificate contains a SAN Email entry ending with
/// "@internal.couchbase.com".
static bool hasInternalCouchbaseSanEmail(X509* cert) {
    static const std::string suffix = "@internal.couchbase.com";
    if (!cert) {
        return false;
    }

    auto* names = reinterpret_cast<GENERAL_NAMES*>(
            X509_get_ext_d2i(cert, NID_subject_alt_name, nullptr, nullptr));
    if (!names) {
        return false;
    }

    bool found = false;
    for (int index = 0; index < sk_GENERAL_NAME_num(names); ++index) {
        GENERAL_NAME* entry = sk_GENERAL_NAME_value(names, index);
        if (!entry || entry->type != GEN_EMAIL) {
            continue;
        }

        unsigned char* utf8 = nullptr;
        int len = ASN1_STRING_to_UTF8(&utf8, entry->d.rfc822Name);
        if (len < 0) {
            continue;
        }
        std::string_view email(reinterpret_cast<char const*>(utf8), len);
        found = email.ends_with(suffix);
        OPENSSL_free(utf8);
        if (found) {
            break;
        }
    }
    GENERAL_NAMES_free(names);
    return found;
}

static int my_custom_verify_callback(int preverify_ok,
                                     X509_STORE_CTX* x509_ctx) {
    const SSL* ssl = reinterpret_cast<SSL*>(X509_STORE_CTX_get_ex_data(
            x509_ctx, SSL_get_ex_data_X509_STORE_CTX_idx()));

    if (!ssl || is_memcached_shutting_down() || !networkInterfaceManager) {
        // Reject new connections during shutdown or if we can't get
        // the SSL object
        return 0;
    }

    const auto [clientPolicy, node2nodePolicy] =
            cb::openssl::getCrlPolicy(SSL_get_SSL_CTX(ssl));
    const auto fd = SSL_get_fd(ssl);

    auto activePolicy = clientPolicy;
    if (clientPolicy != node2nodePolicy &&
        hasInternalCouchbaseSanEmail(X509_STORE_CTX_get0_cert(x509_ctx))) {
        // Use the leaf/peer certificate (not X509_STORE_CTX_get_current_cert,
        // which changes as verification walks the chain) so the same policy is
        // applied consistently to every certificate in the chain for this
        // connection.
        activePolicy = node2nodePolicy;
    }

    return cb::openssl::crlPolicyVerifyCallback(
            preverify_ok,
            activePolicy,
            x509_ctx,
            [fd](bool rejected,
                 const char* errorStr,
                 std::optional<nlohmann::json> certInfo) {
                if (Settings::instance()
                            .isLogTlsCertificateVerificationProblems()) {
                    if (rejected) {
                        LOG_ERROR_CTX(
                                "Connection rejected: CRL verification failed",
                                {"conn_id", fd},
                                {"error", errorStr});
                    } else {
                        LOG_WARNING_CTX("CRL verification issue bypassed",
                                        {"conn_id", fd},
                                        {"error", errorStr});
                    }
                }
                audit_tls_certificate_problem(fd, rejected, errorStr, certInfo);
                ++global_statistics.tls_certificate_verification_problems;
            });
}

cb::openssl::unique_ssl_ctx_ptr TlsConfiguration::createServerContext(
        const nlohmann::json& spec) {
    auto ret = cb::openssl::createServerSideSslContext(crl_policies.clientAuth,
                                                       crl_policies.nodeToNode);
    auto* server_ctx = ret.get();
    if (!server_ctx) {
        throw CreateSslContextException(
                "Failed to create SSL_CTX", "SSL_CTX_new", getOpenSslError());
    }
    SSL_CTX_set_dh_auto(server_ctx, 1);
    set_ssl_ctx_protocol(server_ctx, minimum_version);
    uint64_t options = SSL_OP_IGNORE_UNEXPECTED_EOF;
    if (cipher_order) {
        options |= SSL_OP_CIPHER_SERVER_PREFERENCE;
    }
    SSL_CTX_set_security_level(server_ctx, security_level);
    SSL_CTX_set_options(server_ctx, options);
    SSL_CTX_set_mode(server_ctx,
                     SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER |
                             SSL_MODE_ENABLE_PARTIAL_WRITE);
    // MB-59835: Session cache has been linked to a crash..
    SSL_CTX_set_session_cache_mode(server_ctx, SSL_SESS_CACHE_OFF);

    if (!ca_file.empty() &&
        !SSL_CTX_load_verify_locations(server_ctx, ca_file.c_str(), nullptr)) {
        throw CreateSslContextException("Failed to use: " + ca_file,
                                        "SSL_CTX_load_verify_locations",
                                        getOpenSslError());
    }

    X509_STORE* store = SSL_CTX_get_cert_store(server_ctx);
    if (!store) {
        throw CreateSslContextException("Failed to get cert store",
                                        "SSL_CTX_get_cert_store",
                                        getOpenSslError());
    }

    for (const auto& filename : crl_files) {
        auto content = cb::io::loadFile(filename, {}, INT_MAX);
        loadCrlFromMemory(store, content);
    }

    auto iter = spec.find("password");
    std::string userpassword =
            iter == spec.end()
                    ? std::string{}
                    : cb::base64::decode(iter->get_ref<const std::string&>());
    // Wipe the decoded password from memory once we're done loading the
    // private key (also if we fail and throw an exception)
    const auto wipePassword = folly::makeGuard([&userpassword] {
        OPENSSL_cleanse(userpassword.data(), userpassword.size());
    });

    // The validator should have already checked that the password must be
    // valid base64 encoded data. We _must_ have validated that _before_ doing
    // the callback as we cannot throw an exception from the callback handler as
    // that would cause OpenSSL to leak memory
    SSL_CTX_set_default_passwd_cb(server_ctx, my_pem_password_cb);
    SSL_CTX_set_default_passwd_cb_userdata(server_ctx, &userpassword);

    if (!SSL_CTX_use_certificate_chain_file(server_ctx,
                                            certificate_chain.c_str())) {
        throw CreateSslContextException(
                "Failed to use certificate chain file: " + certificate_chain,
                "SSL_CTX_use_certificate_chain_file",
                getOpenSslError());
    }

    if (!SSL_CTX_use_PrivateKey_file(
                server_ctx, private_key.c_str(), SSL_FILETYPE_PEM)) {
        throw CreateSslContextException(
                "Failed to use private key file: " + private_key,
                "SSL_CTX_use_PrivateKey_file",
                getOpenSslError());
    }

    if (!SSL_CTX_check_private_key(server_ctx)) {
        throw CreateSslContextException(
                "Certificate and private key do not match",
                "SSL_CTX_check_private_key",
                getOpenSslError());
    }

    // This might not be necessary, just to make sure that we don't
    // try to use the userdata we set previously in the SSL instance
    // created from this ssl context (because we don't want to keep
    // the password stored in memory)
    SSL_CTX_set_default_passwd_cb_userdata(server_ctx, nullptr);
    set_ssl_ctx_ciphers(server_ctx, cipher_list, cipher_suites);

    if (crl_policies.clientAuth != CrlPolicy::Disabled ||
        crl_policies.nodeToNode != CrlPolicy::Disabled) {
        // Apply CRL check flags to the X509_STORE so OpenSSL enforces CRL
        // verification during chain validation. These are store flags, not
        // SSL verify mode bits — the two must not be mixed.
        long crl_flags = X509_V_FLAG_CRL_CHECK | X509_V_FLAG_USE_DELTAS;
        if (crl_check_intermediate) {
            crl_flags |= X509_V_FLAG_CRL_CHECK_ALL;
        }
        X509_STORE_set_flags(store, crl_flags);
    }

    int ssl_flags = 0;
    switch (clientCertMode) {
    case ClientCertMode::Mandatory:
        ssl_flags |= SSL_VERIFY_FAIL_IF_NO_PEER_CERT;
        [[fallthrough]];
    case ClientCertMode::Enabled: {
        ssl_flags |= SSL_VERIFY_PEER;
        auto* certNames = SSL_load_client_CA_file(ca_file.c_str());
        if (!certNames) {
            throw CreateSslContextException(
                    "Failed to read SSL cert " + ca_file,
                    "SSL_load_client_CA_file",
                    getOpenSslError());
        }
        SSL_CTX_set_client_CA_list(server_ctx, certNames);
        break;
    }
    case ClientCertMode::Disabled:
        break;
    }

    SSL_CTX_set_verify(server_ctx, ssl_flags, my_custom_verify_callback);

    return ret;
}

uniqueSslPtr TlsConfiguration::createClientSslHandle() {
    return uniqueSslPtr{SSL_new(serverContext.get())};
}

TlsConfiguration::ClientCertMode from_string(std::string_view view) {
    if (view == "mandatory") {
        return TlsConfiguration::ClientCertMode::Mandatory;
    }
    if (view == "enabled") {
        return TlsConfiguration::ClientCertMode::Enabled;
    }
    if (view == "disabled") {
        return TlsConfiguration::ClientCertMode::Disabled;
    }
    throw std::invalid_argument("from_string: Unknown Client Cert Mode: " +
                                std::string(view));
}

std::string to_string(TlsConfiguration::ClientCertMode ccm) {
    switch (ccm) {
    case TlsConfiguration::ClientCertMode::Mandatory:
        return "mandatory";
    case TlsConfiguration::ClientCertMode::Enabled:
        return "enabled";
    case TlsConfiguration::ClientCertMode::Disabled:
        return "disabled";
    }
    throw std::invalid_argument("Invalid TlsConfiguration::ClientCertMode: " +
                                std::to_string(int(ccm)));
}

std::ostream& operator<<(std::ostream& os,
                         const TlsConfiguration::ClientCertMode& ccm) {
    return os << to_string(ccm);
}

void TlsConfiguration::validate(const nlohmann::json& spec) {
    getString(spec, "private key");
    getString(spec, "certificate chain");
    getString(spec, "CA file", true);
    const auto pw = getString(spec, "password", true);
    if (!pw.empty()) {
        cb::base64::decode(pw);
    }
    getTlsMinVersion(spec);
    getCipherList(spec, "TLS 1.2");
    getCipherList(spec, "TLS 1.3", false);
    getBoolean(spec, "cipher order");
    from_string(getString(spec, "client cert auth"));

    if (spec.contains("security level")) {
        if (!spec["security level"].is_number()) {
            throw std::invalid_argument(
                    "TLS configuration for \"security level\" must be a "
                    "number");
        }

        int value = spec["security level"].get<int>();
        if (value < OpenSSL_MinimumSecurityLevel ||
            value > OpenSSL_MaximumSecurityLevel) {
            throw std::invalid_argument(fmt::format(
                    R"(TLS configuration for "security level" must be in the range [{}, {}])",
                    OpenSSL_MinimumSecurityLevel,
                    OpenSSL_MaximumSecurityLevel));
        }
    }

    if (spec.contains("crl_check_intermediate")) {
        if (!spec["crl_check_intermediate"].is_boolean()) {
            throw std::invalid_argument(
                    "TLS configuration for \"crl_check_intermediate\" must be "
                    "a boolean value");
        }
    }

    const std::vector<std::string> keys{{"private key"},
                                        {"certificate chain"},
                                        {"CA file"},
                                        {"password"},
                                        {"minimum version"},
                                        {"cipher list"},
                                        {"cipher order"},
                                        {"client cert auth"},
                                        {"security level"},
                                        {"crl_policies"},
                                        {"crl_files"},
                                        {"crl_check_intermediate"}};
    auto isLegalKey = [&keys](const std::string& key) {
        for (const auto& k : keys) {
            if (k == key) {
                return true;
            }
        }
        return false;
    };

    // verify that we only accept the legal keys
    for (const auto& kv : spec.items()) {
        if (!isLegalKey(kv.key())) {
            throw std::invalid_argument("Invalid key provided: " + kv.key());
        }
    }

    for (const auto& kv : spec["cipher list"].items()) {
        if (kv.key() != "TLS 1.2" && kv.key() != "TLS 1.3") {
            throw std::invalid_argument(
                    "Invalid key for cipher list provided: " + kv.key());
        }
    }
}
