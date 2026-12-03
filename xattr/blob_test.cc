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
#include <fmt/format.h>
#include <folly/io/IOBuf.h>
#include <folly/portability/GTest.h>
#include <nlohmann/json.hpp>
#include <platform/compress.h>
#include <xattr/blob.h>
#include <xattr/utils.h>
#include <functional>
#include <type_traits>

using namespace std::string_view_literals;

TEST(XattrBlob, TestBlob) {
    cb::xattr::Blob blob;

    // Get from an empty buffer should return an empty value
    auto value = blob.get("_sync");
    EXPECT_TRUE(value.empty());

    // Add a couple of values
    blob.set("user", R"({"author":"bubba"})");
    blob.set("_sync", R"({"cas":"0xdeadbeefcafefeed"})");
    blob.set("meta", R"({"content-type":"text"})");

    // Validate the the blob is correctly built
    EXPECT_TRUE(cb::xattr::validate(blob.finalize()));

    // Try to fetch all of the values
    EXPECT_EQ("{\"cas\":\"0xdeadbeefcafefeed\"}"sv, blob.get("_sync"));
    EXPECT_EQ("{\"author\":\"bubba\"}"sv, blob.get("user"));
    EXPECT_EQ("{\"content-type\":\"text\"}"sv, blob.get("meta"));

    // Change the order of some bytes (that should just do an in-place
    // replacement)
    blob.set("_sync", R"({"cas":"0xcafefeeddeadbeef"})");
    EXPECT_TRUE(cb::xattr::validate(blob.finalize()));

    // Try to fetch all of the values
    EXPECT_EQ("{\"cas\":\"0xcafefeeddeadbeef\"}"sv, blob.get("_sync"));
    EXPECT_EQ("{\"author\":\"bubba\"}"sv, blob.get("user"));
    EXPECT_EQ("{\"content-type\":\"text\"}"sv, blob.get("meta"));

    // Remove one
    blob.remove("meta");
    EXPECT_TRUE(cb::xattr::validate(blob.finalize()));
    value = blob.get("meta");
    EXPECT_TRUE(value.empty());

    // Try to fetch all of the values
    EXPECT_EQ("{\"cas\":\"0xcafefeeddeadbeef\"}"sv, blob.get("_sync"));
    EXPECT_EQ("{\"author\":\"bubba\"}"sv, blob.get("user"));

    // remove the last ones
    blob.remove("user");
    EXPECT_TRUE(blob.get("user").empty());
    blob.remove("_sync");
    EXPECT_TRUE(blob.get("_sync").empty());

    // An empty buffer should be finalized to size 0
    const auto last = blob.finalize();
    EXPECT_EQ(0, last.size());
}

TEST(XattrBlob, TestPruneUser) {
    cb::xattr::Blob blob;

    // Add a single system xattr
    blob.set("_sync", R"({"cas":"0xdeadbeefcafefeed"})");
    blob.set("_rbac", R"({"foo":"bar"})");

    const auto systemsize = blob.finalize().size();
    EXPECT_NE(0, systemsize);

    // Add a couple of user xattrs
    blob.set("user", R"({"author":"bubba"})");
    blob.set("meta", R"({"content-type":"text"})");

    // And I know that when I change something that won't fit in the
    // current place it'll be moved to the end. Let's modify one of
    // the keys..
    blob.set("_rbac", R"({"auth":"needed"})");
    // and then set it back so that the size should be the same..
    blob.set("_rbac", R"({"foo":"bar"})");
    EXPECT_TRUE(cb::xattr::validate(blob.finalize()));
    EXPECT_LT(systemsize, blob.finalize().size());

    // Now prune off the user keys (we should have a system xattr first and
    // and last)
    blob.prune_user_keys();
    auto buffer1 = blob.finalize();
    EXPECT_TRUE(cb::xattr::validate(buffer1));

    // And we should be back at the size we had before adding all of the
    // user xattr
    EXPECT_EQ(systemsize, blob.finalize().size());
    EXPECT_EQ(systemsize, blob.get_system_size());

    // and we should be able to get the system xattr's
    EXPECT_EQ("{\"cas\":\"0xdeadbeefcafefeed\"}"sv, blob.get("_sync"));
    EXPECT_EQ("{\"foo\":\"bar\"}"sv, blob.get("_rbac"));
}

TEST(XattrBlob, TestPruneSystem) {
    cb::xattr::Blob blob;
    blob.set("_sync", R"({"cas":"0xdeadbeefcafefeed"})");
    blob.set("_rbac", R"({"foo":"bar"})");
    blob.set("user", R"({"author":"bubba"})");
    blob.set("meta", R"({"content-type":"text"})");
    EXPECT_EQ(R"({
  "_rbac":{"foo":"bar"},
  "_sync":{"cas":"0xdeadbeefcafefeed"},
  "meta":{"content-type":"text"},
  "user":{"author":"bubba"}
})"_json,
              blob.to_json());
    blob.prune_system_keys();
    EXPECT_EQ(R"({
  "meta":{"content-type":"text"},
  "user":{"author":"bubba"}
})"_json,
              blob.to_json());
}

TEST(XattrBlob, TestToJson) {
    cb::xattr::Blob blob;
    blob.set("_sync",
             "{\"cas\":\"0xdeadbeefcafefeed\", "
             "\"user\":\"trond\"}");
    blob.set("_rbac", R"({"foo":"bar"})");

    const std::string expected{
            "{\"_sync\":{\"cas\":\"0xdeadbeefcafefeed\","
            "\"user\":\"trond\"},"
            "\"_rbac\":{\"foo\":\"bar\"}}"};
    EXPECT_EQ(nlohmann::json::parse(expected), blob.to_json());
}

TEST(XattrBlob, TestToString) {
    cb::xattr::Blob blob;
    blob.set("_sync",
             "{\"cas\":\"0xdeadbeefcafefeed\", "
             "\"user\":\"trond\"}");
    blob.set("_rbac", R"({"foo":"bar"})");
    EXPECT_EQ(
            "{\"_sync\":{\"cas\":\"0xdeadbeefcafefeed\", "
            "\"user\":\"trond\"},\"_rbac\":{\"foo\":\"bar\"}}",
            blob.to_string());
}

/**
 * Verify that get(key) check that it is an exact match for
 * a key, and not just a substring of a key
 */
TEST(XattrBlob, MB_22691) {
    cb::xattr::Blob blob;

    // Add a couple of values
    blob.set("integer_extra", "1");

    // Validate the the blob is correctly built
    auto buffer = blob.finalize();
    EXPECT_TRUE(cb::xattr::validate(buffer));

    auto value = blob.get("integer");
    EXPECT_EQ(0, value.size());

    const std::vector<std::string> keys = {"start",
                                           "integer",
                                           "in",
                                           "int",
                                           "double",
                                           "for",
                                           "try",
                                           "as",
                                           "while",
                                           "else",
                                           "end"};
    for (const auto& key : keys) {
        blob.set(key, "1");
    }

    for (const auto& key : keys) {
        auto entry = blob.get(key);
        EXPECT_FALSE(entry.empty()) << "Key: " << key << " is missing";
    }
}

TEST(XattrBlob, iterator_simple_checks) {
    cb::xattr::Blob blob;
    EXPECT_EQ(blob.begin(), blob.end());
    std::vector<std::string> keys = {"key1", "key2", "key3"};
    for (auto& k : keys) {
        blob.set(k, k + ".value");
    }
    EXPECT_NE(blob.begin(), blob.end());

    // Check some loop varieties
    int iterations = 0;
    for (auto itr = blob.begin(); itr != blob.end(); itr++) {
        iterations++;
    }
    EXPECT_EQ(keys.size() * 1, iterations);
    for (auto itr = blob.begin(); itr != blob.end(); ++itr) {
        iterations++;
    }
    EXPECT_EQ(keys.size() * 2, iterations);
    for (auto kv : blob) {
        (void)kv;
        iterations++;
    }
    EXPECT_EQ(keys.size() * 3, iterations);

    // Check we get an end iterator when we keep increasing
    auto itr = blob.begin();
    for (const auto& k : keys) {
        (void)k;
        itr++;
    }
    itr++;
    EXPECT_EQ(itr, blob.end());

    auto kItr = keys.begin();
    iterations = 0;
    for (auto kv : blob) {
        iterations++;
        EXPECT_EQ(*kItr, kv.first);
        EXPECT_EQ(*kItr + ".value", kv.second);
        kItr++;
    }
}

TEST(XattrBlob, iterator_insert) {
    cb::xattr::Blob blob;
    std::vector<std::string> keys = {"key1", "key2", "key3"};
    for (auto& k : keys) {
        blob.set(k, k + ".value");
    }

    auto kItr = keys.begin();
    for (auto itr = blob.begin(); itr != blob.end(); itr++) {
        if ((*itr).first == "key2") {
            blob.set("inserted", "inserted.value");
        }

        if (kItr != keys.end()) {
            EXPECT_EQ(*kItr, (*itr).first);
            kItr++;
        } else {
            EXPECT_EQ("inserted", (*itr).first);
        }
    }
}

TEST(XattrBlob, Compressed) {
    cb::xattr::Blob blob;
    for (int ii = 0; ii < 100; ++ii) {
        blob.set(fmt::format("key-{}", ii), fmt::format("value-{}", ii));
    }

    auto validate = [](cb::xattr::Blob& b) {
        for (int ii = 0; ii < 100; ++ii) {
            auto val = b.get(fmt::format("key-{}", ii));
            std::string value(val.data(), val.size());
            ASSERT_EQ(fmt::format("value-{}", ii), value);
        }
    };

    validate(blob);

    // Compress the data
    auto compressed = cb::compression::deflateSnappy(blob.finalize());
    auto range = folly::StringPiece{compressed->coalesce()};

    // Create a new Blob from compressed data and validate that we can
    // get all keys
    cb::xattr::Blob blob2({range.data(), range.size()}, true);
    validate(blob2);
}

namespace {
/// Build an encoded xattr blob followed by a body
std::string makeDocument() {
    cb::xattr::Blob blob;
    blob.set("_sync", R"({"cas":"0xdeadbeefcafefeed"})");
    blob.set("user", R"({"author":"bubba"})");
    blob.set("_rbac", R"({"foo":"bar"})");
    blob.set("meta", R"({"content-type":"text"})");
    std::string doc{blob.finalize()};
    doc.append(R"({"body":true})");
    return doc;
}
} // namespace

/// The Blob must never modify the buffer it was created from (MB-75616)
TEST(XattrBlob, ModificationsDoNotChangeSourceBuffer) {
    const auto original = makeDocument();
    std::vector<std::function<void(cb::xattr::Blob&)>> modifiers = {
            [](auto& b) { b.prune_system_keys(); },
            [](auto& b) { b.prune_user_keys(); },
            [](auto& b) { b.remove("_sync"); },
            [](auto& b) { b.remove("meta"); },
            [](auto& b) { b.set("_sync", R"({"cas":"0x0"})"); },
            [](auto& b) { b.set("new", R"({"new":true})"); },
            [](auto& b) { b.set("user", {}); },
    };

    for (const auto& modify : modifiers) {
        auto doc = original;
        cb::xattr::Blob blob(doc);
        modify(blob);
        EXPECT_EQ(original, doc);
        EXPECT_TRUE(cb::xattr::validate(blob.finalize()));
        EXPECT_NE(doc.data(), blob.data());

        // Same thing via assign()
        cb::xattr::Blob assigned;
        assigned.assign(doc, false);
        modify(assigned);
        EXPECT_EQ(original, doc);
    }
}

/// A read-only Blob refers to the provided buffer (no copy)
TEST(XattrBlob, ReadOnlyDoesNotCopy) {
    const auto doc = makeDocument();
    const cb::xattr::Blob blob(doc);
    EXPECT_EQ(doc.data(), blob.data());
    EXPECT_EQ(cb::xattr::get_body_offset(doc), blob.size());
    EXPECT_EQ(R"({"foo":"bar"})"sv, blob.get("_rbac"));

    // Nothing to remove: no copy needed
    cb::xattr::Blob noop(doc);
    noop.remove("nonexistent");
    EXPECT_EQ(doc.data(), noop.data());
}

/// Adding a key to a Blob referring to a buffer must keep the existing keys
TEST(XattrBlob, SetOnBorrowedBufferKeepsExistingKeys) {
    const auto doc = makeDocument();
    cb::xattr::Blob blob(doc);
    blob.set("added", R"({"added":true})");
    EXPECT_TRUE(cb::xattr::validate(blob.finalize()));
    EXPECT_EQ(R"({"cas":"0xdeadbeefcafefeed"})"sv, blob.get("_sync"));
    EXPECT_EQ(R"({"author":"bubba"})"sv, blob.get("user"));
    EXPECT_EQ(R"({"foo":"bar"})"sv, blob.get("_rbac"));
    EXPECT_EQ(R"({"content-type":"text"})"sv, blob.get("meta"));
    EXPECT_EQ(R"({"added":true})"sv, blob.get("added"));
}

TEST(XattrBlob, CopyAndMove) {
    const auto doc = makeDocument();
    const auto xattrs = doc.substr(0, cb::xattr::get_body_offset(doc));

    // Copying always creates an independent copy
    cb::xattr::Blob borrowed(doc);
    cb::xattr::Blob copy(borrowed);
    EXPECT_NE(doc.data(), copy.data());
    EXPECT_EQ(xattrs, copy.finalize());

    cb::xattr::Blob assigned;
    assigned = copy;
    copy.prune_user_keys();
    EXPECT_EQ(xattrs, assigned.finalize());
    EXPECT_NE(assigned.finalize(), copy.finalize());

    // Moving a borrowed blob keeps referring to the buffer
    cb::xattr::Blob moved(std::move(borrowed));
    EXPECT_EQ(doc.data(), moved.data());
    moved.prune_system_keys();
    EXPECT_EQ(makeDocument(), doc);

    // Moving an owned (small) blob must refer to its own storage
    cb::xattr::Blob small;
    small.set("a", "1");
    const std::string expected{small.finalize()};
    cb::xattr::Blob smallMoved(std::move(small));
    EXPECT_EQ(expected, smallMoved.finalize());
    smallMoved.set("b", "2");
    EXPECT_EQ("1"sv, smallMoved.get("a"));
    EXPECT_EQ("2"sv, smallMoved.get("b"));

    cb::xattr::Blob moveAssigned;
    moveAssigned = std::move(smallMoved);
    EXPECT_EQ("1"sv, moveAssigned.get("a"));
    EXPECT_EQ("2"sv, moveAssigned.get("b"));
}

/// Assigning from a view of the Blob's own storage must not read the
/// released storage
TEST(XattrBlob, AssignFromOwnStorage) {
    cb::xattr::Blob blob;
    blob.set("a", "1");
    blob.set("_b", "2");
    const std::string expected{blob.finalize()};

    blob.assign(blob.finalize(), false);
    EXPECT_EQ(expected, blob.finalize());
    blob.set("c", "3");
    EXPECT_EQ("1"sv, blob.get("a"));
    EXPECT_EQ("2"sv, blob.get("_b"));
    EXPECT_EQ("3"sv, blob.get("c"));

    // Move assign from a Blob borrowing our own storage
    cb::xattr::Blob borrower(blob.finalize());
    blob = std::move(borrower);
    EXPECT_EQ("1"sv, blob.get("a"));
    EXPECT_EQ("2"sv, blob.get("_b"));
    EXPECT_EQ("3"sv, blob.get("c"));
}

/// The Blob refers to its buffer, so it must not accept a temporary string
static_assert(!std::is_constructible_v<cb::xattr::Blob, std::string>);
static_assert(!std::is_constructible_v<cb::xattr::Blob, const std::string>);
static_assert(std::is_constructible_v<cb::xattr::Blob, std::string&>);
static_assert(std::is_constructible_v<cb::xattr::Blob, const std::string&>);
static_assert(std::is_constructible_v<cb::xattr::Blob, std::string_view>);

/// set() with a key/value referring to the Blob's own storage must work
/// even if the storage moves (remove() compacts it, growing reallocates)
TEST(XattrBlob, SetWithViewsIntoOwnStorage) {
    cb::xattr::Blob blob;
    blob.set("a", R"({"a":1})");
    blob.set("b", R"({"b":2})");

    // Value referring to own storage (another key)
    blob.set("c", blob.get("a"));
    EXPECT_EQ(R"({"a":1})"sv, blob.get("c"));

    // Value referring to its own (current) value: remove() moves it first
    blob.set("a", blob.get("a"));
    EXPECT_EQ(R"({"a":1})"sv, blob.get("a"));

    // Large enough to force a reallocation while value refers to the blob
    std::string big(4096, 'x');
    blob.set("big", "\"" + big + "\"");
    blob.set("copy", blob.get("big"));
    EXPECT_EQ("\"" + big + "\"", blob.get("copy"));

    // Key referring to own storage (the first key is "b" as "a" was
    // moved to the end when it was set again)
    const auto [key, value] = *blob.begin();
    ASSERT_EQ("b"sv, key);
    blob.set(key, R"({"new":true})");
    EXPECT_EQ(R"({"new":true})"sv, blob.get("b"));

    EXPECT_TRUE(cb::xattr::validate(blob.finalize()));
    EXPECT_EQ(R"({"a":1})"sv, blob.get("a"));
    EXPECT_EQ(R"({"a":1})"sv, blob.get("c"));
}

/// A view of the source buffer stays valid when the Blob is modified
TEST(XattrBlob, SetWithViewIntoSourceBuffer) {
    const auto doc = makeDocument();
    cb::xattr::Blob blob(doc);
    blob.set("copy", blob.get("_sync"));
    EXPECT_EQ(R"({"cas":"0xdeadbeefcafefeed"})"sv, blob.get("copy"));
    EXPECT_EQ(R"({"cas":"0xdeadbeefcafefeed"})"sv, blob.get("_sync"));
    EXPECT_EQ(makeDocument(), doc);
}
