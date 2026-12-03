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
#include <gsl/gsl-lite.hpp>
#include <nlohmann/json.hpp>
#include <platform/compress.h>
#include <xattr/blob.h>

#ifdef WIN32
#include <winsock2.h>
#else
#include <arpa/inet.h>
#endif
#include <algorithm>
#include <cstdint>
#include <stdexcept>

namespace cb::xattr {

Blob::Blob(const Blob& other) : allocator(other.blob) {
    use_allocator();
}

Blob::Blob(Blob&& other) noexcept {
    *this = std::move(other);
}

Blob& Blob::operator=(const Blob& other) {
    if (this != &other) {
        allocator = std::string{other.blob};
        use_allocator();
    }
    return *this;
}

Blob& Blob::operator=(Blob&& other) noexcept {
    if (this != &other) {
        if (other.owned) {
            // The string's data may move (small string optimization), so
            // refer to our own allocator after the move
            allocator = std::move(other.allocator);
            use_allocator();
        } else if (refers_to_own_storage(other.blob)) {
            // other refers to our storage; copy it before replacing it
            allocator = std::string{other.blob};
            use_allocator();
        } else {
            // other refers to the callers buffer; just refer to the same one
            allocator.clear();
            blob = other.blob;
            owned = false;
        }
        other.allocator.clear();
        other.blob = {};
        other.owned = false;
    }
    return *this;
}

Blob::Blob(std::string_view buffer, bool compressed) {
    assign(buffer, compressed);
}

Blob& Blob::assign(std::string_view buffer, bool compressed) {
    if (refers_to_own_storage(buffer)) {
        // The buffer refers to our own storage (e.g. a.assign(a.finalize()))
        // which is released below; operate on a copy and keep it.
        const std::string copy{buffer};
        assign(copy, compressed);
        make_writable();
        return *this;
    }

    blob = {};
    allocator = {};
    owned = false;

    if (buffer.empty()) {
        return *this;
    }

    if (compressed) {
        auto payload = cb::compression::inflateSnappy(
                buffer, std::numeric_limits<size_t>::max());
        if (!payload) {
            throw std::runtime_error(fmt::format(
                    "Blob::assign failed to inflate.  buffer.size:{}",
                    buffer.size()));
        }

        auto range = folly::StringPiece(payload->coalesce());
        auto size = cb::xattr::get_body_offset(range);
        Expects(size);

        allocator.assign(range.begin(), size);
        use_allocator();
        return *this;
    }

    // incoming data is not compressed, just get the size and refer to the
    // callers buffer (read-only). make_writable() creates a copy before
    // the first modification.
    blob = {buffer.data(), cb::xattr::get_body_offset(buffer)};
    return *this;
}

void Blob::make_writable() {
    if (!owned) {
        allocator = std::string{blob};
        use_allocator();
    }
}

std::string_view Blob::get(std::string_view key) const {
    try {
        size_t current = 4;
        while (current < blob.size()) {
            // Get the length of the next kv-pair
            const auto size = read_length(current);
            current += 4;
            if (size > key.size()) {
                // This may be the next key
                if (blob[current + key.size()] == '\0' &&
                    std::memcmp(blob.data() + current,
                                key.data(),
                                key.size()) == 0) {
                    // Yay this is the key!!!
                    const auto* value = blob.data() + current + key.size() + 1;
                    return {value, strlen(value)};
                }
                // jump to the next key!!
                current += size;
            } else {
                current += size;
            }
        }
    } catch (const std::out_of_range&) {
    }

    // Not found!
    return {};
}

void Blob::prune_keys(Type type) {
    try {
        size_t current = 4;
        while (current < blob.size()) {
            // Get the length of the next kv-pair
            const auto size = read_length(current);

            if ((type == Type::User && blob[current + 4] != '_') ||
                (type == Type::System && blob[current + 4] == '_')) {
                remove_segment(current, size + 4);
            } else {
                current += 4 + size;
            }
        }
    } catch (const std::out_of_range&) {
    }
}

void Blob::remove(std::string_view key) {
    // Locate the old value
    const auto old = get(key);
    if (old.empty()) {
        // it's not there
        return;
    }

    // there is no need to reallocate as we can just pack the buffer
    const auto offset = old.data() - blob.data() - 1 - key.size() - 4;
    const auto size = 4 + key.size() + 1 + old.size() + 1;

    remove_segment(offset, size);
}

bool Blob::refers_to_own_storage(std::string_view view) const {
    if (!owned || view.empty() || allocator.empty()) {
        return false;
    }
    // Compare as integers; relational compare of pointers into different
    // objects is unspecified
    const auto begin = reinterpret_cast<uintptr_t>(allocator.data());
    const auto end = begin + allocator.size();
    const auto vbegin = reinterpret_cast<uintptr_t>(view.data());
    const auto vend = vbegin + view.size();
    return vbegin < end && begin < vend;
}

void Blob::set(std::string_view key, std::string_view value) {
    if (refers_to_own_storage(key) || refers_to_own_storage(value)) {
        // remove() and append_kvpair() move (and may reallocate) our
        // storage, which would invalidate the key and value. Operate on
        // copies instead.
        const std::string k{key};
        const std::string v{value};
        set(k, v);
        return;
    }

    remove(key);
    if (!value.empty()) {
        append_kvpair(key, value);
    }
}

void Blob::grow_buffer(uint32_t size) {
    make_writable();
    if (allocator.size() < size) {
        allocator.resize(size);
        use_allocator();
    }
}

void Blob::write_kvpair(size_t offset,
                        std::string_view key,
                        std::string_view value) {
    make_writable();
    // offset points to where we want to inject the value
    write_length(offset, uint32_t(key.size() + 1 + value.size() + 1));
    offset += 4;
    std::ranges::copy(key, allocator.data() + offset);
    offset += key.size();
    allocator[offset++] = '\0';
    std::ranges::copy(value, allocator.data() + offset);
    offset += value.size();
    allocator[offset++] = '\0';
    write_length(0, uint32_t(allocator.size() - 4));
}

void Blob::append_kvpair(std::string_view key, std::string_view value) {
    auto offset = blob.size();
    if (offset == 0) {
        offset += 4;
    }

    const auto needed = offset + 4 + // length byte
                        key.size() + 1 + // zero terminated key
                        value.size() + 1; // zero terminated value

    grow_buffer(gsl::narrow<uint32_t>(needed));
    write_kvpair(offset, key, value);
}

void Blob::remove_segment(const size_t offset, const size_t size) {
    make_writable();
    allocator.erase(offset, size);
    if (allocator.size() == 4) {
        // the last xattr removed... we could just nuke it..
        allocator.clear();
    }
    use_allocator();

    if (!allocator.empty()) {
        write_length(0, gsl::narrow<uint32_t>(allocator.size()) - 4);
    }
}

void Blob::write_length(size_t offset, uint32_t value) {
    make_writable();
    if (offset + 4 > allocator.size()) {
        throw std::out_of_range("Blob::write_length: Access to " +
                                std::to_string(offset) +
                                " is outside the legal range of [0, " +
                                std::to_string(allocator.size() - 1) + "]");
    }

    auto* ptr = reinterpret_cast<uint32_t*>(allocator.data() + offset);
    *ptr = htonl(value);
}

uint32_t Blob::read_length(size_t offset) const {
    if (offset + 4 > blob.size()) {
        throw std::out_of_range("Blob::read_length: Access to " +
                                std::to_string(offset) +
                                " is outside the legal range of [0, " +
                                std::to_string(blob.size() - 1) + "]");
    }

    const auto* ptr = reinterpret_cast<const uint32_t*>(blob.data() + offset);
    return ntohl(*ptr);
}

size_t Blob::get_xattrs_size(Type type) const {
    // special case.. there are no xattr's
    if (blob.empty()) {
        return 0;
    }

    // The global length field should be calculated as part of the
    // system xattr's
    size_t ret = 4;
    try {
        size_t current = 4;
        while (current < blob.size()) {
            // Get the length of the next kv-pair
            const auto size = read_length(current);

            switch (type) {
            case Type::System:
                if (blob[current + 4] == '_') {
                    ret += size + 4;
                }
                break;
            case Type::User:
                if (blob[current + 4] != '_') {
                    ret += size + 4;
                }
                break;
            }

            current += 4 + size;
        }
    } catch (const std::out_of_range&) {
    }

    return ret;
}

size_t Blob::get_system_size() const {
    return get_xattrs_size(Type::System);
}

size_t Blob::get_user_size() const {
    return get_xattrs_size(Type::User);
}

nlohmann::json Blob::to_json() const {
    nlohmann::json ret;
    try {
        size_t current = 4;
        while (current < blob.size()) {
            // Get the length of the next kv-pair
            const auto size = read_length(current);
            current += 4;

            const auto* ptr = blob.data() + current;
            ret[ptr] = nlohmann::json::parse(ptr + strlen(ptr) + 1);

            current += size;
        }
    } catch (const std::out_of_range&) {
    }

    return ret;
}

std::string Blob::to_string() const {
    std::string ret;
    ret.reserve(blob.size());
    ret.push_back('{');
    size_t current = 4;
    while (current < blob.size()) {
        // Get the length of the next kv-pair
        const auto size = read_length(current);
        current += 4;

        const auto* ptr = blob.data() + current;
        fmt::format_to(std::back_inserter(ret),
                       R"("{}":{},)",
                       ptr,
                       ptr + strlen(ptr) + 1);
        current += size;
    }
    if (ret.back() == ',') {
        ret.pop_back();
    }
    ret.push_back('}');
    return ret;
}

} // namespace cb::xattr
