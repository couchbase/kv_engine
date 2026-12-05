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

#include <nlohmann/json_fwd.hpp>
#include <xattr/utils.h>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

namespace cb::xattr {

/**
 * The cb::xattr::Blob is a class that provides easy access to the
 * binary format of the blob.
 *
 * A Blob never modifies the buffer it was created from. It starts out as a
 * read-only view of that buffer, and makes a private copy of the xattrs the
 * first time it is modified (copy-on-write). The buffer passed in is often
 * the value stored in the HashTable, which is shared with the Checkpoint and
 * DCP streams, so it must never change (see MB-25938, MB-41944, MB-41989 and
 * MB-75616).
 *
 * The buffer must stay valid (and unchanged) as long as the Blob refers to
 * it; that is until the Blob is destroyed, reassigned or modified.
 *
 * Aliasing: The views returned by get(), finalize(), data() and the
 * iterator refer to the Blob's current content. Until the Blob is
 * modified (and for an uncompressed buffer) that is the caller's buffer,
 * so they may alias the buffer passed in. After a modification they refer
 * to the Blob's own storage, and they are invalidated by the next
 * modification and when the Blob is destroyed or reassigned. If the
 * buffer passed in may change (or be freed) copy what you need first.
 */
class Blob {
public:
    /// Create an empty Blob
    Blob() = default;

    /**
     * Create a Blob to operate on the given buffer. Note that the buffer
     * *MUST* be a valid xattr encoded buffer (if not you WILL crash!)
     *
     * The buffer is never modified. The Blob makes a private copy of the
     * xattrs before the first modification.
     *
     * @param buffer the buffer containing the current encoded blob
     * @param compressed if the buffer contains snappy data, we will decompress
     */
    explicit Blob(std::string_view buffer, bool compressed = false);

    /// The Blob refers to the buffer: refuse a temporary std::string which
    /// would be destroyed while the Blob still refers to it.
    template <typename T>
        requires std::same_as<std::remove_cvref_t<T>, std::string> &&
                         (!std::is_lvalue_reference_v<T>)
    explicit Blob(T&& buffer, bool compressed = false) = delete;

    /// Create a (deep) copy of the Blob (allocate a new backing store)
    Blob(const Blob& other);
    Blob(Blob&& other) noexcept;
    Blob& operator=(const Blob& other);
    Blob& operator=(Blob&& other) noexcept;

    /**
     * Replace the contents of the Blob with the given buffer.
     *
     * If the incoming buffer is snappy compressed, it must contain a
     * compressed xattr value. The buffer is never modified (see the
     * constructor).
     *
     * @param buffer an existing buffer to use
     * @param compressed the buffer contains snappy compressed data
     */
    Blob& assign(std::string_view buffer, bool compressed);
    /// Refuse a temporary std::string (see the constructor)
    template <typename T>
        requires std::same_as<std::remove_cvref_t<T>, std::string> &&
                         (!std::is_lvalue_reference_v<T>)
    Blob& assign(T&& buffer, bool compressed) = delete;

    /**
     * Get the value for a given key located in the blob
     *
     * @param key The key to look up
     * @return a buffer containing it's value. If not found the buffer length
     *         is 0
     */
    [[nodiscard]] std::string_view get(std::string_view key) const;

    /**
     * Remove a given key (and its value) from the blob.
     *
     * @param key The key to remove (may refer to the content of the Blob)
     */
    void remove(std::string_view key);

    /**
     * Set (add or replace) the given key with the specified value.
     *
     * The key and value may refer to the content of the Blob itself (for
     * instance a view returned by get()).
     *
     * @param key The key to set
     * @param value The new value for the key
     */
    void set(std::string_view key, std::string_view value);

    void prune_user_keys() {
        prune_keys(Type::User);
    }

    void prune_system_keys() {
        prune_keys(Type::System);
    }

    /// Check if the blob contains any user keys
    [[nodiscard]]
    bool has_user_keys() const {
        // If the blob is empty the size is reported as 0 bytes.
        // otherwise a Blob section user (or system) would be at least
        // 4 bytes (the length field for the Blob). Any *actual* user
        // keys would make the size larger than 4 bytes.
        return get_user_size() > 4;
    }

    /**
     * Finalize the buffer and return it's content.
     *
     * We're currently keeping the blob finalized at all times so
     * we can return the content
     *
     * @return the encoded blob. Note that this may alias the buffer the
     *         Blob was created from (see the class description)
     */
    [[nodiscard]] std::string_view finalize() const {
        return {blob.data(), blob.size()};
    }

    /**
     * Get the size of the system xattrs located in the blob
     */
    [[nodiscard]] size_t get_system_size() const;

    /**
     * Get the size of the user xattrs located in the blob
     */
    [[nodiscard]] size_t get_user_size() const;

    /**
     * Get pointer to the xattr data (raw data, including the len word)
     */
    [[nodiscard]] const char* data() const {
        return blob.data();
    }

    /**
     * Get the current size of the Blob
     */
    [[nodiscard]] size_t size() const {
        return blob.size();
    }

    /// Get a JSON representation of the xattrs
    [[nodiscard]] nlohmann::json to_json() const;

    /// Get a JSON representation of the xattrs. If the use case would be
    /// something like: to_json().dump() building the JSON object would
    /// need to parse all values which could be relatively expensive.
    [[nodiscard]] std::string to_string() const;

    class iterator {
    public:

        iterator(const Blob& blob, size_t c)
            : blob(blob), current(c) {
        }

        iterator& operator++() {
            // Don't increment past the end
            if (current == blob.blob.size()) {
                return *this;
            }

            const auto size = blob.read_length(current);
            current += size;
            current += 4;

            // We're past the end, make this iterator match end()
            if (current > blob.blob.size()) {
                current = blob.blob.size();
            }
            return *this;
        }

        iterator operator++(int) {
            auto rv = *this;
            ++*this;
            return rv;
        }

        std::pair<std::string_view, std::string_view> operator*() const {
            const auto* ptr = blob.blob.data() + current + 4;
            const auto keylen = strlen(ptr);
            std::string_view key{ptr, keylen};
            ptr += (keylen + 1);
            std::string_view value{ptr, strlen(ptr)};
            return {key, value};
        }

        friend bool operator==(const iterator&, const iterator&);
        friend bool operator!=(const iterator&, const iterator&);

        const Blob& blob;
        size_t current;
    };

    [[nodiscard]] iterator begin() const {
        if (blob.empty()) {
            return end();
        }
        return {*this, 4};
    }

    [[nodiscard]] iterator end() const {
        return {*this, blob.size()};
    }

protected:
    /**
     * Make sure that the Blob holds its own (writable) copy of the xattrs
     * before it gets modified. All methods modifying the content must call
     * this method first.
     */
    void make_writable();

    /**
     * Expand the buffer and write the kv-pair at the end of the buffer
     *
     * @param key The key to append
     * @param value The value to store with the key
     */
    void append_kvpair(std::string_view key, std::string_view value);

    /**
     * Write a kv-paid at the given offset
     *
     * @param offset The offset into the buffer to store the kv-pair
     * @param key The key to insert
     * @param value The value to insert
     */
    void write_kvpair(size_t offset,
                      std::string_view key,
                      std::string_view value);

    /**
     * Get the length stored at the given offset
     *
     * @param offset the offset into the buffer
     * @return the 32 bit value stored at that offset
     * @throw std::out_of_range if we ended up outside the legal range
     */
    [[nodiscard]] uint32_t read_length(size_t offset) const;

    /**
     * Write a length in network byte order stored at a given location
     *
     * @param offset The offset into the buffer to store the length
     * @param value The value to store
     */
    void write_length(size_t offset, uint32_t value);

    /**
     * Grow the internal buffer so it is (at least) size bytes
     *
     * @param size the minimum number of bytes needed
     */
    void grow_buffer(uint32_t size);

    /**
     * Remove a segment within the blob starting at offset and spans
     * size bytes.
     *
     * @param offset The start offset we want to remove
     * @param size The number of bytes we want to remove
     */
    void remove_segment(size_t offset, size_t size);

private:
    enum class Type : uint8_t { System, User };

    /// prune all keys of a given type
    void prune_keys(Type scope);

    /**
     * Get the size of the specific category of Xattrs located in the blob
     */
    [[nodiscard]] size_t get_xattrs_size(Type type) const;

    /// Does the view refer to (overlap with) our own storage?
    [[nodiscard]] bool refers_to_own_storage(std::string_view view) const;

    /// Let blob refer to the content of allocator (which we own)
    void use_allocator() {
        owned = true;
        blob = allocator;
    }

    /// The current content of the blob. Refers to allocator if owned is
    /// set, otherwise to the (read-only) buffer provided by the caller.
    std::string_view blob;

    /// Our own copy of the blob (only used when owned is set)
    std::string allocator;

    /// Set when blob refers to allocator, and we may modify the content
    bool owned = false;
};

inline bool operator==(const Blob::iterator& lhs, const Blob::iterator& rhs) {
    return lhs.current == rhs.current;
}

inline bool operator!=(const Blob::iterator& lhs, const Blob::iterator& rhs) {
    return !(lhs == rhs);
}

} // namespace cb::xattr
