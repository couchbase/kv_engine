/*
 *     Copyright 2024-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */

#pragma once
#include <memcached/engine_error.h>
#include <nlohmann/json_fwd.hpp>
#include <platform/file_sink.h>
#include <platform/io_hint.h>
#include <platform/json_log.h>
#include <platform/token_bucket_rate_limiter.h>
#include <spdlog/spdlog.h>
#include <filesystem>

class MemcachedConnection;
class BinprotGenericCommand;

namespace cb::snapshot {
struct FileInfo;

/**
 * Limits how often progress is logged while downloading a file.
 *
 * The file is split into max_logs equally sized intervals and shouldLog()
 * returns true only the first time an offset within each interval is seen.
 * This bounds the number of log messages per file to max_logs regardless of
 * the file size (and the number of fragments needed to download it).
 */
class DownloadProgressLogLimiter {
public:
    /**
     * @param size the total size of the file being downloaded
     * @param max_logs the maximum number of times shouldLog() returns true
     */
    explicit DownloadProgressLogLimiter(std::size_t size,
                                        std::size_t max_logs = 10);

    /**
     * Check if progress should be logged for the provided offset.
     *
     * @param offset the current download offset (must be less than size)
     * @return true if the offset is in an interval which has not yet been
     *         logged
     */
    bool shouldLog(std::size_t offset);

protected:
    /// The number of bytes in each logging interval
    const std::size_t interval;
    /// The offset at (or beyond) which the next log message is due
    std::size_t next_log_offset{0};
};

/**
 * The file downloader class is responsible for downloading files over
 * the MCBP protocol by using GetFileFragment opcode.
 *
 * The primary motivation for this class is because the client object
 * we use spool the entire packet in memory we would like to bypass
 * that and instead write the data to the disk as it arrives over the
 * network. On Linux we may utilize "splice" and copy the pages directly
 * from the socket to the file.
 *
 * Unfortunately if we're using TLS we (at least now) need to use the
 * client instance and copy chunk by chunk.
 */
class FileDownloader {
public:
    FileDownloader() = delete;
    virtual ~FileDownloader() = default;

    /**
     * Create an instance of the FileDownloader objects
     *
     * @param connection The connection to the server to fetch the files
     *                   from
     * @param directory destination directory for the file
     * @param uuid the uuid for the the snapshot the file belongs to
     * @param fsync_interval the number of bytes between each call to fsync()
     * @param write_size the number of bytes to write in each chunk
     * @param checksum_length the number of bytes to checksum as data is read (0
     * disables checksumming)
     * @param allow_fail_fast Allow to fail fast if there isn't disk space to
     * download the file. If false, the downloader will try to download the file
     * and only fail if the download fails due to lack of disk space. This is
     * not a guarantee that the download will fail if there isn't enough disk
     * space, but it can help in some cases to avoid downloading large files
     * when we already know there isn't enough disk space.
     * @param error_sink_write_size the number of bytes to write to the error
     * sink when an error occurs. If not set, the error sink will not be used
     * @param log_callback a callback function to add information to the log
     * @param stats_collect_callback a callback function for stat collection
     * @param get_throttle_rate a callback function for obtaining the throttling
     * rate (value is bytes and will set bytes per second). 0 disables throttle.
     * If write_size is configured larger than the returned throttle_rate, then
     * throttling will cap at write_size. I.e. the actual value used for
     * throttling is max(throttle_rate, write_size) (when throttle_rate is >0).
     */
    FileDownloader(std::unique_ptr<MemcachedConnection> connection,
                   std::filesystem::path directory,
                   std::string uuid,
                   std::size_t fsync_interval,
                   std::size_t write_size,
                   std::size_t checksum_length,
                   bool allow_fail_fast,
                   std::optional<std::size_t> error_sink_write_size,
                   std::function<void(spdlog::level::level_enum,
                                      std::string_view,
                                      cb::logger::Json json)> log_callback,
                   std::function<void(std::size_t)> stats_collect_callback,
                   std::function<std::size_t()> get_throttle_rate,
                   cb::io::IoHint io_hint);
    /**
     * Download the file provided in the meta section
     *
     * @param meta The meta information describing the file to download
     * @return error code indicating the result of the operation
     */
    cb::engine_errc download(const FileInfo& meta) const;

protected:
    /**
     * Validate the checksum for the provided file as match the checksum
     * in the provided meta.
     *
     * @param file the file to check
     * @param meta the metadata for the file (size and checksum)
     * @return true if the file match the checksum, false otherwise
     */
    bool validateChecksum(const std::filesystem::path& file,
                          const FileInfo& meta) const;

    /**
     * Open a file stream for appending for the provided path and create
     * any missing directories
     *
     * @param filename the path to open
     * @return a FILE stream (always)
     * @throws std::exception if an error occurs (either failing to create
     *         directories or opening the file)
     */
    std::unique_ptr<cb::io::FileSink> openFile(
            const std::filesystem::path& filename) const;

    /**
     * Acquires "bytes" worth of tokens from the static throttle, blocking if
     * not enough tokens are available.
     *
     * If throttling is enabled then downloading will be capped at the
     * throttle_rate (in bytes per second).
     *
     * @param bytes how many bytes are being processed
     */
    void throttleAcquire(size_t bytes) const;

    /// The connection to the server used to fetch the files from
    std::unique_ptr<MemcachedConnection> connection;
    /// The directory where the files should be written to
    const std::filesystem::path directory;
    /// The uuid for the snapshot
    const std::string uuid;
    /// The number of bytes between each call to fsync()
    const std::size_t fsync_interval;
    /// The number of bytes to write in each chunk
    const std::size_t write_size;

    /// Allow to fail fast if there isn't disk space to download the file. If
    /// false, the downloader will try to download the file and only fail if the
    /// download fails due to lack of disk space. This is not a guarantee that
    /// the download will fail if there isn't enough disk space, but it can help
    /// in some cases to avoid downloading large files when we already know
    /// there isn't enough disk space.
    const bool allow_fail_fast;
    /// Used for unit testing to simulate an error during the download after
    /// writing a certain amount of data. If not set, the error sink will not be
    /// used
    const std::optional<std::size_t> error_sink_write_size;

    /// The number of bytes to checksum as data is read (0 disables
    /// checksumming)
    const std::size_t checksum_length{0};

    /// The callback method to log information
    const std::function<void(
            spdlog::level::level_enum, std::string_view, cb::logger::Json json)>
            log_callback;
    /// The callback method to log progress
    const std::function<void(std::size_t)> stats_collect_callback;
    /// The callback to get the throttle rate (bytes per second, 0 disables)
    const std::function<std::size_t()> get_throttle_rate;
    /// The IO hint to use for the file operations writing the file
    const cb::io::IoHint io_hint;
};
} // namespace cb::snapshot
