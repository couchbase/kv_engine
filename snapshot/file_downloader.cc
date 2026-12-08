/*
 *     Copyright 2024-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */

#include "file_downloader.h"
#include "manifest.h"

#include <cbcrypto/digest.h>
#include <fmt/format.h>
#include <nlohmann/json.hpp>
#include <platform/json_log_conversions.h>
#include <protocol/connection/client_mcbp_commands.h>
#include <cstdio>
#include <filesystem>

using namespace spdlog::level;

namespace cb::snapshot {
/**
 * Calculate the interval size so that [0, size) is split into at most
 * max_logs intervals (rounding up so that size / interval < max_logs).
 */
static std::size_t calculateLogInterval(std::size_t size,
                                        std::size_t max_logs) {
    max_logs = std::max(std::size_t{1}, max_logs);
    return std::max(std::size_t{1}, (size + max_logs - 1) / max_logs);
}

DownloadProgressLogLimiter::DownloadProgressLogLimiter(std::size_t size,
                                                       std::size_t max_logs)
    : interval(calculateLogInterval(size, max_logs)) {
}

bool DownloadProgressLogLimiter::shouldLog(std::size_t offset) {
    if (offset < next_log_offset) {
        return false;
    }
    next_log_offset = (offset / interval + 1) * interval;
    return true;
}

FileDownloader::FileDownloader(
        std::unique_ptr<MemcachedConnection> connection,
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
        const cb::io::IoHint io_hint)
    : connection(std::move(connection)),
      directory(std::move(directory)),
      uuid(std::move(uuid)),
      fsync_interval(fsync_interval),
      write_size(write_size),
      allow_fail_fast(allow_fail_fast),
      error_sink_write_size(error_sink_write_size),
      checksum_length(checksum_length),
      log_callback(std::move(log_callback)),
      stats_collect_callback(std::move(stats_collect_callback)),
      get_throttle_rate(std::move(get_throttle_rate)),
      io_hint(io_hint) {
    // Empty
}

cb::engine_errc FileDownloader::download(const FileInfo& meta) const {
    const auto download_start = std::chrono::steady_clock::now();

    std::size_t size = meta.size;

    std::filesystem::path local = directory / meta.path;
    if (local.has_parent_path()) {
        create_directories(local.parent_path());
    }
    std::size_t offset = 0;

    std::optional<std::chrono::steady_clock::duration> existingChecksumDuration;
    if (exists(local)) {
        offset = file_size(local);
        if (size == offset) {
            const auto start_checksum = std::chrono::steady_clock::now();
            const auto checksumOk = validateChecksum(local, meta);
            const auto checksum_end = std::chrono::steady_clock::now();
            existingChecksumDuration = checksum_end - start_checksum;
            if (checksumOk) {
                // we already have the file
                log_callback(info,
                             "Skipping file; already downloaded",
                             {{"path", meta.path.string()}, {"size", size}});
                return cb::engine_errc::success;
            }
            // Checksum error.. Remove the file and try again
            remove(local);
        }
    }

    if (allow_fail_fast) {
        std::error_code ec;
        const auto space_info = std::filesystem::space(local.parent_path(), ec);
        if (!ec) {
            if (space_info.available < size) {
                log_callback(warn,
                             "Not enough disk space to download file",
                             {{"path", meta.path.string()},
                              {"size", size},
                              {"available_space", space_info.available}});
                return cb::engine_errc::too_big;
            }
        }
    }

    auto sink = openFile(local);
    nlohmann::json file_meta{{"id", meta.id}};
    const auto file_download_start = std::chrono::steady_clock::now();
    DownloadProgressLogLimiter log_limiter(size);
    while (offset < size) {
        std::size_t chunk = size - offset;
        // When checksumming, it must not exceed the chunk size
        const std::size_t chunk_checksum_length =
                std::min(std::max(std::size_t{0}, checksum_length), chunk);
        file_meta["offset"] = std::to_string(offset);
        file_meta["length"] = std::to_string(chunk);
        if (log_limiter.shouldLog(offset)) {
            log_callback(
                    info,
                    "Request fragment",
                    {{"uuid", uuid},
                     {"path", meta.path.string()},
                     {"chunk", file_meta},
                     {"chunk_checksum_length", chunk_checksum_length},
                     {"progress", fmt::format("{}%", offset * 100 / size)}});
        }
        offset += connection->getFileFragment(
                uuid,
                meta.id,
                offset,
                chunk,
                chunk_checksum_length,
                write_size,
                sink.get(),
                stats_collect_callback,
                [this](std::size_t bytes) { throttleAcquire(bytes); });
    }
    sink->close();
    const auto file_download_end = std::chrono::steady_clock::now();
    const auto start_checksum = file_download_end;
    const auto checksumOk = validateChecksum(local, meta);
    const auto checksum_end = std::chrono::steady_clock::now();

    if (!checksumOk) {
        log_callback(
                warn,
                "Fetch file complete invalid checksum",
                {{"uuid", uuid},
                 {"path", meta.path.string()},
                 {"duration", checksum_end - download_start},
                 {"file_download_duration",
                  file_download_end - file_download_start},
                 {"checksum_duration", checksum_end - start_checksum},
                 {"existing_checksum_duration", existingChecksumDuration},
                 {"size", size},
                 {"throughput",
                  cb::calculateThroughput(
                          size, file_download_end - file_download_start)}});
        remove(local);
        return cb::engine_errc::checksum_mismatch;
    }

    log_callback(info,
                 "Fetch file complete",
                 {{"uuid", uuid},
                  {"path", meta.path.string()},
                  {"duration", checksum_end - download_start},
                  {"file_download_duration",
                   file_download_end - file_download_start},
                  {"checksum_duration", checksum_end - start_checksum},
                  {"existing_checksum_duration", existingChecksumDuration},
                  {"size", size},
                  {"throughput",
                   cb::calculateThroughput(
                           size, file_download_end - file_download_start)}});
    return cb::engine_errc::success;
}

bool FileDownloader::validateChecksum(const std::filesystem::path& file,
                                      const FileInfo& meta) const {
    if (meta.sha512.empty()) {
        return true;
    }

    try {
        auto generated = cb::crypto::sha512sum(file, meta.size);
        if (meta.sha512 == generated) {
            return true;
        }
        log_callback(warn,
                     "File checksum failed",
                     {{"path", file.string()},
                      {"expected", meta.sha512},
                      {"calculated", generated}});
    } catch (const std::exception& e) {
        log_callback(warn,
                     "Failed to calculate SHA-512",
                     {{"path", file.string()}, {"error", e.what()}});
    }
    return false;
}

std::unique_ptr<cb::io::FileSink> FileDownloader::openFile(
        const std::filesystem::path& filename) const {
    if (filename.has_parent_path() && !exists(filename.parent_path())) {
        create_directories(filename.parent_path());
    }

    if (!error_sink_write_size.has_value()) {
        return std::make_unique<cb::io::FileSink>(
                filename,
                cb::io::FileSink::Mode::Append,
                fsync_interval,
                io_hint);
    }

    class ErrorSink : public cb::io::FileSink {
    public:
        ErrorSink(std::filesystem::path path,
                  std::size_t fsync_interval,
                  std::size_t error_sink_write_size,
                  cb::io::IoHint io_hint)
            : FileSink(path, Mode::Append, fsync_interval, io_hint),
              error_sink_write_size(error_sink_write_size) {
        }

        void sink(std::string_view data) override {
            if (getBytesWritten() + data.size() > error_sink_write_size) {
                throw std::runtime_error(fmt::format(
                        "Error sink write size of {} bytes exceeded",
                        error_sink_write_size));
            }
            FileSink::sink(data);
        }

    protected:
        const std::size_t error_sink_write_size;
    };

    return std::make_unique<ErrorSink>(
            filename, fsync_interval, *error_sink_write_size, io_hint);
}

void FileDownloader::throttleAcquire(size_t bytes) const {
    // Cap all downloads, so declare a static throttle object.
    static cb::TokenBucketRateLimiter<std::chrono::seconds> throttle;
    // Get the current throttle rate via callback
    auto rate = get_throttle_rate();
    if (rate == 0) {
        return;
    }
    // Ensure throttle_rate is at least write_size
    rate = std::max(rate, write_size);
    // And throttle to the rate
    throttle.acquire(bytes, rate);
}
} // namespace cb::snapshot
