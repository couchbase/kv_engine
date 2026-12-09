/*
 *     Copyright 2026-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */

#include "file_downloader.h"
#include "manifest.h"

#include <folly/ScopeGuard.h>
#include <folly/portability/GTest.h>
#include <platform/dirutils.h>
#include <protocol/connection/client_connection.h>

TEST(FileDownloaderTest, FailFastIfFileTooBig) {
    std::filesystem::path tmp = cb::io::mkdtemp("FileDownloaderTest");
    auto guard =
            folly::makeGuard([&tmp] { cb::io::rmrf(tmp.generic_string()); });

    cb::snapshot::FileDownloader downloader(
            {},
            tmp,
            "my-uuid",
            1024, // fsync interval
            1024, // write size
            0, // checksum
            true, // fail fast
            {}, // no error sink
            [](auto level, auto message, auto json) {
                EXPECT_EQ(level, spdlog::level::warn);
                EXPECT_EQ(message, "Not enough disk space to download file");
                EXPECT_TRUE(json.contains("path")) << json.dump();
                EXPECT_TRUE(json.contains("size")) << json.dump();
                EXPECT_TRUE(json.contains("available_space")) << json.dump();
            },
            [](auto bytes) {
                FAIL() << "Should not have called stats callback";
            },
            []() { return std::size_t{0}; },
            cb::io::IoHint::Normal);

    const auto space_info = std::filesystem::space(tmp);
    // Create a file info with size larger than the available space to trigger
    // the warning log and early return
    cb::snapshot::FileInfo info("file1", space_info.available + 1_GiB, 1);

    auto ret = downloader.download(info);
    EXPECT_EQ(cb::engine_errc::too_big, ret);
}

/// Count how many times shouldLog() returns true when downloading a file of
/// the given size using fragments of fragment_size bytes, starting at offset
static std::size_t countLogs(std::size_t size,
                             std::size_t fragment_size,
                             std::size_t offset = 0) {
    cb::snapshot::DownloadProgressLogLimiter limiter(size);
    std::size_t logs = 0;
    for (; offset < size; offset += fragment_size) {
        if (limiter.shouldLog(offset)) {
            ++logs;
        }
    }
    return logs;
}

TEST(DownloadProgressLogLimiterTest, LargeFileLogsAtMostTenTimes) {
    // 1 GiB file fetched in 1 MiB fragments would otherwise log 1024 times
    EXPECT_EQ(10, countLogs(1_GiB, 1_MiB));
    // Sizes which are not a multiple of the interval
    EXPECT_EQ(10, countLogs(1_GiB + 7, 1_MiB));
    EXPECT_EQ(10, countLogs(1_GiB - 7, 1_MiB));
    // Every byte as its own fragment
    EXPECT_EQ(10, countLogs(1001, 1));
}

TEST(DownloadProgressLogLimiterTest, FewFragmentsLogEveryFragment) {
    EXPECT_EQ(1, countLogs(1_MiB, 1_MiB));
    EXPECT_EQ(1, countLogs(1_MiB, 2_MiB));
    EXPECT_EQ(3, countLogs(3_MiB, 1_MiB));
    // Files smaller than the number of intervals
    EXPECT_EQ(1, countLogs(1, 1));
    EXPECT_EQ(5, countLogs(5, 1));
}

TEST(DownloadProgressLogLimiterTest, ResumedDownload) {
    // Resuming at 95% means only the final interval remains
    EXPECT_EQ(1, countLogs(1000, 1, 950));
    // Resuming half way logs the remaining 5 intervals
    EXPECT_EQ(5, countLogs(1000, 1, 500));
}

TEST(DownloadProgressLogLimiterTest, ZeroMaxLogsTreatedAsOne) {
    cb::snapshot::DownloadProgressLogLimiter limiter(100, 0);
    EXPECT_TRUE(limiter.shouldLog(0));
    EXPECT_FALSE(limiter.shouldLog(50));
    EXPECT_FALSE(limiter.shouldLog(99));
}
