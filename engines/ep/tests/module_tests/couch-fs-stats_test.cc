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

#include "file_ops_tracker.h"
#include "kvstore/couch-kvstore/couch-fs-stats.h"
#include "kvstore/kvstore.h"
#include "programs/engine_testapp/mock_server.h"
#include "tests/wrapped_fileops_test.h"
#include <folly/portability/GTest.h>

#include <array>
#include <cstring>
#include <span>
#include <string>

class TestStatsOps : public StatsOps {
public:
    explicit TestStatsOps(FileOpsInterface* ops)
        : StatsOps(_stats, FileOpsTracker::instance(), *ops), wrapped_ops(ops) {
    }

    couch_file_handle constructor(couchstore_error_info_t *errinfo) override {
            FileOpsInterface* orig_ops = wrapped_ops.get();
            auto* sf = new StatFile(orig_ops,
                                        orig_ops->constructor(errinfo),
                                        0);
        return reinterpret_cast<couch_file_handle>(sf);
    }

    const FileStats& getStats() const {
        return _stats;
    }

protected:
    FileStats _stats;
    std::unique_ptr<FileOpsInterface> wrapped_ops;
};

int main() {
    initialize_time_functions(get_mock_server_api()->core);
    return RUN_ALL_TESTS();
}

using WrappedOpsImplementation = testing::Types<TestStatsOps>;

INSTANTIATE_TYPED_TEST_SUITE_P(CouchstoreOpsTest,
                               WrappedOpsTest,
                               WrappedOpsImplementation);

INSTANTIATE_TYPED_TEST_SUITE_P(CouchstoreOpsTest,
                               UnbufferedWrappedOpsTest,
                               WrappedOpsImplementation);

GTEST_ALLOW_UNINSTANTIATED_PARAMETERIZED_TEST(BufferedWrappedOpsTest);

/**
 * In-memory FileOpsInterface recording which of the I/O methods were
 * called, used to verify that StatsOps forwards vectored I/O as vectored
 * calls (instead of the FileOpsInterface default implementation which
 * splits them into pread() / pwrite() calls).
 */
class RecordingFileOps : public FileOpsInterface {
public:
    couch_file_handle constructor(couchstore_error_info_t*) override {
        return reinterpret_cast<couch_file_handle>(this);
    }
    couchstore_error_t open(couchstore_error_info_t*,
                            couch_file_handle*,
                            const char*,
                            int) override {
        return COUCHSTORE_SUCCESS;
    }
    couchstore_error_t close(couchstore_error_info_t*,
                             couch_file_handle) override {
        return COUCHSTORE_SUCCESS;
    }
    ssize_t pread(couchstore_error_info_t*,
                  couch_file_handle,
                  void*,
                  size_t,
                  cs_off_t) override {
        ++preadCalls;
        return COUCHSTORE_ERROR_READ;
    }
    ssize_t pwrite(couchstore_error_info_t*,
                   couch_file_handle,
                   const void*,
                   size_t,
                   cs_off_t) override {
        ++pwriteCalls;
        return COUCHSTORE_ERROR_WRITE;
    }
    ssize_t preadv(couchstore_error_info_t*,
                   couch_file_handle,
                   const iovec* iov,
                   int iovcnt,
                   cs_off_t offset) override {
        ++preadvCalls;
        size_t done = 0;
        for (const auto& segment : std::span(iov, iovcnt)) {
            std::memcpy(segment.iov_base,
                        data.data() + offset + done,
                        segment.iov_len);
            done += segment.iov_len;
        }
        return ssize_t(done);
    }
    ssize_t pwritev(couchstore_error_info_t*,
                    couch_file_handle,
                    const iovec* iov,
                    int iovcnt,
                    cs_off_t offset) override {
        ++pwritevCalls;
        size_t done = 0;
        for (const auto& segment : std::span(iov, iovcnt)) {
            data.resize(std::max(data.size(),
                                 size_t(offset) + done + segment.iov_len));
            std::memcpy(data.data() + offset + done,
                        segment.iov_base,
                        segment.iov_len);
            done += segment.iov_len;
        }
        return ssize_t(done);
    }
    cs_off_t goto_eof(couchstore_error_info_t*, couch_file_handle) override {
        return cs_off_t(data.size());
    }
    couchstore_error_t sync(couchstore_error_info_t*,
                            couch_file_handle) override {
        return COUCHSTORE_SUCCESS;
    }
    couchstore_error_t advise(couchstore_error_info_t*,
                              couch_file_handle,
                              cs_off_t,
                              cs_off_t,
                              couchstore_file_advice_t) override {
        return COUCHSTORE_SUCCESS;
    }
    void destructor(couch_file_handle) override {
    }

    std::string data;
    size_t preadCalls = 0;
    size_t pwriteCalls = 0;
    size_t preadvCalls = 0;
    size_t pwritevCalls = 0;
};

/**
 * Verify that StatsOps forwards preadv() and pwritev() to the wrapped ops
 * as single vectored calls, and accounts for each of them as a single
 * read / write of the total size.
 */
TEST(StatsOpsTest, VectoredIoIsForwarded) {
    auto* recording = new RecordingFileOps;
    TestStatsOps ops(recording); // takes ownership of recording
    couchstore_error_info_t errinfo{};
    auto* handle = ops.constructor(&errinfo);
    ASSERT_EQ(COUCHSTORE_SUCCESS, ops.open(&errinfo, &handle, "unused", 0));

    std::string hello = "hello ";
    std::string world = "world";
    std::array<iovec, 2> output{
            {{hello.data(), hello.size()}, {world.data(), world.size()}}};
    EXPECT_EQ(11,
              ops.pwritev(
                      &errinfo, handle, output.data(), int(output.size()), 0));
    EXPECT_EQ("hello world", recording->data);

    std::string first(5, '\0');
    std::string second(6, '\0');
    std::array<iovec, 2> input{
            {{first.data(), first.size()}, {second.data(), second.size()}}};
    EXPECT_EQ(11,
              ops.preadv(&errinfo, handle, input.data(), int(input.size()), 0));
    EXPECT_EQ("hello", first);
    EXPECT_EQ(" world", second);

    // Forwarded as vectored calls
    EXPECT_EQ(1, recording->pwritevCalls);
    EXPECT_EQ(1, recording->preadvCalls);
    EXPECT_EQ(0, recording->pwriteCalls);
    EXPECT_EQ(0, recording->preadCalls);

    // And accounted for as a single read and a single write
    auto* fhStats = ops.get_stats(handle);
    ASSERT_NE(nullptr, fhStats);
    EXPECT_EQ(1, fhStats->getReadCount());
    EXPECT_EQ(1, fhStats->getWriteCount());
    EXPECT_EQ(11, fhStats->getWriteBytes());

    const auto& stats = ops.getStats();
    EXPECT_EQ(11, stats.totalBytesRead);
    EXPECT_EQ(11, stats.totalBytesWritten);
    EXPECT_EQ(1, stats.readSizeHisto.getValueCount());
    EXPECT_EQ(1, stats.writeSizeHisto.getValueCount());

    EXPECT_EQ(COUCHSTORE_SUCCESS, ops.close(&errinfo, handle));
    ops.destructor(handle);
}
