/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *     Copyright 2020-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */

#include "../mock/mock_dcp_producer.h"
#include "../mock/mock_synchronous_ep_engine.h"
#include "dcp/backfill-manager.h"
#include "evp_store_single_threaded_test.h"

#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

using ::testing::_;
using ::testing::InSequence;
using ::testing::Invoke;
using ::testing::NiceMock;
using ::testing::Return;
using ::testing::Throw;

class GMockDCPBackfill : public DCPBackfillIface {
public:
    MOCK_METHOD0(run, backfill_status_t());
    MOCK_METHOD0(fail, void());
    MOCK_METHOD0(cancel, void());
    MOCK_METHOD1(setCreateMode, void(DCPBackfillCreateMode));
    MOCK_CONST_METHOD0(getVBucketId, Vbid());
    MOCK_METHOD0(shouldCancel, BackfillShouldCancelResult());
    MOCK_CONST_METHOD0(getUID, uint64_t());
};

class GMockBackfillTracker : public KVStoreScanTracker {
public:
    MOCK_METHOD1(canCreateBackfill, bool(size_t));
    MOCK_METHOD0(canCreateRangeScan, bool());
    MOCK_METHOD0(decrNumRunningBackfills, void());
    MOCK_METHOD0(decrNumRunningRangeScans, void());
};

class BackfillManagerTest : public SingleThreadedKVBucketTest {
protected:
    void SetUp() override {
        SingleThreadedKVBucketTest::SetUp();
        producer =
                std::make_shared<MockDcpProducer>(*engine,
                                                  cookie,
                                                  "BackfillManagerTest",
                                                  cb::mcbp::DcpOpenFlag::None,
                                                  false);
        backfillMgr =
                std::make_shared<BackfillManager>(*producer,
                                                  *engine->getKVBucket(),
                                                  backfillTracker,
                                                  "BackfillManagerTest",
                                                  engine->getConfiguration());
    }

    void TearDown() override {
        // Need to destroy engine & backfillManager objects before shutting
        // down ExecutorPool.
        backfillMgr.reset();
        producer.reset();
        SingleThreadedKVBucketTest::TearDown();
    }

    /**
     * For tests which are not interested in backfillTracker, configure it
     * to accept an arbitrary number of concurrent backfills.
     */
    void ignoreBackfillTracker() {
        EXPECT_CALL(backfillTracker, canCreateBackfill(_))
                .WillRepeatedly(Return(true));
        EXPECT_CALL(backfillTracker, decrNumRunningBackfills())
                .WillRepeatedly(Return());
    }

    GMockBackfillTracker backfillTracker;
    std::shared_ptr<MockDcpProducer> producer;
    std::shared_ptr<BackfillManager> backfillMgr;
};

/*
 * Check that active Backfills are scheduled in round-robin order
 * (0, 1, 2, 0, 1, 2, ...) until they complete.
 */
TEST_F(BackfillManagerTest, RoundRobin) {
    // Not interested in behaviour of backfillTracker for this test.
    ignoreBackfillTracker();

    auto backfill0 = std::make_unique<GMockDCPBackfill>();
    auto backfill1 = std::make_unique<GMockDCPBackfill>();
    auto backfill2 = std::make_unique<GMockDCPBackfill>();

    // Expectation - two backfills should be scheduled in turn while they
    // return backfill_success.
    {
        InSequence s;
        EXPECT_CALL(*backfill0, run())
                .WillOnce(Return(backfill_success))
                .RetiresOnSaturation();
        EXPECT_CALL(*backfill1, run())
                .WillOnce(Return(backfill_success))
                .RetiresOnSaturation();
        EXPECT_CALL(*backfill2, run())
                .WillOnce(Return(backfill_success))
                .RetiresOnSaturation();
        EXPECT_CALL(*backfill0, run())
                .WillOnce(Return(backfill_finished))
                .RetiresOnSaturation();
        EXPECT_CALL(*backfill1, run())
                .WillOnce(Return(backfill_finished))
                .RetiresOnSaturation();
        EXPECT_CALL(*backfill2, run())
                .WillOnce(Return(backfill_finished))
                .RetiresOnSaturation();
    }

    // Test: schedule both backfills, then instruct the backfill manager to
    // backfill 6 times.
    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr->schedule(std::move(backfill0)));
    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr->schedule(std::move(backfill1)));
    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr->schedule(std::move(backfill2)));
    backfillMgr->backfill();
    backfillMgr->backfill();
    backfillMgr->backfill();
    backfillMgr->backfill();
    backfillMgr->backfill();
    backfillMgr->backfill();
}

/*
 * MB-37680: Check that active backfills are scheduled in sequential order when
 * backfillOrder is set to Sequential.
 */
TEST_F(BackfillManagerTest, Sequential) {
    // Not interested in behaviour of backfillTracker for this test.
    ignoreBackfillTracker();

    auto backfill0 = std::make_unique<GMockDCPBackfill>();
    auto backfill1 = std::make_unique<GMockDCPBackfill>();
    auto backfill2 = std::make_unique<GMockDCPBackfill>();

    // Expectation - each Backfill should be run once (to initialise and
    // generate the snapshot_marker, then the first backfill should be run to
    // completion before the next one starts.
    //
    {
        InSequence s;

        // each backfill called once for snapshot_marker
        EXPECT_CALL(*backfill0, run())
                .WillOnce(Return(backfill_success))
                .RetiresOnSaturation();
        EXPECT_CALL(*backfill1, run())
                .WillOnce(Return(backfill_success))
                .RetiresOnSaturation();
        EXPECT_CALL(*backfill2, run())
                .WillOnce(Return(backfill_success))
                .RetiresOnSaturation();

        // then each one sequential until finished.
        EXPECT_CALL(*backfill0, run())
                .WillOnce(Return(backfill_success))
                .WillOnce(Return(backfill_finished))
                .RetiresOnSaturation();
        EXPECT_CALL(*backfill1, run())
                .WillOnce(Return(backfill_success))
                .WillOnce(Return(backfill_finished))
                .RetiresOnSaturation();
        EXPECT_CALL(*backfill2, run())
                .WillOnce(Return(backfill_success))
                .WillOnce(Return(backfill_finished))
                .RetiresOnSaturation();
    }

    // Test: schedule all backfills, then instruct the backfill manager to
    // backfill 9 times.
    backfillMgr->setBackfillOrder(BackfillManager::ScheduleOrder::Sequential);
    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr->schedule(std::move(backfill0)));
    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr->schedule(std::move(backfill1)));
    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr->schedule(std::move(backfill2)));
    for (int i = 0; i < 9; i++) {
        backfillMgr->backfill();
    }
}

static void testBackfillCreateMode(BackfillManager& backfillMgr,
                                   BackfillManager::ScheduleOrder order,
                                   DCPBackfillCreateMode expectedMode) {
    auto backfill = std::make_unique<NiceMock<GMockDCPBackfill>>();
    backfillMgr.setBackfillOrder(BackfillManager::ScheduleOrder::Sequential);

    InSequence s;
    EXPECT_CALL(*backfill, setCreateMode(DCPBackfillCreateMode::CreateOnly));
    EXPECT_CALL(*backfill, run()).WillOnce(Return(backfill_success));

    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr.schedule(std::move(backfill)));

    backfillMgr.backfill();
}

TEST_F(BackfillManagerTest, CreateModeForSequential) {
    // Not interested in behaviour of backfillTracker for this test.
    ignoreBackfillTracker();
    testBackfillCreateMode(*backfillMgr,
                           BackfillManager::ScheduleOrder::Sequential,
                           DCPBackfillCreateMode::CreateOnly);
}

TEST_F(BackfillManagerTest, CreateModeForRoundRobin) {
    // Not interested in behaviour of backfillTracker for this test.
    ignoreBackfillTracker();
    testBackfillCreateMode(*backfillMgr,
                           BackfillManager::ScheduleOrder::RoundRobin,
                           DCPBackfillCreateMode::CreateAndScan);
}

/**
 * Check that if BackfillTracker is full then BackfillManager correctly
 * puts scheduled Backfills into PendingQ, until space becomes available.
 */
TEST_F(BackfillManagerTest, BackfillTrackerFull) {
    auto backfill0 = std::make_unique<GMockDCPBackfill>();
    auto backfill1 = std::make_unique<GMockDCPBackfill>();

    // Configure expectations.
    // (Note: must configure all GMockDCPBackfill expectations before
    //  schedule() is called, as that takes ownership of the object).
    {
        InSequence s;
        // Calls to schedule() for the two backfills. BackfillManager should
        // check if it is allowed to add backfill to activeQ. backfill0 should
        // be allowed, backfill1 should not (and hence be put in pendingQ).
        EXPECT_CALL(backfillTracker, canCreateBackfill(_))
                .WillOnce(Return(true))
                .WillOnce(Return(false))
                .RetiresOnSaturation();

        // Next, when backfill() is called, it should again check if there are
        // items in pending queue (which there is 1), and if they they can be
        // moved to activeQ. Given backfill0 has not finished (and made space),
        // return false here.
        EXPECT_CALL(backfillTracker, canCreateBackfill(_))
                .WillOnce(Return(false))
                .RetiresOnSaturation();
        // backfill0 should be run now, we return success.
        EXPECT_CALL(*backfill0, run())
                .WillOnce(Return(backfill_success))
                .RetiresOnSaturation();

        // Second call to backfill() will again attempt to add the pending item
        // to activeQ. Again tracker denies it.
        EXPECT_CALL(backfillTracker, canCreateBackfill(_))
                .WillOnce(Return(false))
                .RetiresOnSaturation();
        // backfill0 should run a second time, we return finished.
        EXPECT_CALL(*backfill0, run())
                .WillOnce(Return(backfill_finished))
                .RetiresOnSaturation();
        // Upon backfill_finished, backfill manager should decrement the number
        // of actve/snoozing backfills.
        EXPECT_CALL(backfillTracker, decrNumRunningBackfills())
                .WillOnce(Return())
                .RetiresOnSaturation();

        // Third call to backfill() - the pending backfill1 should now be
        // allowed to be added to activeQ.
        EXPECT_CALL(backfillTracker, canCreateBackfill(_))
                .WillOnce(Return(true))
                .RetiresOnSaturation();
        // backfill1 should be run now.
        EXPECT_CALL(*backfill1, run())
                .WillOnce(Return(backfill_success))
                .RetiresOnSaturation();

        // Fourth call to backfill() - no items in pendingQ so no call to
        // backfilLTracker this fine; backfill1 should finish and decrment
        // active/snoozing backfills
        EXPECT_CALL(*backfill1, run())
                .WillOnce(Return(backfill_finished))
                .RetiresOnSaturation();
        EXPECT_CALL(backfillTracker, decrNumRunningBackfills())
                .WillOnce(Return())
                .RetiresOnSaturation();
    }

    // Test - schedule the two backfills - first should be added to active Q,
    // second to pending Q.
    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr->schedule(std::move(backfill0)));
    ASSERT_EQ(BackfillManager::ScheduleResult::Pending,
              backfillMgr->schedule(std::move(backfill1)));

    // Drive manager forward - see above expectations.
    backfillMgr->backfill();
    backfillMgr->backfill();
    backfillMgr->backfill();
    backfillMgr->backfill();
}

/**
 * Check that if BackfillManager is destroyed with Backfills in the
 * initializingQ, then it correctly notifies the backfill tracker when the
 * BackfillManager is destroyed.
 */
TEST_F(BackfillManagerTest, InitializingQNotifiesTrackerOnDtor) {
    auto backfill = std::make_unique<GMockDCPBackfill>();

    // Configure expectations.
    // (Note: must configure all GMockDCPBackfill expectations before
    //  schedule() is called, as that takes ownership of the object).
    {
        InSequence s;
        // Call to schedule() for the backfills. BackfillManager should
        // check if it is allowed to add backfill to initializingQ. Backfill
        // should be allowed, which increments tracker's count.
        EXPECT_CALL(backfillTracker, canCreateBackfill(_))
                .WillOnce(Return(true))
                .RetiresOnSaturation();

        // When BackfillManager is destroyed, the incomplete backfill in
        // initializingQ should be decremented in the tracker.
        EXPECT_CALL(backfillTracker, decrNumRunningBackfills())
                .WillOnce(Return())
                .RetiresOnSaturation();
    }

    // Setup: schedule a single backfill.
    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr->schedule(std::move(backfill)));

    // Test: Destroy the backfill manager while backfill still in initializingQ.
    backfillMgr.reset();
}

/**
 * Check that if BackfillManager is destroyed with Backfills in the activeQ,
 * then it correctly notifies the backfill tracker when the BackfillManager is
 * destroyed.
 */
TEST_F(BackfillManagerTest, ActiveQNotifiesTrackerOnDtor) {
    auto backfill = std::make_unique<GMockDCPBackfill>();

    // Configure expectations.
    // (Note: must configure all GMockDCPBackfill expectations before
    //  schedule() is called, as that takes ownership of the object).
    {
        InSequence s;
        // Call to schedule() for the backfills. BackfillManager should
        // check if it is allowed to add backfill to initializingQ. Backfill
        // should be allowed, which increments tracker's count.
        EXPECT_CALL(backfillTracker, canCreateBackfill(_))
                .WillOnce(Return(true))
                .RetiresOnSaturation();

        // Call to backfill(). Want to move backfill into the activeQ.
        EXPECT_CALL(*backfill, run())
                .WillOnce(Return(backfill_success))
                .RetiresOnSaturation();

        // When BackfillManager is destroyed, the incomplete backfill in
        // activeQ should be decremented in the tracker.
        EXPECT_CALL(backfillTracker, decrNumRunningBackfills())
                .WillOnce(Return())
                .RetiresOnSaturation();
    }

    // Setup: schedule a single backfill and run it once so it can be moved
    // to activeQ.
    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr->schedule(std::move(backfill)));
    backfillMgr->backfill();

    // Test: Destroy the backfill manager while backfill still in activeQ.
    backfillMgr.reset();
}

/**
 * Check that if BackfillManager is destroyed with Backfills in the snoozingQ,
 * then it correctly notifies the backfill tracker when the Backfill is
 * destroyed.
 */
TEST_F(BackfillManagerTest, SnoozingQNotifiesTrackerOnDtor) {
    auto backfill = std::make_unique<GMockDCPBackfill>();

    // Configure expectations.
    // (Note: must configure all GMockDCPBackfill expectations before
    //  schedule() is called, as that takes ownership of the object).
    {
        InSequence s;
        // Call to schedule() for the backfills. BackfillManager should
        // check if it is allowed to add backfill to activeQ. Backfill should
        // be allowed, which increments tracker's count.
        EXPECT_CALL(backfillTracker, canCreateBackfill(_))
                .WillOnce(Return(true))
                .RetiresOnSaturation();

        // Call to backfill(). Want to move backfill into the snoozinqQ.
        EXPECT_CALL(*backfill, run())
                .WillOnce(Return(backfill_snooze))
                .RetiresOnSaturation();

        // When BackfillManager is destroyed, the incomplete backfill in
        // snoozingQ should be decremented in the tracker.
        EXPECT_CALL(backfillTracker, decrNumRunningBackfills())
                .WillOnce(Return())
                .RetiresOnSaturation();
    }

    // Setup: schedule a single backfill and run it one so it can be moved
    // to snoozingQ.
    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr->schedule(std::move(backfill)));
    backfillMgr->backfill();

    // Test: Destroy the backfill manager while backfill still in snoozingQ.
    backfillMgr.reset();
}

/**
 * Check that if a Backfill throws when run, then BackfillManager fails (and
 * discards) that Backfill - which sets its stream to dead - notifies the
 * backfill tracker and keeps running.
 */
TEST_F(BackfillManagerTest, RunThrows) {
    engine->getConfiguration().setDcpProducerCatchExceptions(true);

    auto backfill = std::make_unique<GMockDCPBackfill>();

    // The UID is logged when the exception is handled.
    EXPECT_CALL(*backfill, getUID()).WillRepeatedly(Return(1));

    // Configure expectations.
    // (Note: must configure all GMockDCPBackfill expectations before
    //  schedule() is called, as that takes ownership of the object).
    {
        InSequence s;
        // Call to schedule() - allow the backfill into the initializingQ, which
        // increments tracker's count.
        EXPECT_CALL(backfillTracker, canCreateBackfill(_))
                .WillOnce(Return(true))
                .RetiresOnSaturation();

        // Call to backfill() - the backfill throws...
        EXPECT_CALL(*backfill, run())
                .WillOnce(Throw(std::runtime_error("RunThrows")))
                .RetiresOnSaturation();

        // ... so it must be told it has failed (which sets its stream to
        // dead) ...
        EXPECT_CALL(*backfill, fail()).WillOnce(Return()).RetiresOnSaturation();

        // ... and it must no longer be counted as a running backfill.
        EXPECT_CALL(backfillTracker, decrNumRunningBackfills())
                .WillOnce(Return())
                .RetiresOnSaturation();
    }

    // Setup: schedule a single backfill.
    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr->schedule(std::move(backfill)));

    // Test: run the manager - the failed backfill should be discarded and the
    // manager should remain runnable (returning success so the task is
    // re-scheduled for any other backfills).
    EXPECT_EQ(backfill_success, backfillMgr->backfill());
    EXPECT_EQ(0, backfillMgr->getNumBackfills());

    // No backfills remain, so the manager now finishes.
    EXPECT_EQ(backfill_finished, backfillMgr->backfill());
}

/**
 * Check that if dcp_producer_catch_exceptions is false then an exception thrown
 * by a Backfill is re-thrown (and not handled) - as per ActiveStream.
 */
TEST_F(BackfillManagerTest, RunThrowsRethrown) {
    engine->getConfiguration().setDcpProducerCatchExceptions(false);

    auto backfill = std::make_unique<GMockDCPBackfill>();

    // The UID is logged when the exception is handled.
    EXPECT_CALL(*backfill, getUID()).WillRepeatedly(Return(1));

    // Configure expectations.
    // (Note: must configure all GMockDCPBackfill expectations before
    //  schedule() is called, as that takes ownership of the object).
    {
        InSequence s;
        EXPECT_CALL(backfillTracker, canCreateBackfill(_))
                .WillOnce(Return(true))
                .RetiresOnSaturation();

        EXPECT_CALL(*backfill, run())
                .WillOnce(Throw(std::runtime_error("RunThrowsRethrown")))
                .RetiresOnSaturation();

        // The backfill must _not_ be failed - the exception is re-thrown.
        EXPECT_CALL(*backfill, fail()).Times(0).RetiresOnSaturation();
    }

    // Setup: schedule a single backfill.
    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr->schedule(std::move(backfill)));

    // Test: the exception should escape BackfillManager::backfill().
    EXPECT_THROW(backfillMgr->backfill(), std::runtime_error);
}

TEST_F(BackfillManagerTest, BackfillBuffer) {
    const auto& config = engine->getConfiguration();
    const auto drainRatio = config.getDcpBackfillByteDrainRatio();
    ASSERT_EQ(drainRatio, backfillMgr->getBackfillBytesDrainRatio());
    ASSERT_EQ(0, backfillMgr->getBackfillBytesRead());
    EXPECT_FALSE(backfillMgr->isBufferFull());

    const auto bufferSize = config.getDcpBackfillByteLimit();
    ASSERT_EQ(bufferSize, backfillMgr->getBackfillByteLimit());
    // Fill up the buffer
    EXPECT_FALSE(backfillMgr->bytesCheckAndRead(bufferSize));

    // Now simulate that 1 byte is released from the buffer, which makes the
    // buffer physically non-full
    backfillMgr->bytesSent(1);
    EXPECT_EQ(bufferSize - 1, backfillMgr->getBackfillBytesRead());
    // Still, we consider the buffer logically full as we haven't released
    // drain-ratio yet
    EXPECT_TRUE(backfillMgr->isBufferFull());

    // Now release at least drain_ratio
    const double toRelease = bufferSize * drainRatio;
    backfillMgr->bytesSent(toRelease);
    EXPECT_EQ(bufferSize - 1 - toRelease, backfillMgr->getBackfillBytesRead());
    // Buffer logically non-full
    EXPECT_FALSE(backfillMgr->isBufferFull());
}

TEST_F(BackfillManagerTest, DrainFullBuffer) {
    BackfillManagerTest::TearDown();
    config_string = "dcp_backfill_byte_drain_ratio=1.0";
    BackfillManagerTest::SetUp();

    ASSERT_EQ(1.0f, backfillMgr->getBackfillBytesDrainRatio());
    ASSERT_EQ(0, backfillMgr->getBackfillBytesRead());
    EXPECT_FALSE(backfillMgr->isBufferFull());

    // Fill up the buffer
    ASSERT_FALSE(backfillMgr->isBufferFull());
    const auto bufferSize =
            engine->getConfiguration().getDcpBackfillByteLimit();
    EXPECT_FALSE(backfillMgr->bytesCheckAndRead(bufferSize));
    ASSERT_TRUE(backfillMgr->isBufferFull());

    // Now simulate that all bytes released from the buffer
    backfillMgr->bytesSent(bufferSize);
    EXPECT_EQ(0, backfillMgr->getBackfillBytesRead());
    // Buffer must be set non-full
    EXPECT_FALSE(backfillMgr->isBufferFull());
}

class BackfillManagerParamTest : public BackfillManagerTest {
protected:
    void drainRatioOutOfRange(float testedVal);
};

TEST_F(BackfillManagerParamTest, DrainRatio) {
    const auto newVal = 0.2f;
    ASSERT_NE(newVal,
              engine->getConfiguration().getDcpBackfillByteDrainRatio());

    BackfillManagerTest::TearDown();
    config_string = "dcp_backfill_byte_drain_ratio=" + std::to_string(newVal);
    BackfillManagerTest::SetUp();
    EXPECT_EQ(newVal,
              engine->getConfiguration().getDcpBackfillByteDrainRatio());
}

void BackfillManagerParamTest::drainRatioOutOfRange(float testedVal) {
    ASSERT_NE(engine->getConfiguration().getDcpBackfillByteDrainRatio(),
              testedVal);
    try {
        BackfillManagerTest::TearDown();
        config_string =
                "dcp_backfill_byte_drain_ratio=" + std::to_string(testedVal);
        BackfillManagerTest::SetUp();
        FAIL();
    } catch (const std::exception& e) {
        EXPECT_THAT(e.what(), testing::HasSubstr("Unable to parse config"));

        // Test-fixture expects an instance to clean up. Plus, the ExecutorPool
        // was instantiated and needs to shutdown before bringing it up again.
        ExecutorPool::shutdown();
        config_string.clear();
        BackfillManagerTest::SetUp();
    }
}

TEST_F(BackfillManagerTest, ScheduleAfterShutdownIsRefused) {
    auto backfill = std::make_unique<GMockDCPBackfill>();

    EXPECT_CALL(backfillTracker, canCreateBackfill(_)).Times(0);
    EXPECT_CALL(*backfill, cancel()).Times(1);

    backfillMgr->shutdown();
    ASSERT_TRUE(backfillMgr->isClosed());

    EXPECT_EQ(BackfillManager::ScheduleResult::Closed,
              backfillMgr->schedule(std::move(backfill)));
    EXPECT_EQ(0, backfillMgr->getNumBackfills());
}

TEST_F(BackfillManagerTest, ShutdownDrainsQueuesAndNotifiesTracker) {
    auto active = std::make_unique<GMockDCPBackfill>();
    auto pending = std::make_unique<GMockDCPBackfill>();

    EXPECT_CALL(*active, cancel()).Times(1);
    EXPECT_CALL(*pending, cancel()).Times(1);

    {
        InSequence s;
        EXPECT_CALL(backfillTracker, canCreateBackfill(_))
                .WillOnce(Return(true))
                .RetiresOnSaturation();
        // second is declined so it lands in pendingQ with no reservation
        EXPECT_CALL(backfillTracker, canCreateBackfill(_))
                .WillOnce(Return(false))
                .RetiresOnSaturation();
        // Exactly one reservation to return: the initializingQ backfill.
        EXPECT_CALL(backfillTracker, decrNumRunningBackfills())
                .WillOnce(Return())
                .RetiresOnSaturation();
    }

    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr->schedule(std::move(active)));
    ASSERT_EQ(BackfillManager::ScheduleResult::Pending,
              backfillMgr->schedule(std::move(pending)));
    ASSERT_EQ(2, backfillMgr->getNumBackfills());

    backfillMgr->shutdown();

    EXPECT_TRUE(backfillMgr->isClosed());
    EXPECT_EQ(0, backfillMgr->getNumBackfills());
}

TEST_F(BackfillManagerTest, ShutdownIsIdempotent) {
    auto backfill = std::make_unique<GMockDCPBackfill>();

    EXPECT_CALL(backfillTracker, canCreateBackfill(_)).WillOnce(Return(true));
    EXPECT_CALL(backfillTracker, decrNumRunningBackfills()).Times(1);
    // Cancelled once, not once per shutdown() call.
    EXPECT_CALL(*backfill, cancel()).Times(1);

    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr->schedule(std::move(backfill)));

    backfillMgr->shutdown();
    EXPECT_TRUE(backfillMgr->isClosed());
    EXPECT_EQ(0, backfillMgr->getNumBackfills());

    backfillMgr->shutdown();
    EXPECT_TRUE(backfillMgr->isClosed());
    EXPECT_EQ(0, backfillMgr->getNumBackfills());

    // And again via the destructor, which also routes through shutdown().
    backfillMgr.reset();
}

TEST_F(BackfillManagerTest, BackfillDoesNotRequeueIntoClosedManager) {
    auto backfill = std::make_unique<GMockDCPBackfill>();
    auto* backfillPtr = backfill.get();

    EXPECT_CALL(backfillTracker, canCreateBackfill(_)).WillOnce(Return(true));
    EXPECT_CALL(*backfillPtr, setCreateMode(_)).Times(1);

    EXPECT_CALL(*backfillPtr, run()).WillOnce(Invoke([this]() {
        backfillMgr->shutdown();
        return backfill_success;
    }));
    EXPECT_CALL(*backfillPtr, cancel()).Times(1);
    EXPECT_CALL(backfillTracker, decrNumRunningBackfills()).Times(1);

    ASSERT_EQ(BackfillManager::ScheduleResult::Active,
              backfillMgr->schedule(std::move(backfill)));

    EXPECT_EQ(backfill_finished, backfillMgr->backfill());
    EXPECT_TRUE(backfillMgr->isClosed());
    EXPECT_EQ(0, backfillMgr->getNumBackfills());
}

TEST_F(BackfillManagerParamTest, DrainRatio_LowerThanMin) {
    drainRatioOutOfRange(-0.1f);
}

TEST_F(BackfillManagerParamTest, DrainRatio_HigherThanMax) {
    drainRatioOutOfRange(1.1f);
}