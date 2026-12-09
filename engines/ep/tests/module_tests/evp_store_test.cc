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

/*
 * Unit tests for the EPBucket class.
 *
 * Note that these test do *not* have the normal Tasks running (BGFetcher,
 * flusher etc) as we do not initialise EPEngine. This means that such tasks
 * need to be manually run. This can be very helpful as it essentially gives us
 * synchronous control of EPStore.
 */

#include "evp_store_test.h"

#include "../mock/mock_dcp_consumer.h"
#include "../mock/mock_dcp_producer.h"
#include "../mock/mock_kvstore.h"
#include "../mock/mock_paging_visitor.h"
#include "bgfetcher.h"
#include "checkpoint_manager.h"
#include "checkpoint_remover.h"
#include "checkpoint_utils.h"
#include "collections/vbucket_manifest_handles.h"
#include "dcp/dcpconnmap.h"
#include "ep_bucket.h"
#include "ep_time.h"
#include "ep_vb.h"
#include "flusher.h"
#include "kvstore/kvstore.h"
#ifdef EP_USE_MAGMA
#include "kvstore/magma-kvstore/magma-kvstore.h"
#endif
#include "durability/active_durability_monitor.h"
#include "durability/passive_durability_monitor.h"
#include "learning_age_and_mfu_based_eviction.h"
#include "tasks.h"
#include "tests/mock/mock_ep_bucket.h"
#include "tests/mock/mock_global_task.h"
#include "tests/mock/mock_synchronous_ep_engine.h"
#include "tests/module_tests/test_helpers.h"
#include "vbucket.h"
#include "vbucket_bgfetch_item.h"
#include "warmup.h"

#include <folly/portability/GMock.h>
#include <folly/synchronization/Baton.h>
#include <platform/cb_arena_malloc.h>
#include <programs/engine_testapp/mock_cookie.h>
#include <programs/engine_testapp/mock_server.h>
#include <utilities/math_utilities.h>
#include <utilities/test_manifest.h>
#include <xattr/blob.h>
#include <xattr/utils.h>
#include <fstream>
#include <thread>
#include <utility>

using namespace std::chrono_literals;

void EPBucketTest::SetUp() {
    STParameterizedBucketTest::SetUp();
    createItemCallback = this->engine->getCreateItemCallback();
    // Have all the objects, activate vBucket zero so we can store data.
    store->setVBucketState(vbid, vbucket_state_active);
}

EPBucket& EPBucketTest::getEPBucket() {
    return dynamic_cast<EPBucket&>(*store);
}

void EPBucketFullEvictionNoBloomFilterTest::SetUp() {
    config_string += "bfilter_enabled=false";
    EPBucketFullEvictionTest::SetUp();
}

void EPBucketBloomFilterParameterizedTest::SetUp() {
    STParameterizedBucketTest::SetUp();

    // Have all the objects, activate vBucket zero so we can store data.
    store->setVBucketState(vbid, vbucket_state_active);
}

// Verify that when handling a bucket delete with open DCP
// connections, we don't deadlock when notifying the front-end
// connection.
// This test requires ThreadSanitizer or similar to validate;
// there's no guarantee we'll actually deadlock on any given run.
TEST_P(EPBucketTest, test_mb20751_deadlock_on_disconnect_delete) {
    // Create a new Dcp producer, reserving its cookie.
    DcpProducer* producer = engine->getDcpConnMap().newProducer(
            *cookie, "mb_20716r", cb::mcbp::DcpOpenFlag::None);

    // Check preconditions.
    EXPECT_TRUE(producer->isPaused());

    // 1. To check that there's no potential data-race with the
    //    concurrent connection disconnect on another thread
    //    (simulating a front-end thread).
    std::thread frontend_thread_handling_disconnect{[this](){
            // Frontend thread always runs with the cookie locked, so
            // lock here to match.
            auto* mockCookie = cookie_to_mock_cookie(cookie);
            Expects(cookie);
            mockCookie->lock();
            engine->handleDisconnect(*cookie);
            mockCookie->unlock();
        }};

    // 2. Trigger a bucket deletion.
    engine->initiate_shutdown();

    frontend_thread_handling_disconnect.join();
}

/**
 * MB-30015: Test to check the config parameter "retain_erroneous_tombstones"
 */
TEST_P(EPBucketTest, testRetainErroneousTombstonesConfig) {
    Configuration& config = engine->getConfiguration();

    config.setRetainErroneousTombstones(true);
    auto& store = getEPBucket();
    EXPECT_TRUE(store.isRetainErroneousTombstones());

    config.setRetainErroneousTombstones(false);
    EXPECT_FALSE(store.isRetainErroneousTombstones());

    std::string msg;
    ASSERT_EQ(
            cb::engine_errc::success,
            engine->setFlushParam("retain_erroneous_tombstones", "true", msg));
    EXPECT_TRUE(store.isRetainErroneousTombstones());

    ASSERT_EQ(
            cb::engine_errc::success,
            engine->setFlushParam("retain_erroneous_tombstones", "false", msg));
    EXPECT_FALSE(store.isRetainErroneousTombstones());
}

// getKeyStats tests //////////////////////////////////////////////////////////

// Check that keystats on ejected items. When ejected should return ewouldblock
// until bgfetch completes.
TEST_P(EPBucketTest, GetKeyStatsEjected) {
    key_stats kstats;

    // Store then eject an item. Note we cannot forcefully evict as we have
    // to ensure it's own disk so we can later bg fetch from there :)
    store_item(vbid, makeStoredDocKey("key"), "value");

    // Trigger a flush to disk.
    flush_vbucket_to_disk(vbid);

    evict_key(vbid, makeStoredDocKey("key"));

    // Setup a lambda for how we want to call getKeyStats (saves repeating the
    // same arguments for each instance below).
    auto do_getKeyStats = [this, &kstats]() {
        return store->getKeyStats(makeStoredDocKey("key"),
                                  vbid,
                                  *cookie,
                                  kstats,
                                  WantsDeleted::No);
    };

    if (!fullEviction()) {
        EXPECT_EQ(cb::engine_errc::success, do_getKeyStats())
                << "Expected to get key stats on evicted item";

    } else {
        // Try to get key stats. This should return EWOULDBLOCK (as the whole
        // item is no longer resident). As we arn't running the full EPEngine
        // task system, then no BGFetch task will be automatically run, we'll
        // manually run it.

        EXPECT_EQ(cb::engine_errc::would_block, do_getKeyStats())
                << "Expected to need to go to disk to get key stats on fully "
                   "evicted item";

        // Try a second time - this should detect the already-created temp
        // item, and re-schedule the bgfetch.
        EXPECT_EQ(cb::engine_errc::would_block, do_getKeyStats())
                << "Expected to need to go to disk to get key stats on fully "
                   "evicted item (try 2)";

        // Manually run the BGFetcher task; to fetch the two outstanding
        // requests (for the same key).
        runBGFetcherTask();

        ASSERT_EQ(cb::engine_errc::success, do_getKeyStats())
                << "Expected to get key stats on evicted item after "
                   "notify_IO_complete";
    }
}

TEST_P(EPBucketTest, BgFetchHasSeqnoOfNonResidentItem) {
    auto key = makeStoredDocKey("key");
    store_item(vbid, key, "value");
    flush_vbucket_to_disk(vbid);
    evict_key(vbid, key);

    auto vb = store->getVBucket(vbid);
    auto gv = store->get(key, vbid, cookie, QUEUE_BG_FETCH);
    ASSERT_EQ(cb::engine_errc::would_block, gv.getStatus());

    auto queue = vb->getBGFetchItems();
    EXPECT_EQ(fullEviction() ? 0 : vb->getHighSeqno(),
              queue.at(DiskDocKey(key)).getBySeqno());
}

TEST_P(EPBucketTest, BgFetchBySeqnoAfterUpdate) {
    if (fullEviction()) {
        GTEST_SKIP() << "Full eviction reads by key";
    }
    auto key = makeStoredDocKey("key");
    store_item(vbid, key, "value1");
    flush_vbucket_to_disk(vbid);
    evict_key(vbid, key);

    auto gv = store->get(key, vbid, cookie, QUEUE_BG_FETCH);
    ASSERT_EQ(cb::engine_errc::would_block, gv.getStatus());

    // Update and evict the key before the bgfetch runs. The bgfetch has the
    // old seqno, so it reads value1, which must not be restored
    store_item(vbid, key, "value2");
    flush_vbucket_to_disk(vbid);
    evict_key(vbid, key);

    auto vb = store->getVBucket(vbid);
    auto* sv = vb->ht.findForRead(key).storedValue;
    ASSERT_TRUE(sv);
    const auto seqno = sv->getBySeqno();
    const auto cas = sv->getCas();

    runBGFetcherTask();
    EXPECT_FALSE(sv->isResident());
    EXPECT_EQ(seqno, sv->getBySeqno());
    EXPECT_EQ(cas, sv->getCas());

    gv = store->get(key, vbid, cookie, QUEUE_BG_FETCH);
    ASSERT_EQ(cb::engine_errc::would_block, gv.getStatus());
    runBGFetcherTask();
    gv = store->get(key, vbid, cookie, QUEUE_BG_FETCH);
    ASSERT_EQ(cb::engine_errc::success, gv.getStatus());
    EXPECT_EQ("value2", gv.item->getValueView());
}

TEST_P(EPBucketTest, BgFetchRestoresOnlyIfSeqnoUnchanged) {
    if (fullEviction()) {
        GTEST_SKIP() << "Full eviction removes the StoredValue";
    }
    auto key = makeStoredDocKey("key");
    auto item = store_item(vbid, key, "value");
    flush_vbucket_to_disk(vbid);
    evict_key(vbid, key);

    auto vb = store->getVBucket(vbid);
    auto* sv = vb->ht.findForRead(key).storedValue;
    ASSERT_TRUE(sv);
    ASSERT_FALSE(sv->isResident());

    auto complete = [&](int64_t fetchedSeqno) {
        FrontEndBGFetchItem fetch(
                nullptr, ValueFilter::VALUES_DECOMPRESSED, sv->getCas());
        auto fetched = std::make_unique<Item>(item);
        fetched->setBySeqno(fetchedSeqno);
        GetValue gv(std::move(fetched));
        fetch.value = &gv;
        vb->completeBGFetchForSingleItem(
                DiskDocKey(key), fetch, cb::time::steady_clock::now());
    };

    complete(sv->getBySeqno() + 1);
    EXPECT_FALSE(sv->isResident());

    complete(sv->getBySeqno());
    EXPECT_TRUE(sv->isResident());
}

// Replace tests //////////////////////////////////////////////////////////////

// Test replace against an ejected key.
TEST_P(EPBucketTest, ReplaceEExists) {
    // Store then eject an item.
    store_item(vbid, makeStoredDocKey("key"), "value");
    flush_vbucket_to_disk(vbid);
    evict_key(vbid, makeStoredDocKey("key"));

    // Setup a lambda for how we want to call replace (saves repeating the
    // same arguments for each instance below).
    auto do_replace = [this]() {
        auto item = make_item(vbid, makeStoredDocKey("key"), "value2");
        return store->replace(item, cookie);
    };

    if (!fullEviction()) {
        // Should be able to replace as still have metadata resident.
        EXPECT_EQ(cb::engine_errc::success, do_replace());

    } else {
        // Should get EWOULDBLOCK as need to go to disk to get metadata.
        EXPECT_EQ(cb::engine_errc::would_block, do_replace());

        // A second request should also get EWOULDBLOCK and add to the
        // existing pending BGFetch
        EXPECT_EQ(cb::engine_errc::would_block, do_replace());

        // Manually run the BGFetcher task; to fetch the two outstanding
        // requests (for the same key).
        runBGFetcherTask();

        EXPECT_EQ(cb::engine_errc::success, do_replace())
                << "Expected to replace on evicted item after "
                   "notify_IO_complete";
    }
}

// Set tests //////////////////////////////////////////////////////////////////

// Test set against an ejected key.
TEST_P(EPBucketTest, SetEExists) {
    // Store an item, then eject it.
    auto item = make_item(vbid, makeStoredDocKey("key"), "value");
    EXPECT_EQ(cb::engine_errc::success, store->set(item, cookie));
    flush_vbucket_to_disk(vbid);
    evict_key(item.getVBucketId(), item.getKey());

    if (!fullEviction()) {
        // Should be able to set (with same cas as previously)
        // as still have metadata resident.
        ASSERT_NE(0, item.getCas());
        EXPECT_EQ(cb::engine_errc::success, store->set(item, cookie));

    } else {
        // Should get EWOULDBLOCK as need to go to disk to get metadata.
        EXPECT_EQ(cb::engine_errc::would_block, store->set(item, cookie));

        // A second request should also get EWOULDBLOCK and add to the
        // existing pending BGFetch
        EXPECT_EQ(cb::engine_errc::would_block, store->set(item, cookie));

        // Manually run the BGFetcher task; to fetch the two outstanding
        // requests (for the same key).
        runBGFetcherTask();

        EXPECT_EQ(cb::engine_errc::success, store->set(item, cookie))
                << "Expected to set on evicted item after notify_IO_complete";
    }
}

// Check performing a mutation to an existing document does not reset the
// frequency count
TEST_P(EPBucketTest, FreqCountTest) {
    const uint8_t initialFreqCount = Item::initialFreqCount;
    StoredDocKey a = makeStoredDocKey("a");
    auto item_v1 = store_item(vbid, a, "old");

    // Perform one or more gets to increase the frequency count
    auto options = TRACK_REFERENCE;
    GetValue v = store->get(a, vbid, cookie, options);
    while (v.item->getFreqCounterValue() == initialFreqCount) {
        v = store->get(a, vbid, cookie, options);
    }

    // Update the document with a new value
    auto item_v2 = store_item(vbid, a, "new");

    // Check that the frequency counter of the document has not been reset
    auto result = store->get(a, vbid, cookie, {});
    EXPECT_NE(initialFreqCount, result.item->getFreqCounterValue());
}

// Check that performing mutations increases an item's frequency count
TEST_P(EPBucketTest, FreqCountOnlyMutationsTest) {
    StoredDocKey k = makeStoredDocKey("key");
    auto freqCount = Item::initialFreqCount;
    GetValue result;

    // We cannot guarantee the counter will increase after performing a single
    // update, therefore iterate multiple times until the counter changes.
    // A limit of 1000000 times is applied.
    int ii = 0;
    const int limit = 1000000;
    do {
        std::string str = "value" + std::to_string(ii);
        store_item(vbid, k, str);

        // Do an internal get (does not increment frequency count)
        result = store->get(k, vbid, cookie, {});
        ++ii;
    } while (freqCount == result.item->getFreqCounterValue() && ii < limit);

    // Check that the frequency counter of the document has increased
    EXPECT_LT(freqCount, result.item->getFreqCounterValue());
    freqCount = *result.item->getFreqCounterValue();

    ii = 0;
    do {
        std::string str = "value" + std::to_string(ii);
        auto item = make_item(vbid, k, str);
        store->replace(item, cookie);

        // Do an internal get (does not increment frequency count)
        result = store->get(k, vbid, cookie, {});
        ++ii;
    } while (freqCount == result.item->getFreqCounterValue() && ii < limit);

    // Check that the frequency counter of the document has increased
    EXPECT_LT(freqCount, result.item->getFreqCounterValue());
}

// Add tests //////////////////////////////////////////////////////////////////

// Test add against an ejected key.
TEST_P(EPBucketTest, AddEExists) {
    // Store an item, then eject it.
    auto item = make_item(vbid, makeStoredDocKey("key"), "value");
    EXPECT_EQ(cb::engine_errc::success, store->set(item, cookie));
    flush_vbucket_to_disk(vbid);
    evict_key(item.getVBucketId(), item.getKey());

    // Setup a lambda for how we want to call add (saves repeating the
    // same arguments for each instance below).
    auto do_add = [this]() {
        auto item = make_item(vbid, makeStoredDocKey("key"), "value2");
        return store->add(item, cookie);
    };

    if (!fullEviction()) {
        // Should immediately return NOT_STORED (as metadata is still resident).
        EXPECT_EQ(cb::engine_errc::not_stored, do_add());

    } else {
        // Should get EWOULDBLOCK as need to go to disk to get metadata.
        EXPECT_EQ(cb::engine_errc::would_block, do_add());

        // A second request should also get EWOULDBLOCK and add to the
        // existing pending BGFetch
        EXPECT_EQ(cb::engine_errc::would_block, do_add());

        // Manually run the BGFetcher task; to fetch the two outstanding
        // requests (for the same key).
        runBGFetcherTask();

        EXPECT_EQ(cb::engine_errc::not_stored, do_add())
                << "Expected to fail to add on evicted item after "
                   "notify_IO_complete";
    }
}

// SetWithMeta tests //////////////////////////////////////////////////////////

// Test setWithMeta replacing an existing, non-resident item
TEST_P(EPBucketTest, SetWithMeta_ReplaceNonResident) {
    // Store an item, then evict it.
    auto item = make_item(vbid, makeStoredDocKey("key"), "value");
    EXPECT_EQ(cb::engine_errc::success, store->set(item, cookie));
    flush_vbucket_to_disk(vbid);
    evict_key(item.getVBucketId(), item.getKey());

    // Increase revSeqno so conflict resolution doesn't fail.
    item.setRevSeqno(item.getRevSeqno() + 1);

    // Setup a lambda for how we want to call setWithMeta (saves repeating the
    // same arguments for each instance below).
    auto do_setWithMeta = [this, item]() mutable {
        uint64_t seqno;
        return store->setWithMeta(std::ref(item),
                                  item.getCas(),
                                  &seqno,
                                  cookie,
                                  {vbucket_state_active},
                                  CheckConflicts::No,
                                  /*allowExisting*/ true);
    };

    if (!fullEviction()) {
        // Should succeed as the metadata is still resident.
        EXPECT_EQ(cb::engine_errc::success, do_setWithMeta());

    } else {
        // Should get EWOULDBLOCK as need to go to disk to get metadata.
        EXPECT_EQ(cb::engine_errc::would_block, do_setWithMeta());

        // A second request should also get EWOULDBLOCK and add to the
        // existing pending BGFetch
        EXPECT_EQ(cb::engine_errc::would_block, do_setWithMeta());

        // Manually run the BGFetcher task; to fetch the two outstanding
        // requests (for the same key).
        runBGFetcherTask();

        ASSERT_EQ(cb::engine_errc::success, do_setWithMeta())
                << "Expected to setWithMeta on evicted item after "
                   "notify_IO_complete";
    }
}

// Deleted-with-Value Tests ///////////////////////////////////////////////////

TEST_P(EPBucketTest, DeletedValue) {
    // Create a deleted item which has a value, then evict it.
    auto key = makeStoredDocKey("key");
    auto item = make_item(vbid, key, "deleted value");
    item.setDeleted();
    EXPECT_EQ(cb::engine_errc::success, store->set(item, cookie));

    // The act of flushing will remove the item from the HashTable.
    flush_vbucket_to_disk(vbid);
    EXPECT_EQ(0, store->getVBucket(vbid)->getNumItems());

    // Setup a lambda for how we want to call get (saves repeating the
    // same arguments for each instance below).
    auto do_get = [this, &key]() {
        auto options = get_options_t(GET_DELETED_VALUE | QUEUE_BG_FETCH);
        return store->get(key, vbid, cookie, options);
    };

    // Try to get the Deleted-with-value key. This should return EWOULDBLOCK
    // (as the Deleted value is not resident).
    EXPECT_EQ(cb::engine_errc::would_block, do_get().getStatus())
            << "Expected to need to go to disk to get Deleted-with-value key";

    // Try a second time - this should detect the already-created temp
    // item, and re-schedule the bgfetch.
    EXPECT_EQ(cb::engine_errc::would_block, do_get().getStatus())
            << "Expected to need to go to disk to get Deleted-with-value key "
               "(try 2)";

    // Manually run the BGFetcher task; to fetch the two outstanding
    // requests (for the same key).
    runBGFetcherTask();

    auto result = do_get();
    EXPECT_EQ(cb::engine_errc::success, result.getStatus())
            << "Expected to get Deleted-with-value for evicted key after "
               "notify_IO_complete";
    EXPECT_EQ("deleted value", result.item->getValue()->to_string_view());
}

// Test to ensure all pendingBGfetches are deleted when the
// VBucketMemoryDeletionTask is run
TEST_P(EPBucketTest, MB_21976) {
    // Store an item, then eject it.
    auto item = make_item(vbid, makeStoredDocKey("key"), "value");
    EXPECT_EQ(cb::engine_errc::success, store->set(item, cookie));
    flush_vbucket_to_disk(vbid);
    evict_key(item.getVBucketId(), item.getKey());

    // Perform a get, which should EWOULDBLOCK
    auto options = static_cast<get_options_t>(QUEUE_BG_FETCH |
                                                       HONOR_STATES |
                                                       TRACK_REFERENCE |
                                                       DELETE_TEMP |
                                                       HIDE_LOCKED_CAS |
                                                       TRACK_STATISTICS);
    GetValue gv = store->get(makeStoredDocKey("key"), vbid, cookie, options);
    EXPECT_EQ(cb::engine_errc::would_block, gv.getStatus());

    auto* deleteCookie = create_mock_cookie(engine.get());

    EXPECT_EQ(cb::engine_errc::would_block,
              store->deleteVBucket(vbid, deleteCookie));

    auto& lpAuxioQ = *task_executor->getLpTaskQ(TaskType::AuxIO);
    runNextTask(lpAuxioQ, "Removing (dead) vb:0 from memory and disk");

    // Cookie should be notified with not_my_vbucket.
    EXPECT_EQ(cb::engine_errc::not_my_vbucket, mock_waitfor_cookie(cookie));

    destroy_mock_cookie(deleteCookie);
}

TEST_P(EPBucketTest, TouchCmdDuringBgFetch) {
    const DocKeyView dockey("key", DocKeyEncodesCollectionId::No);
    const int numTouchCmds = 2;

    // Store an item
    store_item(vbid, dockey, "value");

    // Trigger a flush to disk.
    flush_vbucket_to_disk(vbid);

    // Evict the item
    evict_key(vbid, dockey);

    // Issue 2 touch commands
    for (int i = 0; i < numTouchCmds; ++i) {
        GetValue gv = store->getAndUpdateTtl(
                dockey,
                vbid,
                cookie,
                ep_convert_to_expiry_time(1000 * (i + 1)));
        EXPECT_EQ(cb::engine_errc::would_block, gv.getStatus());
    }

    // Manually run the BGFetcher task; to fetch the two outstanding
    // requests (for the same key).
    runBGFetcherTask();

    // Issue 2 touch commands again to mock actions post notify from bgFetch
    for (int i = 0; i < numTouchCmds; ++i) {
        GetValue gv = store->getAndUpdateTtl(
                dockey,
                vbid,
                cookie,
                ep_convert_to_expiry_time(1000 * (i + 1)));
        EXPECT_EQ(cb::engine_errc::success, gv.getStatus());
    }
    EXPECT_EQ(numTouchCmds + 1 /* Initial item store */,
              store->getVBucket(vbid)->getHighSeqno());
}

TEST_P(EPBucketTest, checkIfResidentAfterBgFetch) {
    const DocKeyView dockey("key", DocKeyEncodesCollectionId::No);

    //Store an item
    store_item(vbid, dockey, "value");

    //Trigger a flush to disk
    flush_vbucket_to_disk(vbid);

    //Now, delete the item
    uint64_t cas = 0;
    mutation_descr_t mutation_descr;
    ASSERT_EQ(cb::engine_errc::success,
              store->deleteItem(dockey,
                                cas,
                                vbid,
                                /*cookie*/ cookie,
                                {},
                                {},
                                /*itemMeta*/ nullptr,
                                mutation_descr));

    flush_vbucket_to_disk(vbid);

    auto options = static_cast<get_options_t>(QUEUE_BG_FETCH |
                                                       HONOR_STATES   |
                                                       TRACK_REFERENCE |
                                                       DELETE_TEMP |
                                                       HIDE_LOCKED_CAS |
                                                       TRACK_STATISTICS |
                                                       GET_DELETED_VALUE);

    GetValue gv = store->get(makeStoredDocKey("key"), vbid, cookie, options);
    EXPECT_EQ(cb::engine_errc::would_block, gv.getStatus());

    runBGFetcherTask();

    // The Get should succeed in this case
    gv = store->get(makeStoredDocKey("key"), vbid, cookie, options);
    EXPECT_EQ(cb::engine_errc::success, gv.getStatus());

    VBucketPtr vb = store->getVBucket(vbid);

    auto result =
            vb->ht.findForRead(dockey, TrackReference::No, WantsDeleted::Yes);
    ASSERT_TRUE(result.storedValue);
    EXPECT_TRUE(result.storedValue->isResident());
}

TEST_P(EPBucketFullEvictionTest, xattrExpiryOnFullyEvictedItem) {
    cb::xattr::Blob builder;

    //Add a few values
    builder.set("_meta", "{\"rev\":10}");
    builder.set("foo", "{\"blob\":true}");

    std::string blob_data{builder.finalize()};
    auto itm = store_item(vbid,
                          makeStoredDocKey("key"),
                          blob_data,
                          0,
                          {cb::engine_errc::success},
                          (PROTOCOL_BINARY_DATATYPE_JSON |
                           PROTOCOL_BINARY_DATATYPE_XATTR));

    GetValue gv = store->getAndUpdateTtl(makeStoredDocKey("key"),
                                         vbid,
                                         cookie,
                                         ep_convert_to_expiry_time(120));
    EXPECT_EQ(cb::engine_errc::success, gv.getStatus());
    std::unique_ptr<Item> get_itm(std::move(gv.item));

    flush_vbucket_to_disk(vbid);
    evict_key(vbid, makeStoredDocKey("key"));
    store->processExpiredItem(
            *get_itm, time(nullptr) + 121, ExpireBy::Compactor);

    auto options = static_cast<get_options_t>(QUEUE_BG_FETCH |
                                                       HONOR_STATES |
                                                       TRACK_REFERENCE |
                                                       DELETE_TEMP |
                                                       HIDE_LOCKED_CAS |
                                                       TRACK_STATISTICS |
                                                       GET_DELETED_VALUE);

    // Compactions are not interlocked with writes so the expiration when driven
    // by compaction will need to bg fetch the item from disk if it is not
    // resident to ensure that we don't "expire" old versions of items.
    runBGFetcherTask();

    gv = store->get(makeStoredDocKey("key"), vbid, cookie, options);
    ASSERT_EQ(cb::engine_errc::success, gv.getStatus());

    get_itm = std::move(gv.item);
    auto get_data = const_cast<char*>(get_itm->getData());
    EXPECT_EQ(PROTOCOL_BINARY_DATATYPE_XATTR, get_itm->getDataType())
              << "Unexpected Datatype";

    cb::char_buffer value_buf{get_data, get_itm->getNBytes()};
    cb::xattr::Blob new_blob({value_buf.data(), value_buf.size()},
                             /*compressed?*/ false);

    const std::string& rev_str{"{\"rev\":10}"};
    const auto meta_str = new_blob.get("_meta");

    EXPECT_EQ(rev_str, meta_str) << "Unexpected system xattrs";
    EXPECT_TRUE(new_blob.get("foo").empty())
            << "The foo attribute should be gone";
}

TEST_P(EPBucketFullEvictionTest, GetMultiShouldNotExceedMutationWatermark) {
    // This test relies on precise memory tracking
    const auto& stats = engine->getEpStats();
    if (!stats.isMemoryTrackingEnabled()) {
        GTEST_SKIP();
    }

    ASSERT_EQ(cb::engine_errc::success,
              store->setVBucketState(vbid, vbucket_state_active, {}));
    EXPECT_LT(stats.getPreciseTotalMemoryUsed(), stats.getMaxDataSize());

    // Load a document of size 1MiB
    int valueSize = 1_MiB;
    const std::string value(valueSize, 'x');
    auto key = makeStoredDocKey("key");

    // store an item
    store_item(vbid, key, value);
    flush_vbucket_to_disk(vbid);

    // evict item
    evict_key(vbid, key);

    // check item has been removed
    auto options = static_cast<get_options_t>(
            QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | DELETE_TEMP |
            HIDE_LOCKED_CAS | TRACK_STATISTICS | GET_DELETED_VALUE);
    auto gv = store->get(key, vbid, cookie, options);
    EXPECT_EQ(cb::engine_errc::would_block, gv.getStatus());

    // set bucket quota to current memory usage
    engine->setMaxDataSize(stats.getPreciseTotalMemoryUsed());

    // run bgFetch
    runBGFetcherTask();

    auto vb = store->getVBucket(vbid);
    EXPECT_FALSE(vb->hasPendingBGFetchItems());
    EXPECT_LE(stats.getPreciseTotalMemoryUsed(), stats.getMaxDataSize());
}

TEST_P(EPBucketFullEvictionTest, BgfetchSucceedsUntilBackfillThreshold) {
    // This test involves adjusting the bucket quota for the backend. Since
    // Nexus utilises both Magma and Couchstore, manipulating the bucket quota
    // to accommodate one backend will result in failure for the other.
    if (isNexus()) {
        GTEST_SKIP();
    }
    // This test relies on precise memory tracking
    const auto& stats = engine->getEpStats();
    if (!stats.isMemoryTrackingEnabled()) {
        GTEST_SKIP();
    }

    ASSERT_EQ(cb::engine_errc::success,
              store->setVBucketState(vbid, vbucket_state_active, {}));
    EXPECT_LT(stats.getPreciseTotalMemoryUsed(), stats.getMaxDataSize());

    int valueSize = 1_MiB;

    // Load documents of size 1MiB
    const std::string value(valueSize, 'x');
    auto key0 = makeStoredDocKey("key_0");
    auto key1 = makeStoredDocKey("key_1");

    // store items
    store_item(vbid, key0, value);
    store_item(vbid, key1, value);
    flush_vbucket_to_disk(vbid, 2);

    // evict items
    evict_key(vbid, key0);
    evict_key(vbid, key1);

    // check item has been removed
    auto options = static_cast<get_options_t>(
            QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | DELETE_TEMP |
            HIDE_LOCKED_CAS | TRACK_STATISTICS | GET_DELETED_VALUE);
    auto cookie1 = create_mock_cookie();
    auto cookie2 = create_mock_cookie();

    // Couchstore sorts key pointers and retrieves the first item in the queue.
    // Initially, the queue is ["Key_1", "Key_0"], which is then sorted to
    // ["Key_0", "Key_1"]. In Magma, there is no sorting; instead, the first
    // item from the queue is popped and requested. When a new item is
    // requested, it is pushed to the front of the queue. To ensure Key_0 always
    // succeeds and Key_1 fails, we first request Key_1 ["Key_1"] and then
    // request Key_0 ["Key_0", "Key_1"].
    auto gv = store->get(key1, vbid, cookie2, options);
    EXPECT_EQ(cb::engine_errc::would_block, gv.getStatus());
    gv = store->get(key0, vbid, cookie1, options);
    EXPECT_EQ(cb::engine_errc::would_block, gv.getStatus());

    int callbackCounter = 0;
    int numSucess = 0;
    int numFailure = 0;
    int hookRun = 0;
    bool engineMaxDataSizeUpdated = false;

    // On the second run of this hook, set the bucket quota so that
    // the backfill threshold is equal to the current memory usage.
    // This will make sure the second item will fail to be BgFetched.
    engine->preCreateItemHook = [&]() {
        if (hookRun == 1) {
            engine->setMaxDataSize(
                    stats.getPreciseTotalMemoryUsed() /
                    (engine->getConfiguration().getBackfillMemThreshold() /
                     100.0f));
            engineMaxDataSizeUpdated = true;
        }
        hookRun++;
    };

    cookie1->setUserNotifyIoComplete([&callbackCounter,
                                      &numSucess,
                                      &numFailure](cb::engine_errc status) {
        if (status == cb::engine_errc::success) {
            numSucess++;
        } else {
            numFailure++;
        }
        callbackCounter++;
    });
    cookie2->setUserNotifyIoComplete([&callbackCounter,
                                      &numSucess,
                                      &numFailure](cb::engine_errc status) {
        if (status == cb::engine_errc::success) {
            numSucess++;
        } else {
            numFailure++;
        }
        callbackCounter++;
    });

    // run bgFetch
    runBGFetcherTask();

    // BGFetch should fail to allocate memory above the mutation watermark
    auto vb = store->getVBucket(vbid);
    EXPECT_FALSE(vb->hasPendingBGFetchItems());
    EXPECT_LE(stats.getPreciseTotalMemoryUsed(), stats.getMaxDataSize());
    EXPECT_EQ(1, numSucess);
    EXPECT_EQ(1, numFailure);
    EXPECT_EQ(2, callbackCounter);
    EXPECT_EQ(2, hookRun);
    EXPECT_TRUE(engineMaxDataSizeUpdated);

    destroy_mock_cookie(cookie1);
    destroy_mock_cookie(cookie2);
}

TEST_P(EPBucketFullEvictionTest, DontQueueBGFetchItemAboveBackfillThreshold) {
    // This test relies on precise memory tracking
    const auto& stats = engine->getEpStats();
    if (!stats.isMemoryTrackingEnabled()) {
        GTEST_SKIP();
    }

    ASSERT_EQ(cb::engine_errc::success,
              store->setVBucketState(vbid, vbucket_state_active, {}));
    EXPECT_LT(stats.getPreciseTotalMemoryUsed(), stats.getMaxDataSize());

    int valueSize = 1_MiB;

    // Load document of size 1MiB
    const std::string value(valueSize, 'x');
    auto key0 = makeStoredDocKey("key_0");

    // store item
    store_item(vbid, key0, value);
    flush_vbucket_to_disk(vbid);

    // evict item
    evict_key(vbid, key0);

    // try to bgFetch item
    auto options = static_cast<get_options_t>(
            QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | DELETE_TEMP |
            HIDE_LOCKED_CAS | TRACK_STATISTICS | GET_DELETED_VALUE);
    auto cookie = create_mock_cookie();

    // set bucket quota using current memory usage as 96%
    double backfillThreshold =
            engine->getConfiguration().getBackfillMemThreshold() / 100.0f;
    engine->setMaxDataSize(stats.getPreciseTotalMemoryUsed() /
                           backfillThreshold);

    auto gv = store->get(key0, vbid, cookie, options);
    EXPECT_EQ(cb::engine_errc::no_memory, gv.getStatus());

    // BGFetch queue should remain empty
    auto vb = store->getVBucket(vbid);
    EXPECT_FALSE(vb->hasPendingBGFetchItems());
    EXPECT_LE(stats.getPreciseTotalMemoryUsed(), stats.getMaxDataSize());

    destroy_mock_cookie(cookie);
}

TEST_P(EPBucketFullEvictionTest, ExpiryFindNonResidentItem) {
    EXPECT_EQ(cb::engine_errc::success,
              store->setVBucketState(vbid, vbucket_state_active, {}));

    // 1) Store item
    auto key = makeStoredDocKey("a");
    store_item(vbid, key, "v1");
    flushVBucketToDiskIfPersistent(vbid, 1);

    // 2) Grab item from disk just like the compactor would
    vb_bgfetch_queue_t q;
    vb_bgfetch_item_ctx_t ctx;
    ctx.addBgFetch(std::make_unique<FrontEndBGFetchItem>(
            nullptr, ValueFilter::VALUES_DECOMPRESSED, 0));
    auto diskDocKey = makeDiskDocKey("a");
    q[diskDocKey] = std::move(ctx);

    store->getRWUnderlying(vbid)->getMulti(vbid, q, createItemCallback);
    EXPECT_EQ(cb::engine_errc::success, q[diskDocKey].value.getStatus());
    EXPECT_EQ("v1", q[diskDocKey].value.item->getValue()->to_string_view());

    // 3) Evict item
    evict_key(vbid, key);

    auto vb = store->getVBucket(vbid);
    ASSERT_EQ(0, vb->numExpiredItems);

    // 4) Callback from the "pager" with the item.
    store->processExpiredItem(*q[diskDocKey].value.item, 0, ExpireBy::Pager);
    EXPECT_EQ(1, vb->numExpiredItems);

    flushVBucketToDiskIfPersistent(vbid, 1);
}

void EPBucketFullEvictionTest::compactionFindsNonResidentItem() {
    EXPECT_EQ(cb::engine_errc::success,
              store->setVBucketState(vbid, vbucket_state_active, {}));

    // 1) Store Av1 and persist
    auto key = makeStoredDocKey("a");
    store_item(vbid, key, "v1");
    flushVBucketToDiskIfPersistent(vbid, 1);

    // 2) Grab Av1 item from disk just like the compactor would
    vb_bgfetch_queue_t q;
    vb_bgfetch_item_ctx_t ctx;
    ctx.addBgFetch(std::make_unique<FrontEndBGFetchItem>(
            nullptr, ValueFilter::VALUES_DECOMPRESSED, 0));
    auto diskDocKey = makeDiskDocKey("a");
    q[diskDocKey] = std::move(ctx);

    store->getRWUnderlying(vbid)->getMulti(vbid, q, createItemCallback);
    EXPECT_EQ(cb::engine_errc::success, q[diskDocKey].value.getStatus());
    EXPECT_EQ("v1", q[diskDocKey].value.item->getValue()->to_string_view());

    // 3) Evict Av1
    evict_key(vbid, key);

    auto vb = store->getVBucket(vbid);
    ASSERT_EQ(0, vb->numExpiredItems);

    // 4) Callback from the "compactor" with Av1
    store->processExpiredItem(
            *q[diskDocKey].value.item, 0, ExpireBy::Compactor);

    Configuration& config = engine->getConfiguration();

    if (!config.isCompactionExpiryFetchInline()) {
        // We should not have deleted the item and should not flush anything
        flushVBucketToDiskIfPersistent(vbid, 0);

        // item should not have been expired yet, a bgfetch is required
        EXPECT_EQ(0, vb->numExpiredItems);

        // We should have queued a BGFetch for the item
        EXPECT_EQ(1, vb->getNumItems());
        ASSERT_TRUE(vb->hasPendingBGFetchItems());

        runBGFetcherTask();
    }
}

TEST_P(EPBucketFullEvictionTest, CompactionFindsNonResidentItem) {
    auto vb = store->getVBucket(vbid);
    auto highSeqno = vb->getHighSeqno();
    compactionFindsNonResidentItem();

    EXPECT_FALSE(vb->hasPendingBGFetchItems());

    // We should have expired the item
    EXPECT_EQ(1, vb->numExpiredItems);

    EXPECT_EQ(1, vb->getNumItems());
    flushVBucketToDiskIfPersistent(vbid, 1);
    EXPECT_EQ(0, vb->getNumItems());
    EXPECT_EQ(highSeqno + 2, vb->getHighSeqno());
}

TEST_P(EPBucketFullEvictionTest, MB_42295_dropCollectionBeforeExpiry) {
    auto vb = store->getVBucket(vbid);
    auto highSeqno = vb->getHighSeqno();
    // set callback which will be triggered _after_ vb->processExpiredItem
    // but _before_ the CompactionBGFetchItem is completed
    setProcessExpiredItemHook([&]() {
        CollectionsManifest cm;
        cm.remove(CollectionEntry::defaultC);
        EXPECT_EQ(setCollections(cookie, cm), cb::engine_errc::success);
        flushVBucketToDiskIfPersistent(vbid, 1);
    });
    compactionFindsNonResidentItem();

    EXPECT_FALSE(vb->hasPendingBGFetchItems());

    // We should not have expired the item (it was dropped instead)
    EXPECT_EQ(0, vb->numExpiredItems);

    // item should have been created, but no deletion generated
    // _but_, there will be a system event
    EXPECT_EQ(highSeqno + 2, vb->getHighSeqno());
    // item should still be on disk until compaction (full eviction
    // num items comes from disk)
    EXPECT_EQ(1, vb->getNumItems());
}

TEST_P(EPBucketFullEvictionTest, MB_48841_switchToReplica) {
    // Test will switch from active to replica, bgfetch runs whilst replica and
    // all pending expiries must not take affect.
    auto vb = store->getVBucket(vbid);
    auto highSeqno = vb->getHighSeqno();
    // set callback which will be triggered _after_ vb->processExpiredItem
    // but _before_ the CompactionBGFetchItem is completed.
    // Checks that the vbucket does not erroneously delete an expired item even
    // after changing state to replica
    setProcessExpiredItemHook([&]() {
        EXPECT_EQ(cb::engine_errc::success,
                  store->setVBucketState(vbid, vbucket_state_replica, {}));
    });
    compactionFindsNonResidentItem();
    // shouldn't have expired any items
    EXPECT_EQ(0, vb->numExpiredItems);
    // one document should have been created, and it should not have been
    // deleted (even though it has expired) as replicas cannot expire items
    EXPECT_EQ(highSeqno + 1, vb->getHighSeqno());
    // item should still be on disk
    EXPECT_EQ(1, vb->getNumItems());
}

/**
 * This is a valid test case (for at least magma) where the following can
 * happen:
 *
 * 1) Document "a" comes in and gets persisted (henceforth referred to as Av1)
 * 2) Update of document a happens but is not yet persisted (henceforth referred
 *    to as Av2)
 * 3) (Magma) background compaction starts and finds Av1 and calls back up to
 *    the engine to expire it but does not yet process it
 * 4) Av2 is persisted and evicted by the ItemPager to reduce memory usage
 * 5) Expiry callback (of Av1) continues and finds no document in the HashTable
 *
 * Given that we interlock flushing and compaction for couchstore buckets this
 * should not be possible for them.
 */
TEST_P(EPBucketFullEvictionTest, CompactionFindsNonResidentSupersededItem) {
    EXPECT_EQ(cb::engine_errc::success,
              store->setVBucketState(vbid, vbucket_state_active, {}));

    // 1) Store Av1 and persist
    auto key = makeStoredDocKey("a");
    store_item(vbid, key, "v1");
    flushVBucketToDiskIfPersistent(vbid, 1);

    // 2) Store Av2
    store_item(vbid, key, "v2");

    // 3) Grab Av1 item from disk just like the compactor would
    vb_bgfetch_queue_t q;
    vb_bgfetch_item_ctx_t ctx;
    ctx.addBgFetch(std::make_unique<FrontEndBGFetchItem>(
            nullptr, ValueFilter::VALUES_DECOMPRESSED, 0));
    auto diskDocKey = makeDiskDocKey("a");
    q[diskDocKey] = std::move(ctx);
    store->getRWUnderlying(vbid)->getMulti(vbid, q, createItemCallback);
    EXPECT_EQ(cb::engine_errc::success, q[diskDocKey].value.getStatus());
    EXPECT_EQ("v1", q[diskDocKey].value.item->getValue()->to_string_view());

    // 4) Flush and evict Av2
    flushVBucketToDiskIfPersistent(vbid, 1);
    evict_key(vbid, key);

    auto vb = store->getVBucket(vbid);
    ASSERT_EQ(0, vb->numExpiredItems);

    // 5) Callback from the "compactor" with Av1
    store->processExpiredItem(
            *q[diskDocKey].value.item, 0, ExpireBy::Compactor);

    Configuration& config = engine->getConfiguration();

    if (!config.isCompactionExpiryFetchInline()) {
        // compaction has queued a bgfetch, which needs to be completed
        // as if by the bgfetcher to proceed with the expiry

        EXPECT_EQ(0, vb->numExpiredItems);

        // We should not have deleted the item and should not flush anything
        flushVBucketToDiskIfPersistent(vbid, 0);

        // We should have queued a BGFetch for the item
        ASSERT_TRUE(vb->hasPendingBGFetchItems());
        runBGFetcherTask();
        EXPECT_FALSE(vb->hasPendingBGFetchItems());
    }

    // BGFetch runs and does not expire the item as the item has been superseded
    // by a newer version (Av2)
    EXPECT_EQ(0, vb->numExpiredItems);

    // Nothing to flush
    flushVBucketToDiskIfPersistent(vbid, 0);

    EXPECT_EQ(1, vb->getNumItems());
}

TEST_P(EPBucketFullEvictionTest, CompactionBGExpiryFindsTempItem) {
    EXPECT_EQ(cb::engine_errc::success,
              store->setVBucketState(vbid, vbucket_state_active, {}));

    // 1) Store Av1 and persist
    auto key = makeStoredDocKey("a");
    store_item(vbid, key, "v1");
    flushVBucketToDiskIfPersistent(vbid, 1);

    // 2) Grab Av1 item from disk just like the compactor would
    vb_bgfetch_queue_t q;
    vb_bgfetch_item_ctx_t ctx;
    ctx.addBgFetch(std::make_unique<FrontEndBGFetchItem>(
            nullptr, ValueFilter::VALUES_DECOMPRESSED, 0));
    auto diskDocKey = makeDiskDocKey("a");
    q[diskDocKey] = std::move(ctx);
    store->getRWUnderlying(vbid)->getMulti(vbid, q, createItemCallback);
    EXPECT_EQ(cb::engine_errc::success, q[diskDocKey].value.getStatus());
    EXPECT_EQ("v1", q[diskDocKey].value.item->getValue()->to_string_view());

    // 3) Evict Av1
    evict_key(vbid, key);

    auto vb = store->getVBucket(vbid);
    ASSERT_EQ(0, vb->numExpiredItems);

    setProcessExpiredItemHook([&]() {
        // 5) _After_ the bgfetch has been created (and possibly queued), but
        // before it is completed, do a concurrent get that should also
        // need a BGFetch to ensure that we expire the item correctly
        auto options = static_cast<get_options_t>(
                QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | DELETE_TEMP |
                HIDE_LOCKED_CAS | TRACK_STATISTICS | GET_DELETED_VALUE);
        auto gv = store->get(key, vbid, cookie, options);
        EXPECT_EQ(cb::engine_errc::would_block, gv.getStatus());
    });

    // 4) Callback from the "compactor" with Av1
    store->processExpiredItem(
            *q[diskDocKey].value.item, 0, ExpireBy::Compactor);

    Configuration& config = engine->getConfiguration();

    if (!config.isCompactionExpiryFetchInline()) {
        // compaction has queued a bgfetch, which needs to be completed
        // as if by the bgfetcher to proceed with the expiry

        EXPECT_EQ(0, vb->numExpiredItems);

        // We should not have deleted the item and should not flush anything
        flushVBucketToDiskIfPersistent(vbid, 0);

        // We should have queued a BGFetch for the item
        EXPECT_EQ(1, vb->getNumItems());
        ASSERT_TRUE(vb->hasPendingBGFetchItems());
    }

    // bgfetcher needs to run to complete the frontend bgfetch (and also the
    // compaction driven bgfetch if !isCompactionExpiryFetchInline),
    // and both operations should be completed (item expired by compaction,
    // cookie notified io complete for the get)
    runBGFetcherTask();
    EXPECT_FALSE(vb->hasPendingBGFetchItems());

    // We should have expired the item
    EXPECT_EQ(1, vb->numExpiredItems);

    // But it still exists on disk until we flush
    EXPECT_EQ(1, vb->getNumItems());
    flushVBucketToDiskIfPersistent(vbid, 1);

    EXPECT_EQ(0, vb->getNumItems());

    EXPECT_EQ(cb::engine_errc::success, mock_waitfor_cookie(cookie));
}

TEST_P(EPBucketFullEvictionTest, ExpiryFindsPrepareWithSameCas) {
    setVBucketStateAndRunPersistTask(
            vbid,
            vbucket_state_active,
            {{"topology", nlohmann::json::array({{"active", "replica"}})}});

    // 1) Store prepare with expiry
    auto key = makeStoredDocKey("a");
    using namespace cb::durability;
    auto pre = makePendingItem(key, "value", Requirements{Level::Majority, {}});
    pre->setVBucketId(vbid);
    pre->setExpTime(1);
    EXPECT_EQ(cb::engine_errc::sync_write_pending, setItem(*pre, cookie));
    flushVBucketToDiskIfPersistent(vbid, 1);

    auto vb = store->getVBucket(vbid);

    // 2) Set vbucket on a disk snapshot so that when we warmup we scan the
    // entire snapshot for prepares (i.e. incomplete disk snapshot)
    vb->checkpointManager->createSnapshot(2, 2, 0, {}, CheckpointType::Disk, 2);

    // 3) Seqno ack and commit the prepare
    vb->seqnoAcknowledged(
            std::shared_lock<folly::SharedMutex>(vb->getStateLock()),
            "replica",
            1 /*prepareSeqno*/);
    vb->processResolvedSyncWrites();
    flushVBucketToDiskIfPersistent(vbid, 1);

    // 4) Restart and warmup
    vb.reset();
    // Before destroying the engine, prevent createItemCallback from becoming
    // invalid
    createItemCallback = KVStoreIface::getDefaultCreateItemCallback();
    resetEngineAndWarmup();
    createItemCallback = this->engine->getCreateItemCallback();
    vb = store->getVBucket(vbid);

    {
        // Verify that the prepare is there and it's "MaybeVisible"
        auto ret = vb->ht.findForUpdate(key);
        ASSERT_TRUE(ret.pending);
        ASSERT_TRUE(ret.pending->isPreparedMaybeVisible());

        // And that the commit is there too
        ASSERT_TRUE(ret.committed);
    }

    // 5) Grab the item from disk just like the compactor would
    vb_bgfetch_queue_t q;
    vb_bgfetch_item_ctx_t ctx;
    auto diskDocKey = makeDiskDocKey("a");
    q[diskDocKey] = std::move(ctx);
    store->getRWUnderlying(vbid)->getMulti(vbid, q, createItemCallback);
    EXPECT_EQ(cb::engine_errc::success, q[diskDocKey].value.getStatus());

    // 6) Callback from the "compactor" with the item to try and expire it. We
    //    could also pretend to be the pager here.
    ASSERT_EQ(0, vb->numExpiredItems);
    store->processExpiredItem(
            *q[diskDocKey].value.item, 2, ExpireBy::Compactor);

    // Item expiry cannot take place if the MaybeVisible prepare exists.
    EXPECT_EQ(0, vb->numExpiredItems);
    {
        // Verify that the prepare is there and it's "MaybeVisible". Before the
        // fix processExpiredItem would select and replace the prepare which is
        // incorrect and causes us to have two committed items in the HashTable.
        auto ret = vb->ht.findForUpdate(key);
        ASSERT_TRUE(ret.pending);
        ASSERT_TRUE(ret.pending->isPreparedMaybeVisible());

        // And that the commit is there too
        ASSERT_TRUE(ret.committed);
    }
}

/**
 * MB-49207:
 *
 * Test that if we "pause" a bg fetch after reading the item(s) from disk but
 * before restoring them to the HashTable and update an item in this window then
 * then BgFetcher does not restore the now "old" version of the item back into
 * the HashTable.
 *
 * This particular variant tests what happens when we bg fetch to decide if we
 * should expire an item during compaction and no item was found
 */
TEST_P(EPBucketFullEvictionTest, CompactionBGExpiryNewGenerationNoItem) {
    ASSERT_EQ(cb::engine_errc::success,
              store->setVBucketState(vbid, vbucket_state_active, {}));

    // 1) Store Av1 and persist
    auto key = makeStoredDocKey("a");
    store_item(vbid, key, "v1");
    flushVBucketToDiskIfPersistent(vbid, 1);

    auto vb = store->getVBucket(vbid);

    // 2) Grab Av1 item from disk just like the compactor would
    vb_bgfetch_queue_t q;
    vb_bgfetch_item_ctx_t ctx;
    ctx.addBgFetch(std::make_unique<FrontEndBGFetchItem>(
            nullptr, ValueFilter::VALUES_DECOMPRESSED, 0));
    auto diskDocKey = makeDiskDocKey("a");
    q[diskDocKey] = std::move(ctx);
    store->getRWUnderlying(vbid)->getMulti(vbid, q, createItemCallback);
    ASSERT_EQ(cb::engine_errc::success, q[diskDocKey].value.getStatus());
    ASSERT_EQ("v1", q[diskDocKey].value.item->getValue()->to_string_view());

    // 3) Evict Av1
    evict_key(vbid, key);
    ASSERT_EQ(0, vb->numExpiredItems);

    setProcessExpiredItemHook([&]() {
        // _After_ the bgfetch has been created, but before it is completed,
        // create and evict Av2 (2nd generation of this item)
        // Once the bgfetch _is_ completed, _this_ version will be in memory
        // and is _not_ the version that the expiry was created for,
        // so should not be expired
        auto key = makeStoredDocKey("a");
        store_item(vbid, key, "v2");
        flushVBucketToDiskIfPersistent(vbid, 1);
        evict_key(vbid, key);
    });

    // 4) Callback from the "compactor" with Av1
    store->processExpiredItem(
            *q[diskDocKey].value.item, 0, ExpireBy::Compactor);

    Configuration& config = engine->getConfiguration();

    if (!config.isCompactionExpiryFetchInline()) {
        // compaction has queued a bgfetch, which needs to be completed
        // as if by the bgfetcher to proceed with the expiry
        ASSERT_EQ(0, vb->numExpiredItems);

        // We should not have deleted the item and should not flush anything
        flushVBucketToDiskIfPersistent(vbid, 0);

        // We should have queued a BGFetch for the item
        EXPECT_EQ(1, vb->getNumItems());
        ASSERT_TRUE(vb->hasPendingBGFetchItems());

        runBGFetcherTask();
        ASSERT_FALSE(vb->hasPendingBGFetchItems());
    }

    // the newer version of the doc was correctly not expired
    EXPECT_EQ(0, vb->numExpiredItems);
}

/**
 * MB-49207:
 *
 * Test that if we "pause" a bg fetch after reading the item(s) from disk but
 * before restoring them to the HashTable and update an item in this window then
 * then BgFetcher does not restore the now "old" version of the item back into
 * the HashTable.
 *
 * This particular variant tests what happens when we bg fetch to decide if we
 * should expire an item during compaction and a temp item was found
 */
TEST_P(EPBucketFullEvictionTest, CompactionBGExpiryNewGenerationTempItem) {
    ASSERT_EQ(cb::engine_errc::success,
              store->setVBucketState(vbid, vbucket_state_active, {}));

    // 1) Store Av1 and persist
    auto key = makeStoredDocKey("a");
    store_item(vbid, key, "v1");
    flushVBucketToDiskIfPersistent(vbid, 1);

    auto vb = store->getVBucket(vbid);

    // 2) Grab Av1 item from disk just like the compactor would
    vb_bgfetch_queue_t q;
    vb_bgfetch_item_ctx_t ctx;
    ctx.addBgFetch(std::make_unique<FrontEndBGFetchItem>(
            nullptr, ValueFilter::VALUES_DECOMPRESSED, 0));
    auto diskDocKey = makeDiskDocKey("a");
    q[diskDocKey] = std::move(ctx);
    store->getRWUnderlying(vbid)->getMulti(vbid, q, createItemCallback);
    ASSERT_EQ(cb::engine_errc::success, q[diskDocKey].value.getStatus());
    ASSERT_EQ("v1", q[diskDocKey].value.item->getValue()->to_string_view());

    // 3) Evict Av1
    evict_key(vbid, key);
    ASSERT_EQ(0, vb->numExpiredItems);

    setProcessExpiredItemHook([this]() {
        // 5b) Create and evict Av2 (2nd generation of this item)
        auto key = makeStoredDocKey("a");
        store_item(vbid, key, "v2");
        flushVBucketToDiskIfPersistent(vbid, 1);
        evict_key(vbid, key);

        // 5c) Another get to bring our temp item back
        auto options = static_cast<get_options_t>(
                QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | DELETE_TEMP |
                HIDE_LOCKED_CAS | TRACK_STATISTICS | GET_DELETED_VALUE);

        auto gv = store->get(key, vbid, cookie, options);

        auto vb = store->getVBucket(vbid);
        ASSERT_TRUE(vb);

        auto res = vb->ht.findForUpdate(key);
        ASSERT_TRUE(res.committed);
        ASSERT_TRUE(res.committed->isTempInitialItem());
    });

    // 4) Callback from the "compactor" with Av1
    store->processExpiredItem(
            *q[diskDocKey].value.item, 0, ExpireBy::Compactor);

    Configuration& config = engine->getConfiguration();

    if (!config.isCompactionExpiryFetchInline()) {
        // compaction has queued a bgfetch, which needs to be completed
        // as if by the bgfetcher to proceed with the expiry

        ASSERT_EQ(0, vb->numExpiredItems);

        // We should not have deleted the item and should not flush anything
        flushVBucketToDiskIfPersistent(vbid, 0);

        // We should have queued a BGFetch for the item
        ASSERT_EQ(1, vb->getNumItems());
        ASSERT_TRUE(vb->hasPendingBGFetchItems());

        // 5a) Start a fetch and read Av1 from disk, but don't check the HT
        // result yet
        runBGFetcherTask();
        ASSERT_FALSE(vb->hasPendingBGFetchItems());
    }

    auto res = vb->ht.findForUpdate(key);
    ASSERT_TRUE(res.committed);
    EXPECT_FALSE(res.committed->isDeleted());
}

TEST_P(EPBucketFullEvictionTest, UnDelWithPrepare) {
    setVBucketStateAndRunPersistTask(
            vbid,
            vbucket_state_active,
            {{"topology", nlohmann::json::array({{"active", "replica"}})}});

    // 1) Store, delete, and persist the item. We need to do this to ensure that
    //    the bloom filter tells us to go to disk when we try gets if there is
    //    no delete in the HashTable.
    auto key = makeStoredDocKey("key");
    storeAndDeleteItem(vbid, key, "value");
    auto vb = store->getVBucket(vbid);
    EXPECT_EQ(0, vb->getNumItems());

    // 1) Store the new item and persist
    store_item(vbid, key, "value");
    flushVBucketToDiskIfPersistent(vbid, 1);
    EXPECT_EQ(1, vb->getNumItems());

    // 2) Store the new item but don't persist it yet. We want to test what
    //    happens when it's dirty.
    delete_item(vbid, key);

    // 1 because we haven't persisted the delete yet
    EXPECT_EQ(1, vb->getNumItems());

    // 3) Get now returns not found
    auto options = static_cast<get_options_t>(
            QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | DELETE_TEMP |
            HIDE_LOCKED_CAS | TRACK_STATISTICS);
    auto gv = getInternal(key, vbid, cookie, ForGetReplicaOp::No, options);
    EXPECT_EQ(cb::engine_errc::no_such_key, gv.getStatus());

    // 4) Add prepare
    auto prepare = makePendingItem(key, "value");
    EXPECT_EQ(cb::engine_errc::sync_write_pending, addItem(*prepare, cookie));

    // 1 because we haven't persisted the delete yet
    EXPECT_EQ(1, vb->getNumItems());

    // 5) Check that the HashTable state is now correct
    {
        auto htRes = vb->ht.findForUpdate(key);
        ASSERT_TRUE(htRes.committed);
        EXPECT_TRUE(htRes.committed->isDeleted());
        EXPECT_TRUE(htRes.pending);
    }

    flushVBucketToDiskIfPersistent(vbid, 2);
    EXPECT_EQ(0, vb->getNumItems());
}

TEST_P(EPBucketFullEvictionTest, RaceyFetchingMetaBgFetch) {
    setVBucketStateAndRunPersistTask(vbid, vbucket_state_active);

    auto key = makeStoredDocKey("key");
    store_item(vbid,
               key,
               "ohno",
               0 /*exptime*/,
               {cb::engine_errc::success} /*expected*/,
               PROTOCOL_BINARY_RAW_BYTES);
    flushVBucketToDiskIfPersistent(vbid, 1);

    auto vb = store->getVBucket(vbid);
    ASSERT_TRUE(vb);

    auto oldCas = vb->ht.findForUpdate(key).committed->getCas();

    const char* msg;
    store->evictKey(key, vbid, &msg);

    auto options = static_cast<get_options_t>(
            QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | DELETE_TEMP |
            HIDE_LOCKED_CAS | TRACK_STATISTICS | GET_DELETED_VALUE);

    ASSERT_EQ(cb::engine_errc::would_block,
              getMetaStatus(store->getMetaData(key, vbid, cookie)));

    auto* bucket = dynamic_cast<MockEPBucket*>(engine->getKVBucket());
    auto& bgFetcher = bucket->getBgFetcher(vbid, /* distributionKey */ 0);

    bgFetcher.preCompleteHook = [this, &key, &options]() {
        store_item(vbid,
                   key,
                   "value",
                   0 /*exptime*/,
                   {cb::engine_errc::success} /*expected*/,
                   PROTOCOL_BINARY_RAW_BYTES);
        flushVBucketToDiskIfPersistent(vbid, 1);
        const char* unused;
        store->evictKey(key, vbid, &unused);

        if (isFullEviction()) {
            // Need to make the item "temp" for the bg fetcher to consider
            // completing this fetch
            auto gv = store->get(key, vbid, cookie, options);
        } else {
            auto vb = store->getVBucket(vbid);
            ASSERT_TRUE(vb);

            auto res = vb->ht.findForUpdate(key);
            ASSERT_TRUE(res.committed);
            ASSERT_FALSE(res.committed->getValue());
        }
    };

    runBGFetcherTask();

    auto res = vb->ht.findForUpdate(key);
    ASSERT_TRUE(res.committed);
    EXPECT_FALSE(res.committed->isResident());
    EXPECT_NE(oldCas, res.committed->getCas());
}

/**
 * Verify that when getIf is used it only fetches the metdata from disk for
 * the filter, and not the complete document.
 * Negative case where filter doesn't match.
**/
TEST_P(EPBucketTest, getIfOnlyFetchesMetaForFilterNegative) {
    // Store an item, then eject it.
    auto item = make_item(vbid, makeStoredDocKey("key"), "value");
    EXPECT_EQ(cb::engine_errc::success, store->set(item, cookie));
    flush_vbucket_to_disk(vbid);
    evict_key(item.getVBucketId(), item.getKey());

    // Setup a lambda for how we want to call get_if() - filter always returns
    // false.
    auto do_getIf = [this]() {
        return engine->getIfInner(*cookie,
                                  makeStoredDocKey("key"),
                                  vbid,
                                  [](const item_info& info) { return false; });
    };

    auto& stats = engine->getEpStats();
    ASSERT_EQ(0, stats.bg_fetched);
    ASSERT_EQ(0, stats.bg_meta_fetched);

    if (!fullEviction()) {
        // Value-only should reject (via filter) on first attempt (no need to
        // go to disk).
        auto res = do_getIf();
        EXPECT_EQ(cb::engine_errc::success, res.first);
        EXPECT_EQ(nullptr, res.second.get());

    } else {
        // First attempt should return EWOULDBLOCK (as the item has been evicted
        // and we need to fetch).
        auto res = do_getIf();
        EXPECT_EQ(cb::engine_errc::would_block, res.first);

        // Manually run the BGFetcher task; to fetch the outstanding meta fetch.
        // requests (for the same key).
        runBGFetcherTask();
        EXPECT_EQ(0, stats.bg_fetched);
        EXPECT_EQ(1, stats.bg_meta_fetched);

        // Second attempt - should succeed this time, without a match.
        res = do_getIf();
        EXPECT_EQ(cb::engine_errc::success, res.first);
        EXPECT_EQ(nullptr, res.second.get());
    }
}

/**
 * Verify that when getIf is used it only fetches the metdata from disk for
 * the filter, and not the complete document.
 * Positive case where filter does match.
**/
TEST_P(EPBucketTest, getIfOnlyFetchesMetaForFilterPositive) {
    // Store an item, then eject it.
    auto item = make_item(vbid, makeStoredDocKey("key"), "value");
    EXPECT_EQ(cb::engine_errc::success, store->set(item, cookie));
    flush_vbucket_to_disk(vbid);
    evict_key(item.getVBucketId(), item.getKey());

    // Setup a lambda for how we want to call get_if() - filter always returns
    // true.
    auto do_getIf = [this]() {
        return engine->getIfInner(*cookie,
                                  makeStoredDocKey("key"),
                                  vbid,
                                  [](const item_info& info) { return true; });
    };

    auto& stats = engine->getEpStats();
    ASSERT_EQ(0, stats.bg_fetched);
    ASSERT_EQ(0, stats.bg_meta_fetched);

    if (!fullEviction()) {
        // Value-only should match filter on first attempt, and then return
        // bgfetch to get the body.
        auto res = do_getIf();
        EXPECT_EQ(cb::engine_errc::would_block, res.first);
        EXPECT_EQ(nullptr, res.second.get());

        // Manually run the BGFetcher task; to fetch the outstanding body.
        runBGFetcherTask();
        EXPECT_EQ(1, stats.bg_fetched);
        ASSERT_EQ(0, stats.bg_meta_fetched);

        res = do_getIf();
        EXPECT_EQ(cb::engine_errc::success, res.first);
        ASSERT_NE(nullptr, res.second.get());
        Item* epItem = static_cast<Item*>(res.second.get());
        ASSERT_NE(nullptr, epItem->getValue().get().get());
        EXPECT_EQ("value", epItem->getValue()->to_string_view());

    } else {
        // First attempt should return would_block (as the item has been evicted
        // and we need to fetch).
        auto res = do_getIf();
        EXPECT_EQ(cb::engine_errc::would_block, res.first);

        // Manually run the BGFetcher task; to fetch the outstanding meta fetch.
        runBGFetcherTask();
        EXPECT_EQ(0, stats.bg_fetched);
        EXPECT_EQ(1, stats.bg_meta_fetched);

        // Second attempt - should get as far as applying the filter, but
        // will need to go to disk a second time for the body.
        res = do_getIf();
        EXPECT_EQ(cb::engine_errc::would_block, res.first);

        // Manually run the BGFetcher task; this time to fetch the body.
        runBGFetcherTask();
        EXPECT_EQ(1, stats.bg_fetched);
        EXPECT_EQ(1, stats.bg_meta_fetched);

        // Third call to getIf - should have result now.
        res = do_getIf();
        EXPECT_EQ(cb::engine_errc::success, res.first);
        ASSERT_NE(nullptr, res.second.get());
        Item* epItem = static_cast<Item*>(res.second.get());
        ASSERT_NE(nullptr, epItem->getValue().get().get());
        EXPECT_EQ("value", epItem->getValue()->to_string_view());
    }
}

/**
 * Verify that a get of a deleted item with no value successfully
 * returns an item
 */
TEST_P(EPBucketTest, getDeletedItemWithNoValue) {
    const DocKeyView dockey("key", DocKeyEncodesCollectionId::No);

    // Store an item
    store_item(vbid, dockey, "value");

    // Trigger a flush to disk
    flush_vbucket_to_disk(vbid);

    uint64_t cas = 0;
    mutation_descr_t mutation_descr;
    ASSERT_EQ(cb::engine_errc::success,
              store->deleteItem(dockey,
                                cas,
                                vbid,
                                /*cookie*/ cookie,
                                {},
                                {},
                                /*itemMeta*/ nullptr,
                                mutation_descr));

    // Ensure that the delete has been persisted
    flush_vbucket_to_disk(vbid);

    auto options = static_cast<get_options_t>(QUEUE_BG_FETCH |
                                                       HONOR_STATES |
                                                       TRACK_REFERENCE |
                                                       DELETE_TEMP |
                                                       HIDE_LOCKED_CAS |
                                                       TRACK_STATISTICS |
                                                       GET_DELETED_VALUE);

    GetValue gv = store->get(makeStoredDocKey("key"), vbid, cookie, options);
    EXPECT_EQ(cb::engine_errc::would_block, gv.getStatus());

    runBGFetcherTask();

    // The Get should succeed in this case
    gv = store->get(makeStoredDocKey("key"), vbid, cookie, options);
    EXPECT_EQ(cb::engine_errc::success, gv.getStatus());

    // Ensure that the item is deleted and the value length is zero
    Item* itm = gv.item.get();
    value_t value = itm->getValue();
    EXPECT_EQ(0, value->valueSize());
    EXPECT_TRUE(itm->isDeleted());
}

/**
 * Verify that a get of a deleted item with value successfully
 * returns an item
 */
TEST_P(EPBucketTest, getDeletedItemWithValue) {
    const DocKeyView dockey("key", DocKeyEncodesCollectionId::No);

    // Store an item
    store_item(vbid, dockey, "value");

    // Trigger a flush to disk
    flush_vbucket_to_disk(vbid);

    auto item = make_item(vbid, dockey, "deletedvalue");
    item.setDeleted();
    EXPECT_EQ(cb::engine_errc::success, store->set(item, cookie));
    flush_vbucket_to_disk(vbid);

    //Perform a get
    auto options = static_cast<get_options_t>(QUEUE_BG_FETCH |
                                                       HONOR_STATES |
                                                       TRACK_REFERENCE |
                                                       DELETE_TEMP |
                                                       HIDE_LOCKED_CAS |
                                                       TRACK_STATISTICS |
                                                       GET_DELETED_VALUE);

    GetValue gv = store->get(dockey, vbid, cookie, options);
    EXPECT_EQ(cb::engine_errc::would_block, gv.getStatus());

    runBGFetcherTask();

    // The Get should succeed in this case
    gv = store->get(dockey, vbid, cookie, options);
    EXPECT_EQ(cb::engine_errc::success, gv.getStatus());

    // Ensure that the item is deleted and the value matches
    Item* itm = gv.item.get();
    EXPECT_EQ("deletedvalue", itm->getValue()->to_string_view());
    EXPECT_TRUE(itm->isDeleted());
}

/**
 * Verify that a get of a non-resident item is returned compressed to client
 * iff client supports Snappy.
 */
TEST_P(EPBucketTest, GetNonResidentCompressed) {
    // Setup: Change bucket to passive compression.
    engine->setCompressionMode("passive");

    // Setup: Store item then evict.
    const DocKeyView dockey("key", DocKeyEncodesCollectionId::No);
    store_item(vbid,
               dockey,
               "\"A JSON value which repeated strings so will compress "
               "compress compress compress.\"");
    flush_vbucket_to_disk(vbid);

    auto doGet = [&] {
        evict_key(vbid, dockey);
        auto options = static_cast<get_options_t>(
                QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | DELETE_TEMP |
                HIDE_LOCKED_CAS | TRACK_STATISTICS | GET_DELETED_VALUE);
        GetValue gv = store->get(dockey, vbid, cookie, options);
        EXPECT_EQ(cb::engine_errc::would_block, gv.getStatus());
        runBGFetcherTask();

        // The Get should succeed in this case
        gv = store->get(dockey, vbid, cookie, options);
        EXPECT_EQ(cb::engine_errc::success, gv.getStatus());
        return std::move(gv.item);
    };

    // Test 1: perform a get when snappy is supported.
    // Check the item is returned compressed
    const auto Json = PROTOCOL_BINARY_DATATYPE_JSON;
    const auto JsonSnappy = Json | PROTOCOL_BINARY_DATATYPE_SNAPPY;
    cookie_to_mock_cookie(cookie)->setDatatypeSupport(JsonSnappy);

    auto item = doGet();
    auto& config = engine->getConfiguration();

    if (isMagma() && !config.isMagmaPerDocumentCompressionEnabled()) {
        EXPECT_EQ(Json, item->getDataType());
    } else {
        EXPECT_EQ(JsonSnappy, item->getDataType());
    }

    // Test 2: perform a get when snappy is not supported.
    // Check the item is returned uncompressed.
    cookie_to_mock_cookie(cookie)->setDatatypeSupport(Json);
    item = doGet();
    EXPECT_EQ(Json, item->getDataType());
}

//Test to verify the behavior in the condition where
//memOverhead is greater than the bucket quota
TEST_P(EPBucketTest, memOverheadMemoryCondition) {
    //Limit the bucket quota to 200K
    Configuration& config = engine->getConfiguration();
    engine->setMaxDataSize(204800);

    //Ensure the memOverhead is greater than the bucket quota
    auto& stats = engine->getEpStats();
    stats.coreLocal.get()->memOverhead += config.getMaxSize() + 1;

    // Fill bucket until we hit ENOMEM - note storing via external
    // API (epstore) so we trigger the memoryCondition() code in the event of
    // cb::engine_errc::no_memory.
    size_t count = 0;
    const std::string value(512, 'x'); // 512B value to use for documents.
    cb::engine_errc result;
    auto dummyCookie = std::make_unique<MockCookie>(engine.get());
    for (result = cb::engine_errc::success; result == cb::engine_errc::success;
         count++) {
        auto item = make_item(vbid,
                              makeStoredDocKey("key_" + std::to_string(count)),
                              value);
        uint64_t cas;
        result = engine->storeInner(
                *dummyCookie, item, cas, StoreSemantics::Set, {}, false);
    }

    ASSERT_EQ(cb::engine_errc::no_memory, result);
}

// MB-26907: Test that the item count is properly updated upon an expiry for
//           both value and full eviction.
TEST_P(EPBucketTest, expiredItemCount) {
    // Create a item with an expiry time
    auto key = makeStoredDocKey("key");
    auto item = make_item(
            vbid, key, "expire value", ep_convert_to_expiry_time(290));
    ASSERT_EQ(cb::engine_errc::success, store->set(item, cookie));

    flush_vbucket_to_disk(vbid);
    ASSERT_EQ(1, store->getVBucket(vbid)->getNumItems());
    ASSERT_EQ(0, store->getVBucket(vbid)->numExpiredItems);
    // Travel past expiry time
    TimeTraveller missy(64000);

    // Trigger expiry on a GET
    auto gv = store->get(key, vbid, cookie, NONE);
    EXPECT_EQ(cb::engine_errc::no_such_key, gv.getStatus());

    flush_vbucket_to_disk(vbid);

    EXPECT_EQ(0, store->getVBucket(vbid)->getNumItems());
    EXPECT_EQ(1, store->getVBucket(vbid)->numExpiredItems);
}

/**
 * MB-75810: Compaction calls the expiry callback for every vBucket, but only an
 * active vBucket can expire an item. A non-active vBucket must not read the
 * value of an expired XATTR item from disk only to discard it.
 */
TEST_P(EPBucketTest, CompactionExpiryReadsValueOnlyIfActive) {
    using namespace ::testing;

    // An expired XATTR item without its value, as compaction passes it to
    // the expiry callback when the value is not in the (magma) key index.
    Item item(makeStoredDocKey("key"),
              0 /*flags*/,
              1 /*exptime*/,
              nullptr,
              0,
              PROTOCOL_BINARY_DATATYPE_XATTR,
              0 /*cas*/,
              1 /*seqno*/,
              vbid);

    auto& mockKVStore = MockKVStore::replaceRWKVStoreWithMock(*store, 0);

    for (auto state :
         {vbucket_state_replica, vbucket_state_pending, vbucket_state_dead}) {
        ASSERT_EQ(cb::engine_errc::success,
                  store->setVBucketState(vbid, state));
        EXPECT_CALL(mockKVStore, get(_, vbid, _)).Times(0);
        store->processExpiredItem(item, 0, ExpireBy::Compactor);
        Mock::VerifyAndClearExpectations(&mockKVStore);
    }

    // An active vBucket must still read the value to run the pre-expiry hook.
    ASSERT_EQ(cb::engine_errc::success,
              store->setVBucketState(vbid, vbucket_state_active));
    EXPECT_CALL(mockKVStore, get(DiskDocKey{item}, vbid, _))
            .WillOnce([](auto&&...) {
                return GetValue{cb::engine_errc::no_such_key};
            });
    store->processExpiredItem(item, 0, ExpireBy::Compactor);
    Mock::VerifyAndClearExpectations(&mockKVStore);

    MockKVStore::restoreOriginalRWKVStore(*store);
}

// MB-48577, Replace operations are blocked until traffic has been enabled.
TEST_P(EPBucketTest, replaceRequiresEnabledTraffic) {
    auto key = makeStoredDocKey("key");
    auto item = make_item(vbid, key, "value2");
    store_item(vbid, key, "value1");
    flush_vbucket_to_disk(vbid);
    engine->public_enableTraffic(false);
    EXPECT_EQ(cb::engine_errc::temporary_failure,
              engine->storeIfInner(*cookie,
                                   item,
                                   0,
                                   StoreSemantics::Replace,
                                   {},
                                   {},
                                   false)
                      .first);
    engine->public_enableTraffic(true);
    EXPECT_EQ(cb::engine_errc::success,
              engine->storeIfInner(*cookie,
                                   item,
                                   0,
                                   StoreSemantics::Replace,
                                   {},
                                   {},
                                   false)
                      .first);
}

TEST_P(EPBucketTest, mutationOperationsTmpfaiIfTakeoverBackedUp) {
    using namespace ::testing;

    auto key = makeStoredDocKey("key");
    auto item = make_item(vbid, key, "value");

    auto expectMutationsToReturn = [&](auto matcher) {
        EXPECT_THAT(store->add(item, cookie), matcher);
        EXPECT_THAT(store->set(item, cookie), matcher);
        EXPECT_THAT(store->replace(item, cookie), matcher);
        EXPECT_THAT(store->getAndUpdateTtl(key, vbid, cookie, 0).getStatus(),
                    matcher);
        {
            uint64_t cas = 0;
            mutation_descr_t mutation_descr;
            EXPECT_THAT(store->deleteItem(key,
                                          cas,
                                          vbid,
                                          cookie,
                                          {},
                                          {},
                                          nullptr,
                                          mutation_descr),
                        matcher);
        }
    };

    expectMutationsToReturn(Ne(cb::engine_errc::temporary_failure));
    store->getVBucket(vbid)->setTakeoverBackedUpState(true);
    expectMutationsToReturn(Eq(cb::engine_errc::temporary_failure));
}

TEST_P(EPBucketBloomFilterParameterizedTest, store_if_throws) {
    // You can't keep returning GetItemInfo
    cb::StoreIfPredicate predicate =
            [](const std::optional<item_info>& existing,
               cb::vbucket_info vb) -> cb::StoreIfStatus {
        return cb::StoreIfStatus::GetItemInfo;
    };

    auto key = makeStoredDocKey("key");
    auto item = make_item(vbid, key, "value2");

    store_item(vbid, key, "value1");
    flush_vbucket_to_disk(vbid);
    evict_key(vbid, key);

    if (fullEviction()) {
        EXPECT_NO_THROW(engine->storeIfInner(*cookie,
                                             item,
                                             0 /*cas*/,
                                             StoreSemantics::Set,
                                             predicate,
                                             {},
                                             false));
        runBGFetcherTask();
    }

    // If the itemInfo exists, you can't ask for it again - so expect throw
    EXPECT_THROW(engine->storeIfInner(*cookie,
                                      item,
                                      0 /*cas*/,
                                      StoreSemantics::Set,
                                      predicate,
                                      {},
                                      false),
                 std::logic_error);
}

TEST_P(EPBucketBloomFilterParameterizedTest, store_if) {
    struct TestData {
        TestData(StoredDocKey key,
                 cb::StoreIfPredicate predicate,
                 cb::engine_errc expectedVEStatus,
                 cb::engine_errc expectedFEStatus)
            : key(std::move(key)),
              predicate(std::move(predicate)),
              expectedVEStatus(expectedVEStatus),
              expectedFEStatus(expectedFEStatus) {
        }

        const StoredDocKey key;
        const cb::StoreIfPredicate predicate;
        const cb::engine_errc expectedVEStatus;
        const cb::engine_errc expectedFEStatus;
        cb::engine_errc actualStatus;
    };

    std::vector<TestData> testData;
    cb::StoreIfPredicate predicate1 =
            [](const std::optional<item_info>& existing,
               cb::vbucket_info vb) -> cb::StoreIfStatus {
        return cb::StoreIfStatus::Continue;
    };
    cb::StoreIfPredicate predicate2 =
            [](const std::optional<item_info>& existing,
               cb::vbucket_info vb) -> cb::StoreIfStatus {
        return cb::StoreIfStatus::Fail;
    };
    cb::StoreIfPredicate predicate3 =
            [](const std::optional<item_info>& existing,
               cb::vbucket_info vb) -> cb::StoreIfStatus {
        if (existing.has_value()) {
            return cb::StoreIfStatus::Continue;
        }
        return cb::StoreIfStatus::GetItemInfo;
    };
    cb::StoreIfPredicate predicate4 =
            [](const std::optional<item_info>& existing,
               cb::vbucket_info vb) -> cb::StoreIfStatus {
        if (existing.has_value()) {
            return cb::StoreIfStatus::Fail;
        }
        return cb::StoreIfStatus::GetItemInfo;
    };

    testData.emplace_back(makeStoredDocKey("key1"),
                          predicate1,
                          cb::engine_errc::success,
                          cb::engine_errc::success);
    testData.emplace_back(makeStoredDocKey("key2"),
                          predicate2,
                          cb::engine_errc::predicate_failed,
                          cb::engine_errc::predicate_failed);
    testData.emplace_back(makeStoredDocKey("key3"),
                          predicate3,
                          cb::engine_errc::success,
                          cb::engine_errc::would_block);
    testData.emplace_back(makeStoredDocKey("key4"),
                          predicate4,
                          cb::engine_errc::predicate_failed,
                          cb::engine_errc::would_block);

    for (auto& test : testData) {
        store_item(vbid, test.key, "value");
        flush_vbucket_to_disk(vbid);
        evict_key(vbid, test.key);
        auto item = make_item(vbid, test.key, "new_value");
        test.actualStatus = engine->storeIfInner(*cookie,
                                                 item,
                                                 0 /*cas*/,
                                                 StoreSemantics::Set,
                                                 test.predicate,
                                                 {},
                                                 false)
                                    .first;
        if (test.actualStatus == cb::engine_errc::success) {
            flush_vbucket_to_disk(vbid);
        }
    }

    for (size_t i = 0; i < testData.size(); i++) {
        if (!fullEviction()) {
            EXPECT_EQ(testData[i].expectedVEStatus, testData[i].actualStatus)
                    << "Failed value_only iteration " + std::to_string(i);
        } else {
            EXPECT_EQ(testData[i].expectedFEStatus, testData[i].actualStatus)
                    << "Failed full_eviction iteration " + std::to_string(i);
        }
    }

    if (fullEviction()) {
        runBGFetcherTask();
        for (auto& i : testData) {
            if (i.actualStatus == cb::engine_errc::would_block) {
                auto item = make_item(vbid, i.key, "new_value");
                auto status = engine->storeIfInner(*cookie,
                                                   item,
                                                   0 /*cas*/,
                                                   StoreSemantics::Set,
                                                   i.predicate,
                                                   {},
                                                   false);
                // The second run should result the same as VE
                EXPECT_EQ(i.expectedVEStatus, status.first);
            }
        }
    }
}

TEST_P(EPBucketBloomFilterParameterizedTest, store_if_fe_interleave) {
    if (!fullEviction()) {
        return;
    }

    cb::StoreIfPredicate predicate =
            [](const std::optional<item_info>& existing,
               cb::vbucket_info vb) -> cb::StoreIfStatus {
        if (existing.has_value()) {
            return cb::StoreIfStatus::Continue;
        }
        return cb::StoreIfStatus::GetItemInfo;
    };

    auto key = makeStoredDocKey("key");
    auto item = make_item(vbid, key, "value2");

    store_item(vbid, key, "value1");
    flush_vbucket_to_disk(vbid);
    evict_key(vbid, key);

    EXPECT_EQ(cb::engine_errc::would_block,
              engine->storeIfInner(*cookie,
                                   item,
                                   0 /*cas*/,
                                   StoreSemantics::Set,
                                   predicate,
                                   {},
                                   false)
                      .first);

    // expect another store to the same key to be told the same, even though the
    // first store has populated the store with a temp item
    EXPECT_EQ(cb::engine_errc::would_block,
              engine->storeIfInner(*cookie,
                                   item,
                                   0 /*cas*/,
                                   StoreSemantics::Set,
                                   predicate,
                                   {},
                                   false)
                      .first);

    runBGFetcherTask();
    EXPECT_EQ(cb::engine_errc::success,
              engine->storeIfInner(*cookie,
                                   item,
                                   0 /*cas*/,
                                   StoreSemantics::Set,
                                   predicate,
                                   {},
                                   false)
                      .first);
}

// Demonstrate the couchstore issue affects get - if we have multiple gets in
// one batch and the keys are crafted in such a way, we will skip out the get
// of the one key which really does exist.
TEST_P(EPBucketFullEvictionNoBloomFilterTest, MB_29816) {
    auto key = makeStoredDocKey("005");
    store_item(vbid, key, "value");
    flush_vbucket_to_disk(vbid);
    evict_key(vbid, key);

    auto key2 = makeStoredDocKey("004");
    auto options = static_cast<get_options_t>(
            QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | DELETE_TEMP |
            HIDE_LOCKED_CAS | TRACK_STATISTICS);
    auto gv = store->get(key, vbid, cookie, options);
    EXPECT_EQ(cb::engine_errc::would_block, gv.getStatus());
    gv = store->get(key2, vbid, cookie, options);
    EXPECT_EQ(cb::engine_errc::would_block, gv.getStatus());

    runBGFetcherTask();

    // Get the keys again
    gv = store->get(key, vbid, cookie, options);
    ASSERT_EQ(cb::engine_errc::success, gv.getStatus())
            << "key:005 should have been found";

    gv = store->get(key2, vbid, cookie, options);
    ASSERT_EQ(cb::engine_errc::no_such_key, gv.getStatus());
}

/**
 * MB-49207:
 *
 * Test that if we "pause" a bg fetch after reading the item(s) from disk but
 * before restoring them to the HashTable and update an item in this window then
 * then BgFetcher does not restore the now "old" version of the item back into
 * the HashTable.
 *
 * This particular variant tests what happens when we restore deleted metadata
 */
TEST_P(EPBucketFullEvictionNoBloomFilterTest, RaceyFetchingDeletedMetaBgFetch) {
    setVBucketStateAndRunPersistTask(vbid, vbucket_state_active);
    auto key = makeStoredDocKey("key");

    auto vb = store->getVBucket(vbid);
    ASSERT_TRUE(vb);

    const char* msg;
    store->evictKey(key, vbid, &msg);

    auto options = static_cast<get_options_t>(
            QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | DELETE_TEMP |
            HIDE_LOCKED_CAS | TRACK_STATISTICS | GET_DELETED_VALUE);

    ASSERT_EQ(cb::engine_errc::would_block,
              getMetaStatus(store->getMetaData(key, vbid, cookie)));

    auto* bucket = dynamic_cast<MockEPBucket*>(engine->getKVBucket());
    auto& bgFetcher = bucket->getBgFetcher(vbid, /* distributionKey */ 0);

    bgFetcher.preCompleteHook = [this, &key, &options]() {
        store_item(vbid,
                   key,
                   "value",
                   0 /*exptime*/,
                   {cb::engine_errc::success} /*expected*/,
                   PROTOCOL_BINARY_RAW_BYTES);
        flushVBucketToDiskIfPersistent(vbid, 1);

        const char* unused;
        store->evictKey(key, vbid, &unused);

        // Need to make the item "temp" for the bg fetcher to consider
        // completing the bgfetch
        auto gv = store->get(key, vbid, cookie, options);

        auto vb = store->getVBucket(vbid);
        ASSERT_TRUE(vb);

        auto res = vb->ht.findForUpdate(key);
        ASSERT_TRUE(res.committed);
        ASSERT_TRUE(res.committed->isTempInitialItem());
    };

    runBGFetcherTask();

    auto res = vb->ht.findForUpdate(key);
    ASSERT_TRUE(res.committed);
    EXPECT_FALSE(res.committed->isResident());
    EXPECT_FALSE(res.committed->isTempNonExistentItem());
}

/// MB-64150: Keep tempNonExistent and tempNonDeleted items in the HT
TEST_P(EPBucketFullEvictionNoBloomFilterTest, GetKeyStatsTempPreserved) {
    setVBucketStateAndRunPersistTask(vbid, vbucket_state_active);
    const auto key = makeStoredDocKey("key");
    key_stats kstats;

    ASSERT_EQ(cb::engine_errc::would_block,
              store->getKeyStats(key, vbid, *cookie, kstats, WantsDeleted::Yes))
            << "Expected to need to go to disk to get key stats";

    // Manually run the BGFetcher task; creates tempNonExistent item.
    runBGFetcherTask();
    ASSERT_EQ(cb::engine_errc::no_such_key,
              store->getKeyStats(key, vbid, *cookie, kstats, WantsDeleted::Yes))
            << "Expected to not find the key";

    // Keep the temp item in the HT.
    EXPECT_EQ(cb::engine_errc::no_such_key,
              store->getKeyStats(key, vbid, *cookie, kstats, WantsDeleted::Yes))
            << "Expected to not find the key and not require BGFetch";
}

/// MB-64150: Keep tempNonExistent and tempNonDeleted items in the HT
TEST_P(EPBucketFullEvictionNoBloomFilterTest, DeleteTempPreserved) {
    setVBucketStateAndRunPersistTask(vbid, vbucket_state_active);
    const auto key = makeStoredDocKey("key");

    uint64_t cas = 0;
    mutation_descr_t mutation_descr;
    ASSERT_EQ(cb::engine_errc::would_block,
              store->deleteItem(key,
                                cas,
                                vbid,
                                /*cookie*/ cookie,
                                {},
                                {},
                                /*itemMeta*/ nullptr,
                                mutation_descr))
            << "Expected to need to go to disk to get key stats";

    // Manually run the BGFetcher task; creates tempNonExistent item.
    runBGFetcherTask();
    ASSERT_EQ(cb::engine_errc::no_such_key,
              store->deleteItem(key,
                                cas,
                                vbid,
                                /*cookie*/ cookie,
                                {},
                                {},
                                /*itemMeta*/ nullptr,
                                mutation_descr))
            << "Expected to not find the key";

    // Keep the temp item in the HT.
    ASSERT_EQ(cb::engine_errc::no_such_key,
              store->deleteItem(key,
                                cas,
                                vbid,
                                /*cookie*/ cookie,
                                {},
                                {},
                                /*itemMeta*/ nullptr,
                                mutation_descr))
            << "Expected to not find the key and not require BGFetch";
}

TEST_P(EPBucketFullEvictionNoBloomFilterTest,
       DeletedMetaBgFetchCreatesTempDeletedItem) {
    // MB-50461: Verify that meta-only bgfetching a deleted item creates a
    // temp deleted item.
    // This has not changed in this MB, but should be guarded going forwards
    // as the bgfetcher now expects that a non-temp SV should definitely
    // exist on disk, and will throw if this is not true.
    // A deleted SV _may_ remain in the HT after it has been purged from disk
    // (cleaned up by item pager), but will always be resident (see  MB-50423).
    // A future change to StoredValue::restoreMeta might break this expectation.
    setVBucketStateAndRunPersistTask(vbid, vbucket_state_active);
    auto key = makeStoredDocKey("key");

    auto vb = store->getVBucket(vbid);
    ASSERT_TRUE(vb);

    storeAndDeleteItem(vbid, key, "foobar");

    {
        // deleted value does not exist in HT
        auto res = vb->ht.findForUpdate(key);
        ASSERT_FALSE(res.committed);
    }

    ASSERT_EQ(cb::engine_errc::would_block,
              getMetaStatus(store->getMetaData(key, vbid, cookie)));

    runBGFetcherTask();

    auto res = vb->ht.findForUpdate(key);
    ASSERT_TRUE(res.committed);
    EXPECT_FALSE(res.committed->isResident());
    EXPECT_TRUE(res.committed->isTempDeletedItem());
}

TEST_P(EPBucketFullEvictionNoBloomFilterTest,
       BgFetchWillNotConvertNonTempItemIntoTemp) {
    // MB-50461: Verify that a bgfetch for a non-resident, non-temp StoredValue
    // will throw if the item does not exist on disk, rather than marking
    // the non-temp SV as temp non-existent.
    // Every non-temp SV in the HashTable should now either:
    //     * have a corresponding item on disk
    //  or * be a resident deleted item
    // Deleted items may be purged from disk but will either not exist in the
    // HT at all, or will be resident if they have been requested and bgfetched
    // recently.
    // Changing a non-temp item to temp in the bgfetcher could lead to stat
    // misaccounting, and unexpected SV states (e.g., datatype=xattrs and
    // deleted, but also temp non-existent).
    setVBucketStateAndRunPersistTask(vbid, vbucket_state_active);
    auto key = makeStoredDocKey("key");

    auto vb = store->getVBucket(vbid);
    ASSERT_TRUE(vb);
    ASSERT_EQ(0, vb->ht.getNumItems());
    ASSERT_EQ(0, vb->ht.getNumTempItems());

    {
        // the value doesn't exist yet
        auto htRes = vb->ht.findForWrite(key);
        ASSERT_FALSE(htRes.storedValue);

        // so manually add a non-temp deleted item straight to the HT.
        // This will not exist on disk.
        auto item = make_item(
                vbid, key, "foobar", 0, uint8_t(cb::mcbp::Datatype::Raw));
        item.setDeleted();
        auto* sv = vb->ht.unlocked_addNewStoredValue(htRes.lock, item);

        // eject the value manually, now the item is non-resident.
        sv->ejectValue();
    }

    ASSERT_EQ(1, vb->ht.getNumItems());
    ASSERT_EQ(0, vb->ht.getNumTempItems());

    // setup done - the hashtable now contains a non-resident deleted item,
    // which does not exist on disk. This _shouldn't_ be possible in normal
    // execution, and the bgfetcher should throw if it tries to bgfetch for this
    // value.

    auto options = static_cast<get_options_t>(
            QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | DELETE_TEMP |
            HIDE_LOCKED_CAS | TRACK_STATISTICS | GET_DELETED_VALUE);

    // trying to get the deleted value should require a bgfetch
    ASSERT_EQ(cb::engine_errc::would_block,
              store->get(makeStoredDocKey("key"), vbid, cookie, options)
                      .getStatus());

    try {
        runBGFetcherTask();
        FAIL();
    } catch (const std::logic_error&) {
        // good!
    }

    EXPECT_EQ(1, vb->ht.getNumItems());
    EXPECT_EQ(0, vb->ht.getNumTempItems());
}

TEST_P(EPBucketFullEvictionNoBloomFilterTest,
       MB_56970_DeleteWithMetaDoesNotBGFetchNonExistent_CASZero) {
    MB_56970(CASValue::Zero);
}

TEST_P(EPBucketFullEvictionNoBloomFilterTest,
       MB_56970_DeleteWithMetaDoesNotBGFetchNonExistent_CASMismatch) {
    MB_56970(CASValue::Incorrect);
}

TEST_P(EPBucketFullEvictionNoBloomFilterTest,
       MB_56970_DeleteWithMetaDoesNotBGFetchNonExistent_CASCorrect) {
    MB_56970(CASValue::Correct);
}

void EPBucketFullEvictionNoBloomFilterTest::MB_56970(CASValue casToUse) {
    // MB-56970: test that a delWithMeta will not attempt a bgfetch
    // for a temp non-existent item.
    // No value will exist, and the bgfetch will not alter the in memory
    // temp item, so the delWithMeta would repeatedly find the item and trigger
    // a bgfetch, over and over.
    setVBucketStateAndRunPersistTask(vbid, vbucket_state_active);
    auto key = makeStoredDocKey("key");

    auto vb = store->getVBucket(vbid);
    ASSERT_TRUE(vb);

    store_item(vbid,
               key,
               createXattrValue("foobar", true, false),
               0,
               {cb::engine_errc::success},
               PROTOCOL_BINARY_DATATYPE_XATTR);

    store_item(vbid,
               key,
               createXattrValue("", true, false),
               0,
               {cb::engine_errc::success},
               PROTOCOL_BINARY_DATATYPE_XATTR,
               {/* no durability*/},
               true /* delete */);
    store_item(vbid,
               makeStoredDocKey("padding-so-delete-can-be-purged"),
               "",
               0,
               {cb::engine_errc::success},
               PROTOCOL_BINARY_RAW_BYTES);
    flushVBucketToDiskIfPersistent(vbid, 2);

    {
        // deleted value does not exist in HT, should be removed when persisted
        auto res = vb->ht.findForUpdate(key);
        ASSERT_FALSE(res.committed);
    }

    // getMetaData to trigger a meta-only bgfetch
    ASSERT_EQ(cb::engine_errc::would_block,
              getMetaStatus(store->getMetaData(key, vbid, cookie)));

    // complete the bgfetch
    runBGFetcherTask();

    {
        // check that there is now a temp deleted item in the HT
        auto res = vb->ht.findForUpdate(key);
        ASSERT_TRUE(res.committed);
        ASSERT_FALSE(res.committed->isResident());
        ASSERT_TRUE(res.committed->isTempDeletedItem());
    }

    // finish the getMetaData, keeping the tombstone's meta for the
    // deleteWithMeta below
    const auto metadata = store->getMetaData(key, vbid, cookie);
    ASSERT_EQ(cb::engine_errc::success, getMetaStatus(metadata));
    ItemMetaData itemMeta{
            metadata->cas, metadata->seqno, metadata->flags, metadata->exptime};

    // trigger a compaction to drop the delete
    CompactionConfig config1{1, 1, true, true, {}};
    auto* mockEPBucket = dynamic_cast<MockEPBucket*>(engine->getKVBucket());
    ASSERT_EQ(cb::engine_errc::would_block,
              mockEPBucket->scheduleCompaction(
                      vbid, config1, nullptr, std::chrono::seconds(0)));
    auto task = mockEPBucket->getCompactionTask(vbid);
    ASSERT_TRUE(task);
    ASSERT_EQ(config1, task->getCurrentConfig());
    ASSERT_FALSE(task->run());

    // perform a delWithMeta, should attempt to bgfetch the value
    auto dwmItem = makeDeletedItem(key);
    dwmItem->setCas(0x12340000);
    dwmItem->setBySeqno(1000000);
    dwmItem->setRevSeqno(2222222);
    const auto& dwmItemMeta = dwmItem->getMetaData();

    auto* cookie1 = create_mock_cookie(engine.get());

    // store the desired cas, the wouldblock call to deleteWithMeta will
    // modify the value - but a real deleteWithMeta retrying after wouldblock
    // will still use the originally requested value.
    uint64_t casForDWM = 0;

    switch (casToUse) {
    case CASValue::Zero:
        casForDWM = 0;
        break;
    case CASValue::Incorrect:
        casForDWM = 0xdeadbeef;
        break;
    case CASValue::Correct:
        casForDWM = itemMeta.cas;
        break;
    }

    uint64_t cas = casForDWM;

    EXPECT_EQ(cb::engine_errc::would_block,
              store->deleteWithMeta(dwmItem->getKey(),
                                    cas,
                                    nullptr,
                                    vbid,
                                    cookie,
                                    {vbucket_state_active},
                                    CheckConflicts::Yes,
                                    dwmItemMeta,
                                    GenerateBySeqno::Yes,
                                    GenerateCas::No,
                                    dwmItem->getBySeqno(),
                                    DeleteSource::Explicit,
                                    EnforceMemCheck::Yes));

    // run the triggered bgfetch
    runBGFetcherTask();

    {
        // check that there is now a temp deleted item in the HT
        auto res = vb->ht.findForUpdate(key);
        ASSERT_TRUE(res.committed);
        EXPECT_FALSE(res.committed->isResident());
        EXPECT_TRUE(res.committed->isTempNonExistentItem());
    }

    // remember to make the DWM use the actual requested cas, not the modified
    // value
    cas = casForDWM;

    auto expected = casToUse == CASValue::Incorrect
                            ? cb::engine_errc::no_such_key
                            : cb::engine_errc::success;

    // delwithmeta should not require a bgfetch - the item does not exist
    // on disk!
    EXPECT_EQ(expected,
              store->deleteWithMeta(dwmItem->getKey(),
                                    cas,
                                    nullptr,
                                    vbid,
                                    cookie,
                                    {vbucket_state_active},
                                    CheckConflicts::Yes,
                                    itemMeta,
                                    GenerateBySeqno::Yes,
                                    GenerateCas::No,
                                    dwmItem->getBySeqno(),
                                    DeleteSource::Explicit,
                                    EnforceMemCheck::Yes));

    destroy_mock_cookie(cookie1);
}

void EPBucketFullEvictionNoBloomFilterTest::MB_52067(bool forceCasMismatch) {
    /* Test that removing a temp non-existent item from the hashtable does not
     * "short circuit" ongoing front end requests expecting to find that item
     *  as a result of a bgfetch.
     *
     * The item pager (or a completed concurrent get if the option DELETE_TEMP
     * is set) can delete a temp non-existent item from the HashTable.
     * .
     * A concurrent bgfetch for the same key would then find no temp item in
     * the HT.
     *
     * Prior to MB-52067, this would directly report no_such_key to the frontend
     * in notifyIOComplete. This would skip any later SteppableCommandContext
     * stages (as it only proceeds on success). Operations like Increment
     * could normally create the document if it does not exist, but this logic
     * would be bypassed in that situation, leading to an unusual enoent.
     *
     * Test to confirm that concurrent gets in the above crafted scenario
     * cause the second get to retry if the temp item is missing.
     *
     */
    auto vbid = Vbid(0);
    setVBucketStateAndRunPersistTask(vbid, vbucket_state_active);

    auto* cookie = create_mock_cookie();

    const auto key = makeStoredDocKey("key");
    const auto value = std::string(1_MiB, 'x');
    auto item =
            make_item(vbid, key, value, 0 /*exp*/, PROTOCOL_BINARY_RAW_BYTES);

    auto options = static_cast<get_options_t>(
            QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | DELETE_TEMP |
            HIDE_LOCKED_CAS | TRACK_STATISTICS);

    auto& store = getEPBucket();
    // start a get for the non-existent value
    ASSERT_EQ(cb::engine_errc::would_block,
              store.get(key, vbid, cookie, options).getStatus());

    auto& ht = store.getVBucket(vbid)->ht;

    {
        auto svp = ht.findForWrite(key);
        EXPECT_TRUE(svp.storedValue);
        EXPECT_TRUE(svp.storedValue->isTempInitialItem());
    }

    // run a paging visitor to remove the temp item
    // This could also be achieved with a second get request, or by manually
    // evicting the temp item. Running a full paging visitor to best reflect
    // a real world scenario, while keeping it simpler than managing overlapping
    // get requests.
    auto pagerSemaphore = std::make_shared<cb::Semaphore>();
    pagerSemaphore->try_acquire(1);
    auto pv = std::make_unique<MockItemPagingVisitor>(
            *engine->getKVBucket(),
            engine->getEpStats(),
            ItemEvictionStrategy::evict_everything(), // try evict everything
            pagerSemaphore,
            false,
            VBucketFilter::createMatchAll());

    // Drop the low watermark to ensure paging removes everything
    engine->getConfiguration().setMemLowWatPercent(0);
    // drop the mfu of the temp item to evict it immediately
    ht.findOnlyCommitted(key).storedValue->setFreqCounterValue(0);
    pv->visitBucket(*store.getVBucket(vbid));

    // Item is gone
    {
        auto svp = ht.findForWrite(key);
        EXPECT_FALSE(svp.storedValue);
    }

    MockCookie* cookie2 = nullptr;
    if (forceCasMismatch) {
        cookie2 = create_mock_cookie();

        // Store again so that this run of the bg-fetcher the HT has a tmp-item
        // but a different CAS to the one generated for the waiting cookie
        ASSERT_EQ(cb::engine_errc::would_block,
                  store.get(key, vbid, cookie, options).getStatus());
    }

    // bgfetch, should not find the temp item at all, should notify the
    // cookie with "success" to allow it to run again.
    runBGFetcherTask();

    // get should have been notified with success (not no_such_key).
    // MB-52067: if no_such_key were reported here, frontend ops like
    // Increment would not continue on to later phases. Thus, an Increment
    // which could create the item if it is missing would unexpectedly respond
    // no_such_key.
    ASSERT_EQ(cb::engine_errc::success, mock_waitfor_cookie(cookie));

    if (forceCasMismatch) {
        // In the forceCasMismatch case a tmp-non-existent item exists so expect
        // an immediate no_such_key
        ASSERT_EQ(cb::engine_errc::no_such_key,
                  store.get(key, vbid, cookie, options).getStatus());
    } else {
        // else retrying the get should would_block again, causing the bgfetch
        // to be retried.
        ASSERT_EQ(cb::engine_errc::would_block,
                  store.get(key, vbid, cookie, options).getStatus());
    }

    destroy_mock_cookie(cookie);
    if (cookie2) {
        destroy_mock_cookie(cookie2);
    }
}

TEST_P(EPBucketFullEvictionNoBloomFilterTest, MB_52067) {
    MB_52067(false);
}

TEST_P(EPBucketFullEvictionNoBloomFilterTest, MB_52067_cas_mismatch) {
    MB_52067(true);
}

TEST_P(EPBucketFullEvictionNoBloomFilterTest, CapTempItems) {
    // Limit the number of temp items added to hashtable. By default
    // we limit the number of temp-items in a hash-table to 10% of the
    // total items.

    // 1. perform GETs on 2 other non-existent items - 2 BgFetches will be
    //    scheduled. But drop the BGFetches from running. This will leave 2
    //    temp-initial items in the hash-table.
    // 2. perform GETs on 1 non-existent items - 1 BgFetch will
    //    be scheduled. Run the BGFetcher task. This will leave 1
    //    temp-non-existent items in the hash-table.

    // If the flush is not performed the vbucket file is not created & bg-fetch
    // later aborts at a later point of time.
    flush_vbucket_to_disk(vbid, 0);

    const auto tempItemsAllowedPercent =
            engine->getConfiguration().getHtTempItemsAllowedPercent();
    // default ht_temp_items_allowed_percent=10.
    ASSERT_EQ(10, tempItemsAllowedPercent);

    auto vb = store->getVBucket(vbid);
    const auto htSize = vb->ht.getSize();
    // We haven't run the ht resizer here - so it should still be just the
    // default ht_size=47.
    ASSERT_EQ(47, htSize);

    const auto numTempItemsAllowed = (tempItemsAllowedPercent * htSize) / 100;
    // Check the configuration is correctly applied ..
    ASSERT_EQ(numTempItemsAllowed, vb->ht.getNumTempItemsAllowed());
    ASSERT_EQ(4, numTempItemsAllowed);

    auto options = static_cast<get_options_t>(
            QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | HIDE_LOCKED_CAS |
            TRACK_STATISTICS | GET_DELETED_VALUE);

    // Add 2 temp initial items.
    for (int i = 0; i < 2; i++) {
        std::string key = "key-temp-init-" + std::to_string(i);
        const DocKeyView dockey(key, DocKeyEncodesCollectionId::No);
        auto gv = store->get(dockey, vbid, cookie, options);
        ASSERT_EQ(cb::engine_errc::would_block, gv.getStatus());
    }

    ASSERT_EQ(2, vb->ht.getNumTempItems());

    ASSERT_TRUE(vb->hasPendingBGFetchItems());
    // Drop all the current bgfetch items. Leaves the above items as temp
    // initials.
    ASSERT_EQ(2, vb->getBGFetchItems().size());
    ASSERT_FALSE(vb->hasPendingBGFetchItems());

    // Add 1 temp non-existent items.
    std::string key = "key-temp-non-existent-3";
    const DocKeyView dockey(key, DocKeyEncodesCollectionId::No);
    auto gv = store->get(dockey, vbid, cookie, options);
    ASSERT_EQ(cb::engine_errc::would_block, gv.getStatus());

    ASSERT_EQ(3, vb->ht.getNumTempItems());

    ASSERT_TRUE(vb->hasPendingBGFetchItems());
    runBGFetcherTask();
    ASSERT_FALSE(vb->hasPendingBGFetchItems());

    // BG Fetching non-existent items should convert the temp-initial items to
    // temp-non-existent items. The total temp count doesn't therefore change.
    ASSERT_EQ(3, vb->ht.getNumTempItems());

    // Test that a temp item is deleted once it breaches the numTempItems
    // allowed watermark.
    // Perform a GET - this would create a temp-item & BGFetch item.
    const DocKeyView dockey4("key-non-existent-4",
                             DocKeyEncodesCollectionId::No);

    gv = store->get(dockey4, vbid, cookie, options);
    ASSERT_EQ(cb::engine_errc::would_block, gv.getStatus());
    ASSERT_EQ(4, vb->ht.getNumTempItems());

    ASSERT_TRUE(vb->hasPendingBGFetchItems());
    runBGFetcherTask();
    ASSERT_FALSE(vb->hasPendingBGFetchItems());

    ASSERT_EQ(4, vb->ht.getNumTempItems());

    // Note: DELETE_TEMP flag is not included in the options - the temp item
    // therefore will not be deleted because the allowed number of temp items <=
    // 10%.
    gv = store->get(dockey4, vbid, cookie, options);
    ASSERT_EQ(cb::engine_errc::no_such_key, gv.getStatus());

    ASSERT_EQ(4, vb->ht.getNumTempItems());

    // Test the a temp item is deleted once it breaches the numTempItems
    // allowed watermark.

    // Perform a GET - this would create a temp-item & BGFetch task.
    const DocKeyView dockey5("key-non-existent-5",
                             DocKeyEncodesCollectionId::No);

    gv = store->get(dockey5, vbid, cookie, options);
    ASSERT_EQ(cb::engine_errc::would_block, gv.getStatus());
    ASSERT_EQ(5, vb->ht.getNumTempItems());

    ASSERT_TRUE(vb->hasPendingBGFetchItems());
    runBGFetcherTask();
    ASSERT_FALSE(vb->hasPendingBGFetchItems());

    ASSERT_EQ(5, vb->ht.getNumTempItems());

    // Note: DELETE_TEMP flag is not included in the options - the temp item
    // will be deleted because the allowed number of temp items is already at
    // 10%.
    gv = store->get(dockey5, vbid, cookie, options);
    ASSERT_EQ(cb::engine_errc::no_such_key, gv.getStatus());

    ASSERT_EQ(4, vb->ht.getNumTempItems());
}

// Test that scheduling compaction means the current task gets the new config
TEST_P(EPBucketTest, ScheduleCompactionWithNewConfig) {
    // Store something so the compaction will be success when ran
    store_item(vbid, makeStoredDocKey("key"), "value");
    flushVBucketToDiskIfPersistent(vbid, 1);
    auto* mockEPBucket = dynamic_cast<MockEPBucket*>(engine->getKVBucket());
    auto task = mockEPBucket->getCompactionTask(vbid);
    EXPECT_FALSE(task);

    CompactionConfig c;
    EXPECT_EQ(cb::engine_errc::would_block,
              mockEPBucket->scheduleCompaction(
                      vbid, c, nullptr, std::chrono::seconds(0)));
    task = mockEPBucket->getCompactionTask(vbid);
    ASSERT_TRUE(task);
    EXPECT_EQ(c, task->getCurrentConfig());

    c.purge_before_ts = 100;
    EXPECT_EQ(cb::engine_errc::would_block,
              mockEPBucket->scheduleCompaction(
                      vbid, c, nullptr, std::chrono::seconds(0)));
    EXPECT_EQ(c, task->getCurrentConfig());

    EXPECT_EQ(cb::engine_errc::would_block,
              mockEPBucket->scheduleCompaction(
                      vbid, c, nullptr, std::chrono::seconds(0)));

    // Now schedule via the 'no config' method, the task's config now takes on
    // the 'internally_requested' flag
    EXPECT_EQ(cb::engine_errc::would_block,
              mockEPBucket->scheduleCompaction(vbid, std::chrono::seconds(0)));
    c.internally_requested = true;
    EXPECT_EQ(c, task->getCurrentConfig());

    // no reschedule needed
    EXPECT_FALSE(task->run());

    task = mockEPBucket->getCompactionTask(vbid);
    EXPECT_FALSE(task);
}

// Test that scheduling compaction means the task which runs, runs with a merged
// configuration that meets all requests.
TEST_P(EPBucketTest, ScheduleCompactionAndMergeNewConfig) {
    auto* mockEPBucket = dynamic_cast<MockEPBucket*>(engine->getKVBucket());
    // Array of configs to use for each call to schedule, it should result
    // in a config for the run which is the 'merge of all'.
    std::array<CompactionConfig, 5> configs = {{{0, 0, false, false, {}},
                                                {0, 1000, false, false, {}},
                                                {1000, 0, false, false, {}},
                                                {9, 900, false, true, {}},
                                                {9, 900, true, false, {}}}};

    for (const auto& config : configs) {
        EXPECT_EQ(cb::engine_errc::would_block,
                  mockEPBucket->scheduleCompaction(
                          vbid, config, nullptr, std::chrono::seconds(0)));
    }
    auto task = mockEPBucket->getCompactionTask(vbid);
    ASSERT_TRUE(task);
    auto finalConfig = task->getCurrentConfig();

    // Merged values, max for 'purge_before_' and true for the bools
    EXPECT_EQ(1000, finalConfig.purge_before_ts);
    EXPECT_EQ(1000, finalConfig.purge_before_seq);
    EXPECT_TRUE(finalConfig.drop_deletes);
    EXPECT_TRUE(finalConfig.retain_erroneous_tombstones);

    // no reschedule needed
    EXPECT_FALSE(task->run());

    task = mockEPBucket->getCompactionTask(vbid);
    EXPECT_FALSE(task);
}

// Test that scheduling compaction when a task is already running the task
// will reschedule *and* the reschedule picks up the new config.
TEST_P(EPBucketTest, ScheduleCompactionReschedules) {
    auto* mockEPBucket = dynamic_cast<MockEPBucket*>(engine->getKVBucket());
    auto task = mockEPBucket->getCompactionTask(vbid);
    EXPECT_FALSE(task);

    CompactionConfig config1{100, 1, true, true, {}};
    EXPECT_EQ(cb::engine_errc::would_block,
              mockEPBucket->scheduleCompaction(
                      vbid, config1, nullptr, std::chrono::seconds(0)));
    task = mockEPBucket->getCompactionTask(vbid);
    ASSERT_TRUE(task);
    EXPECT_EQ(config1, task->getCurrentConfig());
    // Now we will manually call run, task has no need to reschedule
    EXPECT_FALSE(task->run());
    task = mockEPBucket->getCompactionTask(vbid);
    EXPECT_FALSE(task); // no task anymore

    // Schedule again
    CompactionConfig config2{200, 2, false, true, {}};
    EXPECT_EQ(cb::engine_errc::would_block,
              mockEPBucket->scheduleCompaction(
                      vbid, config2, nullptr, std::chrono::seconds(0)));
    task = mockEPBucket->getCompactionTask(vbid);
    ASSERT_TRUE(task);
    EXPECT_EQ(config2, task->getCurrentConfig());

    // Set our trigger function - this is invoked in the middle of run after
    // the task has copied the config and logically compaction is running.
    CompactionConfig config3{300, 3, false, false, {}};
    task->setRunningCallback([this, &config3]() {
        EXPECT_FALSE(cookie->getEngineStorage());
        // Drive via engine API to cover MB-52542
        EXPECT_EQ(cb::engine_errc::would_block,
                  engine->compactDatabase(*cookie,
                                          vbid,
                                          config3.purge_before_ts,
                                          config3.purge_before_seq,
                                          config3.drop_deletes,
                                          {}));
        EXPECT_TRUE(cookie->getEngineStorage());
    });

    // Now we will manually call run, returns true means executor to run again.
    EXPECT_TRUE(task->run());

    // Compaction for the cookie not yet executed
    EXPECT_FALSE(mock_cookie_notified(cookie));

    // config3 is now the current config
    EXPECT_EQ(config3, task->getCurrentConfig());

    task->setRunningCallback({});

    // task is now done
    EXPECT_FALSE(task->run());
    EXPECT_FALSE(mockEPBucket->getCompactionTask(vbid));
    // Check that compaction run due to the status code changing, but this won't
    // be success as we haven't compacted anything
    EXPECT_EQ(cb::engine_errc::failed, mock_waitfor_cookie(cookie));

    // MB-52542: Prior to MB, cookie still had something in the engine-storage
    EXPECT_FALSE(cookie->getEngineStorage());
}

/**
 * MB-50555: Verify that when multiple compactions for different vbs are
 * scheduled, that the limit is not exceeded if one of the Compaction tasks
 * needs to be re-scheduled as the VBucket is locked.
 */
TEST_P(EPBucketTest, MB50555_ScheduleCompactionEnforceConcurrencyLimit) {
    auto* mockEPBucket = dynamic_cast<MockEPBucket*>(engine->getKVBucket());

    // Limit compaction concurrency so we only allow a single compactor task
    // to run at once.
    engine->getConfiguration().setCompactionMaxConcurrentTasks(1);

    // Schedule the first vb compaction. This should be ready to run
    // on an executor thread.
    CompactionConfig config{100, 1, true, true, {}};
    ASSERT_EQ(cb::engine_errc::would_block,
              mockEPBucket->scheduleCompaction(
                      vbid, config, nullptr, std::chrono::seconds(0)));
    auto task1 = mockEPBucket->getCompactionTask(vbid);
    ASSERT_TRUE(task1);
    ASSERT_EQ(task_state_t::TASK_RUNNING, task1->getState());

    // start the task running in a separate thread, and block it
    folly::Baton<> task1Running;
    folly::Baton<> task1Continue;
    task1->setRunningCallback([&] {
        task1Running.post();
        task1Continue.wait();
    });

    auto task1Thread = std::thread([this, &task1] {
        // Take the VBucket lock for vbid, then trigger compaction. This should
        // // cause doCompact to fail (it cannot compact and hence task should
        // be rescheduled.
        auto lockedVB = engine->getKVBucket()->getLockedVBucket(vbid);
        EXPECT_TRUE(task1->run());
    });

    // wait until it has started and is running.
    task1Running.wait();

    // Schedule a second compaction task for a second vbid.
    Vbid vbid2{2};
    store->setVBucketState(vbid2, vbucket_state_active);
    ASSERT_EQ(cb::engine_errc::would_block,
              mockEPBucket->scheduleCompaction(
                      vbid2, config, nullptr, std::chrono::seconds(0)));
    auto task2 = mockEPBucket->getCompactionTask(vbid2);
    ASSERT_TRUE(task2);
    // Task will initially be scheduled for execution "optimistically".
    // Once it tries to run, it will find that it would exceed the configured
    // compaction concurrency, and will snooze till notified.
    task2->setRunningCallback([&] {
        // verify that the task did not actually try to compact yet
        FAIL() << "task2 should not have started running yet, this exceeds"
                  "configured concurrency";
    });
    EXPECT_TRUE(task2->run());
    task2->setRunningCallback(nullptr);
    ASSERT_EQ(task_state_t::TASK_SNOOZED, task2->getState());

    // allow the first task to finish, and reschedule itself.
    task1Continue.post();
    task1Thread.join();

    // clear the callback, don't need to synchronise the next run with the
    // test thread.
    task1->setRunningCallback(nullptr);

    // Confirm task1 needs rescheduling as it did not complete compaction.
    task1 = mockEPBucket->getCompactionTask(vbid);
    ASSERT_TRUE(task1);
    EXPECT_EQ(task_state_t::TASK_RUNNING, task1->getState());

    // task1 released it's semaphore token, which woke task2
    task2 = mockEPBucket->getCompactionTask(vbid2);
    ASSERT_TRUE(task2);
    EXPECT_EQ(task_state_t::TASK_RUNNING, task2->getState());

    // Both tasks should also still exist. Either task may start executing first
    // and the other will be snoozed again, as above.

    // Test 2: Run task1 a second time - without taking the VBucket lock. This
    // should complete.
    EXPECT_FALSE(task1->run());
    task1 = mockEPBucket->getCompactionTask(vbid);
    EXPECT_FALSE(task1);
}

TEST_P(EPBucketTest, CancelWhenRunning) {
    auto* mockEPBucket = dynamic_cast<MockEPBucket*>(engine->getKVBucket());
    auto task = mockEPBucket->getCompactionTask(vbid);
    EXPECT_FALSE(task);

    CompactionConfig config1{100, 1, true, true, {}};
    EXPECT_EQ(cb::engine_errc::would_block,
              mockEPBucket->scheduleCompaction(
                      vbid, config1, nullptr, std::chrono::seconds(0)));
    task = mockEPBucket->getCompactionTask(vbid);
    ASSERT_TRUE(task);
    EXPECT_EQ(config1, task->getCurrentConfig());

    // Now we will manually call run, which will callback into
    // updateCompactionTasks.
    mockEPBucket->cancelCompaction(vbid);
    EXPECT_FALSE(task->run());

    task = mockEPBucket->getCompactionTask(vbid);
    EXPECT_FALSE(task); // no task anymore
}

/**
 * Helper class to start a compaction task running in another thread,
 * then block it at the point it calls runningCallback
 */
class RunInThreadHelper {
public:
    RunInThreadHelper() = delete;
    RunInThreadHelper(std::shared_ptr<CompactTask> task)
        : task(std::move(task)) {
        // set the callback so the task can be blocked once started
        this->task->setRunningCallback([this] {
            taskRunning.post();
            taskContinue.wait();
        });

        // start running the task in a new thread
        thread = std::thread([task = this->task] { task->run(); });

        // wait until the task has reached runningCallback
        using namespace std::chrono_literals;
        EXPECT_TRUE(taskRunning.try_wait_for(5s))
                << "Task did not start compaction";
    }

    RunInThreadHelper(RunInThreadHelper&&) = delete;
    RunInThreadHelper(const RunInThreadHelper&) = delete;

    RunInThreadHelper operator=(RunInThreadHelper&&) = delete;
    RunInThreadHelper operator=(const RunInThreadHelper&) = delete;

    /**
     * Unblock the compaction task, allowing it to finish.
     */
    void finish() {
        taskContinue.post();
        thread.join();
        this->task->setRunningCallback(nullptr);
    }

    ~RunInThreadHelper() {
        if (thread.joinable()) {
            finish();
        }
    }

    folly::Baton<> taskRunning;
    folly::Baton<> taskContinue;

    std::shared_ptr<CompactTask> task;

    std::thread thread;
};

TEST_P(EPBucketTest, ScheduleCompactionEnforceConcurrencyLimitReusingTasks) {
    auto* mockEPBucket = dynamic_cast<MockEPBucket*>(engine->getKVBucket());

    // Limit compaction concurrency so we only allow a single compactor task
    // to run at once.
    engine->getConfiguration().setCompactionMaxConcurrentTasks(1);

    // Schedule the first vb compaction. This should be ready to run
    // on an executor thread.
    CompactionConfig config{100, 1, true, true, {}};
    ASSERT_EQ(cb::engine_errc::would_block,
              mockEPBucket->scheduleCompaction(
                      vbid, config, nullptr, std::chrono::seconds(0)));
    auto task1 = mockEPBucket->getCompactionTask(vbid);
    ASSERT_TRUE(task1);
    ASSERT_EQ(task_state_t::TASK_RUNNING, task1->getState());

    // Schedule a second compaction task for a second vbid. This task will
    // initially be RUNNING, as the concurrency limit is checked when the task
    // starts
    Vbid vbid2{2};
    store->setVBucketState(vbid2, vbucket_state_active);
    ASSERT_EQ(cb::engine_errc::would_block,
              mockEPBucket->scheduleCompaction(
                      vbid2, config, nullptr, std::chrono::seconds(0)));
    auto task2 = mockEPBucket->getCompactionTask(vbid2);
    ASSERT_TRUE(task2);
    ASSERT_EQ(task_state_t::TASK_RUNNING, task2->getState());

    {
        // start running the first task
        RunInThreadHelper h{task1};

        // verify that task2 cannot start compacting while task1 is active
        task2->setRunningCallback([&] {
            // verify that the task did not actually try to compact yet
            FAIL() << "task2 should not have started running yet, this exceeds"
                      "configured concurrency";
        });
        task2->run();

        // task should have snoozed itself, waiting for task1 to finish
        EXPECT_EQ(task_state_t::TASK_SNOOZED, task2->getState());

        // Re-schedule the compaction for vbid2. Before the fix this would cause
        // it to be run immediately, and not obey the concurrent compaction
        // limit.
        ASSERT_EQ(cb::engine_errc::would_block,
                  mockEPBucket->scheduleCompaction(
                          vbid2, config, nullptr, std::chrono::seconds(0)));
        EXPECT_TRUE(task2);
        // if task2 does try to compact, the test will fail (see above callback)
        task2->run();
        EXPECT_EQ(task_state_t::TASK_SNOOZED, task2->getState());

        // task1 allowed to continue at end of scope
    }
    // as task1 finished it should have notified task2 to run
    EXPECT_EQ(task_state_t::TASK_RUNNING, task2->getState());
}

/**
 * MB-50941: Verify that when compaction is re-scheduled for a vbucket which is
 * already compacting, that we don't sleep the compaction task forever and
 * never re-awaken it.
 */
TEST_P(EPBucketTest, MB50941_ScheduleCompactionEnforceConcurrencyLimit) {
    auto* mockEPBucket = dynamic_cast<MockEPBucket*>(engine->getKVBucket());

    // Limit compaction concurrency so we only allow a single compactor task
    // to run at once.
    engine->getConfiguration().setCompactionMaxConcurrentTasks(1);

    // Schedule the first vb compaction. This should be ready to run
    // on an executor thread.
    CompactionConfig config{100, 1, true, true, {}};
    ASSERT_EQ(cb::engine_errc::would_block,
              mockEPBucket->scheduleCompaction(vbid, config, nullptr, 0s));
    auto task1 = mockEPBucket->getCompactionTask(vbid);
    ASSERT_TRUE(task1);
    ASSERT_EQ(task_state_t::TASK_RUNNING, task1->getState());

    // Setup a callback to re-schedule compaction for the same vBucket while
    // Compaction is running. This should result in compaction running
    // again immediately following the first call.
    task1->setRunningCallback([this, mockEPBucket]() {
        ASSERT_EQ(cb::engine_errc::would_block,
                  mockEPBucket->scheduleCompaction(
                          vbid,
                          CompactionConfig(100, 1, true, true, {}),
                          nullptr,
                          std::chrono::seconds(0)));
    });

    // Test: trigger compaction. This should return true as it should be
    // re-scheduled immediately due to the re-schedule which occurred while it
    // eas running.
    EXPECT_TRUE(task1->run());

    // Check that the task is scheduled to run immediately, and not with
    // a long delay.
    EXPECT_LE(task1->getWaketime(), cb::time::steady_clock::now());
    EXPECT_EQ(task_state_t::TASK_RUNNING, task1->getState());
}

/**
 * Verify that when compaction is scheduled for a vbucket which is already
 * scheduled, that the delay of the original task is updated.
 */
TEST_P(EPBucketTest, RescheduleWithSmallerDelay) {
    auto* mockEPBucket = dynamic_cast<MockEPBucket*>(engine->getKVBucket());

    // Schedule a compaction with a 60s delay - similar to what compaction
    // for collection purge after drop does.
    CompactionConfig config{100, 1, true, true, {}};
    ASSERT_EQ(cb::engine_errc::would_block,
              mockEPBucket->scheduleCompaction(vbid, config, nullptr, 60s));
    auto task1 = mockEPBucket->getCompactionTask(vbid);
    ASSERT_TRUE(task1);
    ASSERT_EQ(task_state_t::TASK_SNOOZED, task1->getState());

    // Schedule a second compaction for same vBucket with zero delay - similar
    // to what a manually-triggered compaction does.
    ASSERT_EQ(cb::engine_errc::would_block,
              mockEPBucket->scheduleCompaction(vbid, config, nullptr, 0s));
    task1 = mockEPBucket->getCompactionTask(vbid);
    ASSERT_TRUE(task1);
    // Task should now be marked as Running with a wakeTime of immediate.
    EXPECT_LE(task1->getWaketime(), cb::time::steady_clock::now());
    EXPECT_EQ(task_state_t::TASK_RUNNING, task1->getState());
}

/**
 * Test kv_flusher_todo stat to correctly track the number of items requiring
 * a flush. The stat was previously reset to 0 at the end of a flush so if
 * two flushers were running, one could reset the stat to 0, losing an
 * increment by another thread.
 */
TEST_P(EPBucketTest, MB_64896) {
    // Create and set two vbids to active.
    Vbid vbid0 = Vbid(0);
    Vbid vbid1 = Vbid(1);
    store->setVBucketState(vbid0, vbucket_state_active);
    store->setVBucketState(vbid1, vbucket_state_active);

    // Store items in both vBuckets.
    store_item(vbid0, makeStoredDocKey("key1"), "value1");
    store_item(vbid1, makeStoredDocKey("key2"), "value2");

    auto* bucket = dynamic_cast<MockEPBucket*>(engine->getKVBucket());
    const auto& stats = engine->getEpStats();
    bucket->flushSuccessEpilogueHook = [&](VBucket& vb, size_t itemsFlushed) {
        // Flushed 1 item
        EXPECT_EQ(1, itemsFlushed);

        if (vb.getId() == vbid0) {
            EXPECT_EQ(2, stats.flusher_todo);
            flush_vbucket_to_disk(vbid1);
            // Should not reset stat to 0 after another flusher runs
            EXPECT_EQ(2, stats.flusher_todo);
        } else if (vb.getId() == vbid1) {
            // Both vbid0 and vbid1 flushers are running at this point
            EXPECT_EQ(4, stats.flusher_todo);
        }
    };

    EXPECT_EQ(0, stats.flusher_todo);
    flush_vbucket_to_disk(vbid0);
    EXPECT_EQ(0, stats.flusher_todo);
}

class EPBucketTestCouchstore : public EPBucketTest {
public:
    void SetUp() override {
        EPBucketTest::SetUp();
    }
    void TearDown() override {
        EPBucketTest::TearDown();
    }

    /**
     * Prepare a couchstore snapshot for a subsequent set-vb-state that uses
     * "use_snapshot" feature.
     *
     * If topology is not empty, a prepare sync-write is written to the vb, else
     * a commited doc is written
     *
     * @param numItems total committed items to write (additional items are
     *        written alongside the returned key for tests which need a larger
     *        snapshot)
     */
    StoredDocKey prepareForUseSnapshot(Vbid id,
                                       nlohmann::json topology = {},
                                       size_t numItems = 1);
};

class EPBucketTestCouchstoreFE : public EPBucketTestCouchstore {};

// Relates to MB-43242 where we need to be sure we can trigger compaction
// with arbitrary settings. This test is only functional with couchstore
TEST_P(EPBucketTestCouchstore, CompactionWithPurgeOptions) {
    storeAndDeleteItem(vbid, makeStoredDocKey("key1"), "value");
    storeAndDeleteItem(vbid, makeStoredDocKey("key2"), "value");
    flush_vbucket_to_disk(vbid, 0);
    std::array<CompactionConfig, 3> configs;

    auto vb = store->getVBucket(vbid);

    // purge_before_seq only takes affect if purge_before_ts is set
    configs[0].purge_before_seq = vb->getHighSeqno();
    configs[0].purge_before_ts = ep_real_time() + 86400; // now + 1 day

    configs[1].purge_before_ts = ep_real_time() + 86400; // now + 1 day

    configs[2].drop_deletes = true;

    int ii = 0;
    for (const auto& c : configs) {
        EXPECT_EQ(2, vb->getNumPersistedDeletes());
        engine->scheduleCompaction(vbid, c, cookie);
        auto* mockEPBucket = dynamic_cast<MockEPBucket*>(engine->getKVBucket());
        auto task = mockEPBucket->getCompactionTask(vbid);
        ASSERT_TRUE(task);
        EXPECT_FALSE(task->run());
        // Expect 1 to remain as compaction cannot purge the high-seqno
        EXPECT_EQ(1, vb->getNumPersistedDeletes());
        EXPECT_TRUE(mock_cookie_notified(cookie));
        EXPECT_EQ(cb::engine_errc::success, mock_waitfor_cookie(cookie));

        // Store/delete a new key ready for next test
        storeAndDeleteItem(
                vbid, makeStoredDocKey(std::to_string(ii++)), "value");
        flush_vbucket_to_disk(vbid, 0);
    }
}

StoredDocKey EPBucketTestCouchstore::prepareForUseSnapshot(
        Vbid id, nlohmann::json topology, size_t numItems) {
    const auto docKey = makeStoredDocKey("key");
    setVBucketStateAndRunPersistTask(id, vbucket_state_active, topology);
    if (!topology.empty()) {
        store_pending_item(id, docKey, "valueA");
    } else {
        store_item(id, docKey, "valueA");
    }
    for (size_t ii = 1; ii < numItems; ++ii) {
        store_item(id, makeStoredDocKey("key_" + std::to_string(ii)), "value");
    }
    flushVBucket(id);

    NonBucketHolder<nlohmann::json> manifest;
    EXPECT_EQ(cb::engine_errc::success,
              engine->prepare_snapshot(*cookie, id, {}, [&manifest](auto& m) {
                  manifest.emplace_copy(m);
              }));

    // Preserve the snapshot so it survives the deleteVBucket below (which now
    // removes the vbucket's snapshot). This synthesises a node that has
    // received a snapshot (via download) but has no live vbucket. Captured now,
    // before the store/flush that follows modifies the hard-linked snapshot
    // file, so the snapshot keeps its point-in-time contents.
    auto preserved = preserveSnapshot(*engine, id);

    if (topology.empty()) {
        // Don't store again if prepare, will fail for sync write in progress
        store_item(vbid, docKey, "valueB");
        flushVBucket(vbid);
    }

    auto& taskQ = *task_executor->getLpTaskQ(TaskType::AuxIO);
    for (;;) {
        const auto ret = engine->deleteVBucket(*cookie, id, true);
        if (ret != cb::engine_errc::would_block) {
            EXPECT_EQ(cb::engine_errc::success, ret);
            break;
        }
        runNextTask(taskQ, "Removing (dead) vb:0 from memory and disk");
    }

    restoreSnapshot(*engine, preserved);
    return docKey;
}

TEST_P(EPBucketTestCouchstore, LoadVBucketFromLocalSnapshot) {
    auto docKey = prepareForUseSnapshot(vbid);
    loadVBucketFromLocalSnapshot(*engine, vbid, vbucket_state_replica);

    auto vb = store->getVBucket(vbid);
    EXPECT_EQ(1, vb->getHighSeqno());
    EXPECT_TRUE(vb->shouldUseDcpCacheTransfer());
    EXPECT_EQ(CreateVbucketMethod::FBR, vb->getCreationMethod());
    EXPECT_FALSE(vb->canSnapshotRebalanceContinue());

    EXPECT_EQ(cb::engine_errc::success,
              store->setVBucketState(
                      vbid, vbucket_state_active, {}, TransferVB::No, cookie));
    EXPECT_EQ(vbucket_state_active, vb->getState());
    EXPECT_FALSE(vb->shouldUseDcpCacheTransfer());
    EXPECT_EQ(CreateVbucketMethod::FBR, vb->getCreationMethod());
    EXPECT_TRUE(vb->canSnapshotRebalanceContinue());

    const auto options = static_cast<get_options_t>(
            QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | DELETE_TEMP |
            HIDE_LOCKED_CAS | TRACK_STATISTICS | GET_DELETED_VALUE);
    for (;;) {
        auto getValue = store->get(docKey, vbid, cookie, options);
        const auto status = getValue.getStatus();
        if (status != cb::engine_errc::would_block) {
            ASSERT_EQ(cb::engine_errc::success, status);
            ASSERT_TRUE(getValue.item);
            EXPECT_EQ(std::string_view("valueA"),
                      getValue.item->getValue()->to_string_view());
            break;
        }
        runBGFetcherTask();
    }
}

// Can create an active from FBR path
TEST_P(EPBucketTestCouchstore, LoadVBucketFromLocalSnapshotStraightToActive) {
    auto docKey = prepareForUseSnapshot(vbid);
    loadVBucketFromLocalSnapshot(*engine, vbid, vbucket_state_active);
    auto vb = store->getVBucket(vbid);
    EXPECT_EQ(1, vb->getHighSeqno());
    EXPECT_FALSE(vb->shouldUseDcpCacheTransfer());
    EXPECT_EQ(CreateVbucketMethod::FBR, vb->getCreationMethod());

    const auto options = static_cast<get_options_t>(
            QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | DELETE_TEMP |
            HIDE_LOCKED_CAS | TRACK_STATISTICS | GET_DELETED_VALUE);
    for (;;) {
        auto getValue = store->get(docKey, vbid, cookie, options);
        const auto status = getValue.getStatus();
        if (status != cb::engine_errc::would_block) {
            ASSERT_EQ(cb::engine_errc::success, status);
            ASSERT_TRUE(getValue.item);
            EXPECT_EQ(std::string_view("valueA"),
                      getValue.item->getValue()->to_string_view());
            break;
        }
        runBGFetcherTask();
    }

    EXPECT_EQ(cb::engine_errc::success,
              store->setVBucketState(
                      vbid, vbucket_state_replica, {}, TransferVB::No, cookie));
    EXPECT_EQ(vbucket_state_replica, vb->getState());
    EXPECT_FALSE(vb->shouldUseDcpCacheTransfer());
    EXPECT_EQ(CreateVbucketMethod::FBR, vb->getCreationMethod());
}

// A vbucket loaded from a snapshot and eligible for a cache transfer has its
// HashTable pre-sized from the snapshot's item count. Whilst the vbucket
// reports !canSnapshotRebalanceContinue() (transfer expected or in-flight)
// down-sizing is blocked, so the table holds that size until the transfer
// completes or can no longer happen.
TEST_P(EPBucketTestCouchstore, LoadVBucketFromLocalSnapshotPresizesHashTable) {
    prepareForUseSnapshot(vbid, {}, 100);
    loadVBucketFromLocalSnapshot(*engine, vbid, vbucket_state_replica);

    auto vb = store->getVBucket(vbid);
    ASSERT_TRUE(vb->shouldUseDcpCacheTransfer());
    ASSERT_EQ(100, vb->getNumTotalItems());
    ASSERT_FALSE(vb->canSnapshotRebalanceContinue());

    // Pre-sized for the on-disk item count while the table is still empty.
    ASSERT_EQ(0, vb->ht.getNumItems());
    const auto presized = vb->ht.getSize();
    EXPECT_GE(presized, 100);
    EXPECT_GT(presized, engine->getConfiguration().getHtSize());

    // Down-sizing of the empty table is blocked, even once the decrease
    // delay has passed (zero delay here).
    EXPECT_EQ(presized, vb->ht.getPreferredSize(std::chrono::seconds(0)));

    // Any state change ends the transfer and unblocks down-sizing; the
    // resizer may then shrink the table as normal.
    EXPECT_EQ(cb::engine_errc::success,
              store->setVBucketState(
                      vbid, vbucket_state_active, {}, TransferVB::No, cookie));
    EXPECT_TRUE(vb->canSnapshotRebalanceContinue());
    EXPECT_LT(vb->ht.getPreferredSize(std::chrono::seconds(0)), presized);
    // Unblocking does not itself resize the table.
    EXPECT_EQ(presized, vb->ht.getSize());
}

// With dcp_cache_transfer_ht_presize disabled the HashTable keeps its
// configured size.
TEST_P(EPBucketTestCouchstore, LoadVBucketFromLocalSnapshotPresizeDisabled) {
    engine->getConfiguration().setDcpCacheTransferHtPresize(false);
    prepareForUseSnapshot(vbid, {}, 100);
    loadVBucketFromLocalSnapshot(*engine, vbid, vbucket_state_replica);

    auto vb = store->getVBucket(vbid);
    ASSERT_TRUE(vb->shouldUseDcpCacheTransfer());
    EXPECT_EQ(engine->getConfiguration().getHtSize(), vb->ht.getSize());
}

// A snapshot loaded straight to active cannot receive a cache transfer, so
// no pre-sizing occurs.
TEST_P(EPBucketTestCouchstore, LoadVBucketFromLocalSnapshotToActiveNoPresize) {
    prepareForUseSnapshot(vbid, {}, 100);
    loadVBucketFromLocalSnapshot(*engine, vbid, vbucket_state_active);

    auto vb = store->getVBucket(vbid);
    ASSERT_FALSE(vb->shouldUseDcpCacheTransfer());
    EXPECT_EQ(engine->getConfiguration().getHtSize(), vb->ht.getSize());
}

TEST_P(EPBucketTestCouchstore, ExpectedNextState) {
    auto docKey = prepareForUseSnapshot(vbid);
    loadVBucketFromLocalSnapshot(
            *engine,
            vbid,
            vbucket_state_replica,
            nlohmann::json{{"use_snapshot", "fbr"},
                           {"expected_next_state", "replica"}});

    auto vb = store->getVBucket(vbid);
    EXPECT_TRUE(vb->isNextState(vbucket_state_replica));
    EXPECT_FALSE(vb->isNextState(vbucket_state_active));
    EXPECT_FALSE(vb->isNextState(vbucket_state_pending));
    EXPECT_FALSE(vb->isNextState(vbucket_state_dead));

    auto& epVb = dynamic_cast<EPVBucket&>(*vb);
    if (isFullEviction()) {
        EXPECT_FALSE(vb->shouldUseDcpCacheTransfer());
        // No transfer to a full-eviction replica, so no pre-sizing either.
        EXPECT_EQ(0, epVb.calculateCacheTransferHTItemEstimate(nullptr));
        return;
    }
    // Value eviction will configure CacheTransfer as an all_keys (no value
    // transfer)

    EXPECT_TRUE(vb->shouldUseDcpCacheTransfer());
    // A value-eviction replica still receives every key - sized as normal.
    EXPECT_EQ(epVb.getNumTotalItems(),
              epVb.calculateCacheTransferHTItemEstimate(nullptr));
    // Create a stream and validate the CTS configurationauto consumer =
    auto consumer =
            std::make_shared<MockDcpConsumer>(*engine, cookie, "test-consumer");
    auto passiveStream = std::static_pointer_cast<MockPassiveStream>(
            consumer->makePassiveStream(
                    *engine,
                    consumer,
                    "test-passive-stream",
                    cb::mcbp::DcpAddStreamFlag::CacheTransfer,
                    0 /* opaque */,
                    *vb,
                    0 /* startSeqno */,
                    0 /* vbUuid */,
                    0 /* snapStartSeqno */,
                    0 /* snapEndSeqno */,
                    0 /* vb_high_seqno */,
                    Collections::ManifestUid{} /* vb_manifest_uid */,
                    0 /* cacheTransfer */));
    auto streamReqJson = passiveStream->public_setupForNewStreamRequest(*vb);
    EXPECT_EQ(streamReqJson["cts"]["all_keys"], true);
}

TEST_P(EPBucketTestCouchstore, LoadVBucketFromLocalSnapshotWithPrepare) {
    nlohmann::json topology = {
            {"topology", nlohmann::json::array({{"active", "replica"}})}};
    auto docKey = prepareForUseSnapshot(vbid, topology);
    loadVBucketFromLocalSnapshot(*engine, vbid, vbucket_state_replica);
    auto vb = store->getVBucket(vbid);
    EXPECT_EQ(1, vb->getHighSeqno());
    EXPECT_TRUE(vb->shouldUseDcpCacheTransfer());
    EXPECT_EQ(CreateVbucketMethod::FBR, vb->getCreationMethod());
    EXPECT_FALSE(vb->canSnapshotRebalanceContinue());
    // use_snapshot warmed up the prepares
    const auto& pdm = dynamic_cast<const PassiveDurabilityMonitor&>(
            vb->getDurabilityMonitor());
    EXPECT_EQ(1, pdm.getNumTracked());
    EXPECT_EQ(0, pdm.getHighCompletedSeqno());
    EXPECT_EQ(1, vb->ht.getNumPreparedSyncWrites());

    EXPECT_EQ(cb::engine_errc::success,
              store->setVBucketState(vbid,
                                     vbucket_state_active,
                                     &topology,
                                     TransferVB::No,
                                     cookie));
    EXPECT_EQ(vbucket_state_active, vb->getState());
    const auto& adm = dynamic_cast<const ActiveDurabilityMonitor&>(
            vb->getDurabilityMonitor());
    EXPECT_EQ(1, adm.getNumTracked());
    EXPECT_EQ(0, adm.getHighCompletedSeqno());

    EXPECT_FALSE(vb->shouldUseDcpCacheTransfer());
    EXPECT_EQ(CreateVbucketMethod::FBR, vb->getCreationMethod());
    EXPECT_TRUE(vb->canSnapshotRebalanceContinue());
    vb->seqnoAcknowledged(
            std::shared_lock<folly::SharedMutex>(vb->getStateLock()),
            "replica",
            1);
    vb->processResolvedSyncWrites();
    EXPECT_EQ(0, adm.getNumTracked());
    EXPECT_EQ(1, adm.getHighCompletedSeqno());
    EXPECT_EQ(0, vb->ht.getNumPreparedSyncWrites());
    EXPECT_EQ(1, vb->ht.getNumItems());

    const auto options = static_cast<get_options_t>(
            QUEUE_BG_FETCH | HONOR_STATES | TRACK_REFERENCE | DELETE_TEMP |
            HIDE_LOCKED_CAS | TRACK_STATISTICS | GET_DELETED_VALUE);
    for (;;) {
        auto getValue = store->get(docKey, vbid, cookie, options);
        const auto status = getValue.getStatus();
        if (status != cb::engine_errc::would_block) {
            ASSERT_EQ(cb::engine_errc::success, status);
            ASSERT_TRUE(getValue.item);
            EXPECT_EQ(std::string_view("valueA"),
                      getValue.item->getValue()->to_string_view());
            break;
        }
        runBGFetcherTask();
    }
}

// Test that the vbucket canSnapshotRebalanceContinue flag is forced to true
// when above hwm.
TEST_P(EPBucketTestCouchstoreFE, MB_70916) {
    auto docKey = prepareForUseSnapshot(vbid);

    loadVBucketFromLocalSnapshot(*engine, vbid, vbucket_state_replica);

    auto vb = store->getVBucket(vbid);
    EXPECT_EQ(1, vb->getHighSeqno());
    EXPECT_TRUE(vb->shouldUseDcpCacheTransfer());
    EXPECT_EQ(CreateVbucketMethod::FBR, vb->getCreationMethod());
    EXPECT_FALSE(vb->canSnapshotRebalanceContinue());

    auto consumer =
            std::make_shared<MockDcpConsumer>(*engine, cookie, "test_consumer");

    // Force high-water mark to be less than mem_used. The addStream code will
    // then see that a CacheTransfer is not possible and flip
    // canSnapshotRebalanceContinue to true
    engine->getEpStats().setHighWaterMark(0);

    ASSERT_EQ(cb::engine_errc::success,
              consumer->addStream(
                      /*opaque*/ 0,
                      vbid,
                      cb::mcbp::DcpAddStreamFlag::CacheTransfer));

    // Before the fix, this flag remained false.
    EXPECT_TRUE(vb->canSnapshotRebalanceContinue());
}

/**
 * MB-75076: A snapshot taken before the source purged a dropped collection
 * still contains the dropped collection's data. Loading the vbucket from that
 * snapshot must schedule the purge (as warmup does), otherwise the data (and
 * item count) remains until some other compaction runs.
 */
TEST_P(EPBucketTestCouchstore,
       LoadVBucketFromLocalSnapshotPurgesDroppedCollection) {
    setVBucketStateAndRunPersistTask(vbid, vbucket_state_active);
    CollectionsManifest cm;
    setCollections(cookie, cm.add(CollectionEntry::fruit));
    store_item(vbid, makeStoredDocKey("key"), "value");
    store_item(vbid, makeStoredDocKey("apple", CollectionUid::fruit), "value");
    store_item(vbid, makeStoredDocKey("banana", CollectionUid::fruit), "value");
    flushVBucket(vbid);

    // Drop the collection, but don't run the purge before the snapshot
    setCollections(cookie, cm.remove(CollectionEntry::fruit));
    flushVBucket(vbid);
    ASSERT_TRUE(store->getVBucket(vbid)->getManifest().isDropInProgress());

    EXPECT_EQ(cb::engine_errc::success,
              engine->prepare_snapshot(*cookie, vbid, {}, [](auto&) {}));
    auto preserved = preserveSnapshot(*engine, vbid);
    auto& auxIoQ = *task_executor->getLpTaskQ(TaskType::AuxIO);
    for (;;) {
        const auto ret = engine->deleteVBucket(*cookie, vbid, true);
        if (ret != cb::engine_errc::would_block) {
            EXPECT_EQ(cb::engine_errc::success, ret);
            break;
        }
        runNextTask(auxIoQ, "Removing (dead) vb:0 from memory and disk");
    }
    restoreSnapshot(*engine, preserved);

    auto& mockEPBucket = dynamic_cast<MockEPBucket&>(*store);
    // The compaction scheduled for the drop went with the deleted vbucket
    ASSERT_FALSE(mockEPBucket.getCompactionTask(vbid));

    loadVBucketFromLocalSnapshot(*engine, vbid, vbucket_state_replica);

    auto vb = store->getVBucket(vbid);
    EXPECT_TRUE(vb->getManifest().isDropInProgress());
    EXPECT_EQ(3, vb->getNumTotalItems());

    // Before the fix, no purge was scheduled
    EXPECT_TRUE(mockEPBucket.getCompactionTask(vbid));
    runCollectionsEraser(vbid);

    EXPECT_FALSE(vb->getManifest().isDropInProgress());
    EXPECT_EQ(1, vb->getNumTotalItems());
}

/**
 * The error context is owned by the frontend's cookie (and released outside
 * of any bucket). Verify that a failing VBucketLoadingTask doesn't account
 * the memory for the error context to the bucket.
 */
TEST_P(EPBucketTestCouchstore, LoadVBucketFailureErrorContextNotInBucket) {
    setVBucketStateAndRunPersistTask(vbid, vbucket_state_active);
    store_item(vbid, makeStoredDocKey("key"), "value");
    flushVBucket(vbid);

    EXPECT_EQ(cb::engine_errc::success,
              engine->prepare_snapshot(*cookie, vbid, {}, [](auto&) {}));

    // deleteVBucket removes the vbucket's snapshot; preserve and restore it
    // around the delete
    const auto preserved = preserveSnapshot(*engine, vbid);
    ASSERT_FALSE(preserved.manifest.empty());
    const auto& snap = preserved.source;

    auto& taskQ = *task_executor->getLpTaskQ(TaskType::AuxIO);
    for (;;) {
        const auto ret = engine->deleteVBucket(*cookie, vbid, true);
        if (ret != cb::engine_errc::would_block) {
            EXPECT_EQ(cb::engine_errc::success, ret);
            break;
        }
        runNextTask(taskQ, "Removing (dead) vb:0 from memory and disk");
    }
    restoreSnapshot(*engine, preserved);

    // Replace the snapshot file with garbage so that mounting it fails
    std::filesystem::remove(snap / "0.couch.1");
    {
        std::ofstream file(snap / "0.couch.1", std::ios::binary);
        file << std::string(8192, 'x');
    }

    const nlohmann::json meta{{"use_snapshot", "fbr"}};
    ASSERT_EQ(
            cb::engine_errc::would_block,
            store->setVBucketState(
                    vbid, vbucket_state_active, &meta, TransferVB::No, cookie));

    const auto& client = engine->getArenaMallocClient();
    const auto baseline = cb::ArenaMalloc::getPreciseAllocated(client);
    runNextTask(taskQ, "Loading VBucket vb:0");
    EXPECT_THAT(cookie->getErrorContext(),
                ::testing::HasSubstr("VBucketLoadingTask::mountVBucket"));
    EXPECT_EQ(baseline, cb::ArenaMalloc::getPreciseAllocated(client));

    EXPECT_EQ(
            cb::engine_errc::failed,
            store->setVBucketState(
                    vbid, vbucket_state_active, &meta, TransferVB::No, cookie));
}

TEST_P(EPBucketFullEvictionTest, CompactionBgFetchMustCleanUp) {
    // Nexus only forwards the callback to the primary so this test doesn't
    // work for it.
    if (isNexus()) {
        GTEST_SKIP();
    }

    setVBucketStateAndRunPersistTask(vbid, vbucket_state_active);

    // Need two items, one to expire to hit our hook and one to skip with the
    // shutdown check
    auto keyToKeep = makeStoredDocKey("key2");
    store_item(vbid, makeStoredDocKey("key1"), "value", 1);
    store_item(vbid, keyToKeep, "value");

    flushVBucketToDiskIfPersistent(vbid, 2);

    // Define a callback that will call "cb" before the expiry callback
    class ExpiryCb : public Callback<Item&, const time_t&> {
    public:
        explicit ExpiryCb(ExpiredItemsCBPtr realExpiryCallback,
                          std::function<void()> callback)
            : cb(std::move(callback)),
              realExpiryCallback(std::move(realExpiryCallback)) {
        }

        void callback(Item& item, const time_t& time) override {
            cb();
            realExpiryCallback->callback(item, time);
        }

        std::function<void()> cb;
        ExpiredItemsCBPtr realExpiryCallback;
    };

    auto forceExpiry = [this] {
        // get the key which will now expire
        EXPECT_EQ(cb::engine_errc::no_such_key,
                  store->get(makeStoredDocKey("key1"),
                             vbid,
                             cookie,
                             get_options_t::NONE)
                          .getStatus());
        // flush - this removes from hash-table.
        flushVBucketToDiskIfPersistent(vbid, 1);
    };

    dynamic_cast<MockEPBucket*>(store)->mockMakeCompactionContext =
            [this, &forceExpiry](std::shared_ptr<CompactionContext> ctx) {
                EXPECT_TRUE(ctx->expiryCallback);
                auto callback = std::make_shared<ExpiryCb>(ctx->expiryCallback,
                                                           forceExpiry);
                ctx->expiryCallback = callback;
                ctx->timeToExpireFrom = 10;
                return ctx;
            };

    CompactionConfig config;
    config.internally_requested = false;
    auto* epBucket = dynamic_cast<EPBucket*>(store);
    if (epBucket) {
        epBucket->scheduleCompaction(
                vbid, config, cookie, std::chrono::milliseconds(0));
    }

    // Drive all the tasks through the queue
    auto runTasks = [this](TaskQueue& queue) {
        while (queue.getFutureQueueSize() > 0 ||
               queue.getReadyQueueSize() > 0) {
            ObjectRegistry::onSwitchThread(engine.get());
            runNextTask(queue);
        }
    };
    EXPECT_EQ(0, engine->getEpStats().bg_fetched_compaction);
    EXPECT_EQ(2, store->getVBucket(vbid)->ht.getNumItems());
    EXPECT_EQ(0, store->getVBucket(vbid)->ht.getNumTempItems());

    runTasks(*task_executor->getLpTaskQ(TaskType::AuxIO));

    if (!engine->getConfiguration().isCompactionExpiryFetchInline()) {
        runBGFetcherTask();
    }
    EXPECT_TRUE(mock_cookie_notified(cookie));
    EXPECT_EQ(cb::engine_errc::success, mock_waitfor_cookie(cookie));

    // bg-fetch ran
    EXPECT_EQ(1, engine->getEpStats().bg_fetched_compaction);
    EXPECT_EQ(1, store->getVBucket(vbid)->ht.getNumItems());
    // Expect that the temp item is cleaned-up, only if by chance client tries
    // to read the key again would this get cleaned up.
    EXPECT_EQ(0, store->getVBucket(vbid)->ht.getNumTempItems());
}

// Test coverage for MB-67091
// Test checks that if compaction is scheduled, but the vbucket is then deleted
// that compaction aborts.
TEST_P(EPBucketFullEvictionTest, CompactionVBucketDeleted) {
    if (isNexus()) {
        GTEST_SKIP();
    }

    setVBucketStateAndRunPersistTask(vbid, vbucket_state_active);

    CompactionConfig config;
    config.internally_requested = false;
    auto* epBucket = dynamic_cast<EPBucket*>(store);
    ASSERT_TRUE(epBucket);

    EXPECT_EQ(cb::engine_errc::would_block,
              epBucket->scheduleCompaction(
                      vbid, config, cookie, std::chrono::milliseconds(0)));

    bool postCompactionCompletionHookCalled = false;
    auto mockEPBucket = dynamic_cast<MockEPBucket*>(store);
    mockEPBucket->setPostCompactionCompletionHook(
            [this, &postCompactionCompletionHookCalled]() {
                postCompactionCompletionHookCalled = true;
            });

    // Run from a hook that will be called
    // within deleteVbucket - before compaction would be cancelled. This is
    // testing the weak_ptr acquire and abort logic
    mockEPBucket->deleteVbucketImplHook = [&mockEPBucket, this]() {
        auto task = mockEPBucket->getCompactionTask(vbid);
        ASSERT_TRUE(task);
        EXPECT_FALSE(task->run());
    };
    EXPECT_EQ(0, engine->getEpStats().compactionAborted);
    EXPECT_EQ(0, engine->getEpStats().compactionFailed);
    EXPECT_EQ(cb::engine_errc::success, store->deleteVBucket(vbid, nullptr));
    EXPECT_EQ(1, engine->getEpStats().compactionAborted);
    EXPECT_EQ(0, engine->getEpStats().compactionFailed);
    EXPECT_FALSE(postCompactionCompletionHookCalled);

    EXPECT_TRUE(mock_cookie_notified(cookie));
    EXPECT_EQ(cb::engine_errc::cancelled, mock_waitfor_cookie(cookie));
}

// Test coverage for MB-67091
// This test extends on CompactionVBucketDeleted by recreating the vbucket and
// rescheduling the compaction. In this case compaction should succeed.
TEST_P(EPBucketFullEvictionTest, CompactionVBucketRecreated) {
    if (isNexus()) {
        GTEST_SKIP();
    }

    setVBucketStateAndRunPersistTask(vbid, vbucket_state_active);

    CompactionConfig config;
    config.internally_requested = false;
    auto* epBucket = dynamic_cast<EPBucket*>(store);
    ASSERT_TRUE(epBucket);

    EXPECT_EQ(cb::engine_errc::would_block,
              epBucket->scheduleCompaction(
                      vbid, config, cookie, std::chrono::milliseconds(0)));

    EXPECT_EQ(cb::engine_errc::success, store->deleteVBucket(vbid, nullptr));
    EXPECT_TRUE(mock_cookie_notified(cookie));
    EXPECT_EQ(cb::engine_errc::cancelled, mock_waitfor_cookie(cookie));

    setVBucketStateAndRunPersistTask(vbid, vbucket_state_active);
    EXPECT_EQ(cb::engine_errc::would_block,
              epBucket->scheduleCompaction(
                      vbid, config, cookie, std::chrono::milliseconds(0)));

    bool postCompactionCompletionHookCalled = false;
    dynamic_cast<MockEPBucket*>(store)->setPostCompactionCompletionHook(
            [this, &postCompactionCompletionHookCalled]() {
                postCompactionCompletionHookCalled = true;
            });

    EXPECT_EQ(0, engine->getEpStats().compactionAborted);
    EXPECT_EQ(0, engine->getEpStats().compactionFailed);

    // Drive all the tasks through the queue.
    auto runTasks = [this](TaskQueue& queue) {
        while (queue.getFutureQueueSize() > 0 ||
               queue.getReadyQueueSize() > 0) {
            ObjectRegistry::onSwitchThread(engine.get());
            runNextTask(queue);
        }
    };
    runTasks(*task_executor->getLpTaskQ(TaskType::AuxIO));

    EXPECT_EQ(0, engine->getEpStats().compactionAborted);
    EXPECT_EQ(0, engine->getEpStats().compactionFailed);
    EXPECT_TRUE(postCompactionCompletionHookCalled);
    EXPECT_TRUE(mock_cookie_notified(cookie));
    EXPECT_EQ(cb::engine_errc::success, mock_waitfor_cookie(cookie));
}

struct BFilterPrintToStringCombinedName {
    std::string
    operator()(const ::testing::TestParamInfo<
               ::testing::tuple<std::string, std::string, bool>>& info) const {
        std::string bfilter = "_bfilter_enabled";
        if (!std::get<2>(info.param)) {
            bfilter = "_bfilter_disabled";
        }
        return std::get<0>(info.param) + "_" + std::get<1>(info.param) +
               bfilter;
    }
};

// Test cases which run in both Full and Value eviction
INSTANTIATE_TEST_SUITE_P(
        FullAndvalueEviction,
        EPBucketTest,
        STParameterizedBucketTest::persistentAllBackendsConfigValues(),
        STParameterizedBucketTest::PrintToStringParamName);

// Test cases which run only for Full eviction
INSTANTIATE_TEST_SUITE_P(
        FullEviction,
        EPBucketFullEvictionTest,
        EPBucketFullEvictionTest::
                fullEvictionAllBackendsAllCompactionFetchConfigValues(),
        STParameterizedBucketTest::PrintToStringParamName);

// Test cases which run only for Full eviction with bloom filters disabled
INSTANTIATE_TEST_SUITE_P(
        FullEviction,
        EPBucketFullEvictionNoBloomFilterTest,
        STParameterizedBucketTest::fullEvictionAllBackendsConfigValues(),
        STParameterizedBucketTest::PrintToStringParamName);

// Test cases which run in both Full and Value eviction, and with bloomfilter
// on and off.
INSTANTIATE_TEST_SUITE_P(FullAndValueEvictionBloomFilterOn,
                         EPBucketBloomFilterParameterizedTest,
                         EPBucketBloomFilterParameterizedTest::
                                 persistentAllBackendsConfigValues(),
                         STParameterizedBucketTest::PrintToStringParamName);

INSTANTIATE_TEST_SUITE_P(
        FullAndValueEvictionBloomFilterOff,
        EPBucketBloomFilterParameterizedTest,
        EPBucketBloomFilterParameterizedTest::bloomFilterDisabledConfigValues(),
        STParameterizedBucketTest::PrintToStringParamName);

INSTANTIATE_TEST_SUITE_P(EPBucketTest,
                         EPBucketTest,
                         STParameterizedBucketTest::persistentConfigValues(),
                         STParameterizedBucketTest::PrintToStringParamName);

INSTANTIATE_TEST_SUITE_P(EPBucketTestCouchstore,
                         EPBucketTestCouchstore,
                         STParameterizedBucketTest::couchstoreConfigValues(),
                         STParameterizedBucketTest::PrintToStringParamName);

INSTANTIATE_TEST_SUITE_P(EPBucketTestCouchstoreFE,
                         EPBucketTestCouchstoreFE,
                         STParameterizedBucketTest::couchstoreFEOnly(),
                         STParameterizedBucketTest::PrintToStringParamName);

#ifdef EP_USE_MAGMA

void EPBucketCDCTest::SetUp() {
    if (!config_string.empty()) {
        config_string += ";";
    }
    // Enable history retention
    config_string += "history_retention_bytes=10485760";

    EPBucketTest::SetUp();

    auto vb = store->getVBucket(vbid);
    ASSERT_TRUE(vb);

    manifest.add(CollectionEntry::historical,
                 cb::NoExpiryLimit,
                 true /*history*/,
                 ScopeEntry::defaultS);
    vb->updateFromManifest(
            std::shared_lock<folly::SharedMutex>(vb->getStateLock()),
            Collections::Manifest{std::string{manifest}});
    flush_vbucket_to_disk(vbid, 1);
}

TEST_P(EPBucketCDCTest, CollectionNonHistorical) {
    auto vb = store->getVBucket(vbid);
    const uint64_t initialHighSeqno = 1;
    ASSERT_EQ(initialHighSeqno, vb->getHighSeqno()); // From SetUp
    auto& manager = *vb->checkpointManager;
    manager.createNewCheckpoint();
    ASSERT_EQ(1, manager.getNumCheckpoints());
    ASSERT_EQ(1, manager.getNumItems()); // [cs
    ASSERT_EQ(1, manager.getNumOpenChkItems());

    const auto collection = CollectionEntry::defaultC;
    const auto key = makeStoredDocKey("key", collection);
    store_item(vbid, key, "valueA");
    store_item(vbid, key, "valueB");
    EXPECT_EQ(initialHighSeqno + 2, vb->getHighSeqno());

    EXPECT_EQ(1, manager.getNumCheckpoints());
    EXPECT_EQ(2, manager.getNumItems()); // [cs x m)
    EXPECT_EQ(2, manager.getNumOpenChkItems());
    EXPECT_EQ(initialHighSeqno + 2, manager.getHighSeqno());

    // Preconditions before flushing
    // magma
    constexpr auto statName = "magma_NSets";
    size_t nSets = 0;
    const auto& underlying = *store->getRWUnderlying(vbid);
    ASSERT_TRUE(underlying.getStat(statName, nSets));
    ASSERT_EQ(1, nSets);
    // KV
    const auto& manifest = vb->getManifest();
    ASSERT_EQ(0, manifest.lock(collection).getItemCount());
    const auto& stats = engine->getEpStats();
    ASSERT_EQ(0, stats.totalDeduplicatedFlusher);

    // Test + postconditions
    flush_vbucket_to_disk(vbid, 1);
    // magma
    ASSERT_TRUE(underlying.getStat(statName, nSets));
    EXPECT_EQ(2, nSets);
    // KV
    EXPECT_EQ(1, manifest.lock(collection).getItemCount());
    EXPECT_EQ(0, stats.totalDeduplicatedFlusher);
}

TEST_P(EPBucketCDCTest, CollectionHistorical) {
    auto vb = store->getVBucket(vbid);
    const uint64_t initialHighSeqno = 1;
    ASSERT_EQ(initialHighSeqno, vb->getHighSeqno()); // From SetUp
    auto& manager = *vb->checkpointManager;
    manager.createNewCheckpoint();
    ASSERT_EQ(1, manager.getNumCheckpoints());
    ASSERT_EQ(1, manager.getNumItems()); // [cs
    ASSERT_EQ(1, manager.getNumOpenChkItems());

    const auto collection = CollectionEntry::historical;
    const auto key = makeStoredDocKey("key", collection);
    store_item(vbid, key, "valueA");
    store_item(vbid, key, "valueB");
    EXPECT_EQ(initialHighSeqno + 2, vb->getHighSeqno());

    EXPECT_EQ(2, manager.getNumCheckpoints());
    EXPECT_EQ(5, manager.getNumItems()); // [cs m ce] [cs m)
    EXPECT_EQ(2, manager.getNumOpenChkItems());
    EXPECT_EQ(initialHighSeqno + 2, manager.getHighSeqno());

    // Preconditions before flushing
    // magma
    constexpr auto statName = "magma_NSets";
    size_t nSets = 0;
    const auto& underlying = *store->getRWUnderlying(vbid);
    ASSERT_TRUE(underlying.getStat(statName, nSets));
    ASSERT_EQ(1, nSets);
    // KV
    const auto& manifest = vb->getManifest();
    ASSERT_EQ(0, manifest.lock(collection).getItemCount());
    const auto& stats = engine->getEpStats();
    ASSERT_EQ(0, stats.totalDeduplicatedFlusher);

    // Test + postconditions
    flush_vbucket_to_disk(vbid, 2);
    // magma
    ASSERT_TRUE(underlying.getStat(statName, nSets));
    EXPECT_EQ(3, nSets);
    // KV - Note: item count doesn't increase for historical revisions
    EXPECT_EQ(1, manifest.lock(collection).getItemCount());
    EXPECT_EQ(0, stats.totalDeduplicatedFlusher);
}

TEST_P(EPBucketCDCTest, CollectionHistorical_RetentionDisabled_MemoryDedup) {
    auto& config = engine->getConfiguration();
    config.setHistoryRetentionBytes(0);

    auto vb = store->getVBucket(vbid);
    const uint64_t initialHighSeqno = 1;
    ASSERT_EQ(initialHighSeqno, vb->getHighSeqno()); // From SetUp
    auto& manager = *vb->checkpointManager;
    manager.createNewCheckpoint();
    flushVBucket(vbid);
    ASSERT_EQ(1, manager.getNumCheckpoints());
    ASSERT_EQ(1, manager.getNumItems()); // [cs
    ASSERT_EQ(1, manager.getNumOpenChkItems());

    const auto collection = CollectionEntry::historical;
    const auto key = makeStoredDocKey("key", collection);
    store_item(vbid, key, "valueA");
    store_item(vbid, key, "valueB");
    EXPECT_EQ(initialHighSeqno + 2, vb->getHighSeqno());

    EXPECT_EQ(1, manager.getNumCheckpoints());
    EXPECT_EQ(2, manager.getNumItems()); // [cs x m:2)
    EXPECT_EQ(2, manager.getNumOpenChkItems());
    EXPECT_EQ(initialHighSeqno + 2, manager.getHighSeqno());
}

TEST_P(EPBucketCDCTest, CollectionHistorical_RetentionDisabled_FlusherDedup) {
    auto& config = engine->getConfiguration();
    config.setHistoryRetentionBytes(0);

    auto vb = store->getVBucket(vbid);
    const uint64_t initialHighSeqno = 1;
    ASSERT_EQ(initialHighSeqno, vb->getHighSeqno()); // From SetUp
    flushVBucket(vbid);
    auto& manager = *vb->checkpointManager;
    manager.createNewCheckpoint();
    ASSERT_EQ(1, manager.getNumCheckpoints());
    ASSERT_EQ(1, manager.getNumItems()); // [cs
    ASSERT_EQ(1, manager.getNumOpenChkItems());

    const auto collection = CollectionEntry::historical;
    const auto key = makeStoredDocKey("key", collection);
    store_item(vbid, key, "valueA");

    // Note: Need to queue the 2 mutations into different checkpoints for
    // verifying what happens at Flusher-dedup - duplicates would never reach
    // the flusher otherwise
    manager.createNewCheckpoint();

    store_item(vbid, key, "valueB");
    EXPECT_EQ(initialHighSeqno + 2, vb->getHighSeqno());

    EXPECT_EQ(2, manager.getNumCheckpoints());
    EXPECT_EQ(5, manager.getNumItems()); // [cs m ce] [cs m)
    EXPECT_EQ(2, manager.getNumOpenChkItems());
    EXPECT_EQ(initialHighSeqno + 2, manager.getHighSeqno());
    EXPECT_EQ(5, manager.getNumItemsForPersistence());

    // Preconditions before flushing
    // magma
    constexpr auto statName = "magma_NSets";
    size_t nSets = 0;
    const auto& underlying = *store->getRWUnderlying(vbid);
    ASSERT_TRUE(underlying.getStat(statName, nSets));
    ASSERT_EQ(1, nSets);
    // KV
    const auto& manifest = vb->getManifest();
    ASSERT_EQ(0, manifest.lock(collection).getItemCount());
    const auto& stats = engine->getEpStats();
    ASSERT_EQ(0, stats.totalDeduplicatedFlusher);

    // Test + postconditions
    flush_vbucket_to_disk(vbid, 1);
    // magma
    ASSERT_TRUE(underlying.getStat(statName, nSets));
    // Test: Only increased by 1, only the latest mutation persisted
    EXPECT_EQ(2, nSets);
    // KV
    EXPECT_EQ(1, manifest.lock(collection).getItemCount());
    EXPECT_EQ(1, stats.totalDeduplicatedFlusher);
}

/**
 * MB-75822: Create and drop of the same collection queued while history
 * retention is disabled, then flushed after it is enabled. The batch is
 * written with the history mode of its checkpoint (disabled), so the flusher
 * must de-duplicate the create against the drop: magma rejects a batch with
 * duplicate keys when history is disabled.
 */
TEST_P(EPBucketCDCTest, SystemEventsDedupedWhenHistoryEnabledBeforeFlush) {
    auto& config = engine->getConfiguration();
    config.setHistoryRetentionBytes(0);
    flushVBucket(vbid);

    auto vb = store->getVBucket(vbid);
    auto& manager = *vb->checkpointManager;
    ASSERT_EQ(CheckpointHistorical::No, manager.getOpenCheckpointHistorical());
    const auto initialHighSeqno = vb->getHighSeqno();

    // Create and drop a collection, both system events share one key
    const auto collection = CollectionEntry::fruit;
    manifest.add(collection, cb::NoExpiryLimit, {}, ScopeEntry::defaultS);
    vb->updateFromManifest(
            std::shared_lock<folly::SharedMutex>(vb->getStateLock()),
            Collections::Manifest{std::string{manifest}});
    manifest.remove(collection);
    vb->updateFromManifest(
            std::shared_lock<folly::SharedMutex>(vb->getStateLock()),
            Collections::Manifest{std::string{manifest}});
    ASSERT_EQ(initialHighSeqno + 2, vb->getHighSeqno());

    // Enable history before the flusher runs
    config.setHistoryRetentionBytes(10_MiB);
    ASSERT_TRUE(store->isHistoryRetentionEnabled());
    ASSERT_EQ(CheckpointHistorical::Yes, manager.getOpenCheckpointHistorical());

    const auto& stats = engine->getEpStats();
    const auto dedupedBefore = stats.totalDeduplicatedFlusher.load();
    const auto commitFailedBefore = stats.commitFailed.load();

    // Test: the historical=No batch persists only the drop. Before the fix
    // both events were kept and magma failed the batch.
    const auto res = dynamic_cast<EPBucket&>(*store).flushVBucket(vbid);
    EXPECT_EQ(1, res.numFlushed);
    EXPECT_EQ(dedupedBefore + 1, stats.totalDeduplicatedFlusher);
    EXPECT_EQ(commitFailedBefore, stats.commitFailed);

    // Nothing else to persist
    flush_vbucket_to_disk(vbid, 0);
    EXPECT_FALSE(vb->lockCollections().exists(collection));
}

/**
 * MB-75822: The reverse of SystemEventsDedupedWhenHistoryEnabledBeforeFlush.
 * Create and drop of the same collection queued while history retention is
 * enabled, then flushed after it is disabled. The batch is historical, but
 * with history disabled there is nothing to retain, so the flusher
 * de-duplicates the create against the drop (as it did before MB-75822).
 */
TEST_P(EPBucketCDCTest, SystemEventsDedupedWhenHistoryDisabledBeforeFlush) {
    auto vb = store->getVBucket(vbid);
    auto& manager = *vb->checkpointManager;
    ASSERT_TRUE(store->isHistoryRetentionEnabled());
    ASSERT_EQ(CheckpointHistorical::Yes, manager.getOpenCheckpointHistorical());
    const auto initialHighSeqno = vb->getHighSeqno();

    // Create and drop a collection, both system events share one key
    const auto collection = CollectionEntry::fruit;
    manifest.add(collection, cb::NoExpiryLimit, {}, ScopeEntry::defaultS);
    vb->updateFromManifest(
            std::shared_lock<folly::SharedMutex>(vb->getStateLock()),
            Collections::Manifest{std::string{manifest}});
    manifest.remove(collection);
    vb->updateFromManifest(
            std::shared_lock<folly::SharedMutex>(vb->getStateLock()),
            Collections::Manifest{std::string{manifest}});
    ASSERT_EQ(initialHighSeqno + 2, vb->getHighSeqno());

    // Disable history before the flusher runs
    auto& config = engine->getConfiguration();
    config.setHistoryRetentionBytes(0);
    ASSERT_FALSE(store->isHistoryRetentionEnabled());
    ASSERT_EQ(CheckpointHistorical::No, manager.getOpenCheckpointHistorical());

    const auto& stats = engine->getEpStats();
    const auto dedupedBefore = stats.totalDeduplicatedFlusher.load();
    const auto commitFailedBefore = stats.commitFailed.load();

    // Test: the historical=Yes batch persists only the drop
    const auto res = dynamic_cast<EPBucket&>(*store).flushVBucket(vbid);
    EXPECT_EQ(1, res.numFlushed);
    EXPECT_EQ(dedupedBefore + 1, stats.totalDeduplicatedFlusher);
    EXPECT_EQ(commitFailedBefore, stats.commitFailed);

    // Nothing else to persist
    flush_vbucket_to_disk(vbid, 0);
    EXPECT_FALSE(vb->lockCollections().exists(collection));
}

// Create and drop of the same collection (same key) received by a replica in
// two snapshots and flushed in one batch must both be persisted.
TEST_P(EPBucketCDCTest, ReplicaSystemEventsNotFlusherDeduped) {
    const Vbid replicaVbid{1};
    setVBucketStateAndRunPersistTask(replicaVbid, vbucket_state_replica);
    auto replica = store->getVBucket(replicaVbid);
    ASSERT_TRUE(replica);
    auto& manager = *replica->checkpointManager;

    const auto collection = CollectionEntry::historical;

    // Snapshot {1,1}: create the collection. The snapshots are historical, as
    // an active with history retention enabled would send them.
    manager.createSnapshot(
            1, 1, 0, {}, CheckpointType::Memory, 1, CheckpointHistorical::Yes);
    replica->replicaBeginCollection(Collections::ManifestUid(1),
                                    {ScopeID::Default, collection},
                                    collection.name,
                                    {},
                                    CanDeduplicate::No,
                                    Collections::ManifestUid{},
                                    1);

    // Snapshot {2,2}: drop the collection
    manager.createSnapshot(
            2, 2, 0, {}, CheckpointType::Memory, 2, CheckpointHistorical::Yes);
    replica->replicaDropCollection(
            Collections::ManifestUid(2), collection, false, 2);

    EXPECT_EQ(2, replica->getHighSeqno());
    EXPECT_EQ(2, manager.getNumCheckpoints());

    // Preconditions before flushing
    constexpr auto statName = "magma_NSets";
    size_t nSetsBefore = 0;
    const auto& underlying = *store->getRWUnderlying(replicaVbid);
    ASSERT_TRUE(underlying.getStat(statName, nSetsBefore));
    const auto& stats = engine->getEpStats();
    const auto dedupedBefore = stats.totalDeduplicatedFlusher.load();

    // Test: both system events persisted, nothing deduplicated
    flush_vbucket_to_disk(replicaVbid, 2);
    size_t nSetsAfter = 0;
    ASSERT_TRUE(underlying.getStat(statName, nSetsAfter));
    EXPECT_EQ(nSetsBefore + 2, nSetsAfter);
    EXPECT_EQ(dedupedBefore, stats.totalDeduplicatedFlusher);
    EXPECT_FALSE(replica->lockCollections().exists(collection));
}

TEST_P(EPBucketCDCTest, CollectionInterleaved) {
    auto vb = store->getVBucket(vbid);
    const uint64_t initialHighSeqno = 1;
    ASSERT_EQ(initialHighSeqno, vb->getHighSeqno()); // From SetUp
    auto& manager = *vb->checkpointManager;
    manager.createNewCheckpoint();
    ASSERT_EQ(1, manager.getNumCheckpoints());
    ASSERT_EQ(1, manager.getNumItems()); // [cs
    ASSERT_EQ(1, manager.getNumOpenChkItems());

    const auto keyHistorical =
            makeStoredDocKey("key", CollectionEntry::historical);
    const auto keyNonHistorical =
            makeStoredDocKey("key", CollectionEntry::defaultC);
    const auto value = "value";
    for (uint8_t i = 0; i < 2; ++i) {
        store_item(vbid, keyHistorical, value);
        store_item(vbid, keyNonHistorical, value);
    }
    EXPECT_EQ(initialHighSeqno + 4, vb->getHighSeqno());

    // Note: It is important to ensure that both revisions for keyNonHistorical
    // survived in-memory deduplication - We are verifying flusher-dedup here
    const auto& list =
            CheckpointManagerTestIntrospector::public_getCheckpointList(
                    manager);
    ASSERT_EQ(2, list.size());
    // First checkpoint
    auto ckptIt = list.begin();
    EXPECT_EQ(CHECKPOINT_CLOSED, (*ckptIt)->getState());
    auto it = (*ckptIt)->begin();
    ++it;
    ++it;
    EXPECT_EQ(queue_op::mutation, (*it)->getOperation());
    EXPECT_EQ(initialHighSeqno + 1, (*it)->getBySeqno());
    EXPECT_EQ(keyHistorical, (*it)->getDocKey());
    ++it;
    EXPECT_EQ(queue_op::mutation, (*it)->getOperation());
    EXPECT_EQ(initialHighSeqno + 2, (*it)->getBySeqno());
    EXPECT_EQ(keyNonHistorical, (*it)->getDocKey());
    ++it;
    EXPECT_EQ(queue_op::checkpoint_end, (*it)->getOperation());
    // Second checkpoint
    ++ckptIt;
    EXPECT_EQ(CHECKPOINT_OPEN, (*ckptIt)->getState());
    it = (*ckptIt)->begin();
    ++it;
    ++it;
    EXPECT_EQ(queue_op::mutation, (*it)->getOperation());
    EXPECT_EQ(initialHighSeqno + 3, (*it)->getBySeqno());
    EXPECT_EQ(keyHistorical, (*it)->getDocKey());
    ++it;
    EXPECT_EQ(queue_op::mutation, (*it)->getOperation());
    EXPECT_EQ(initialHighSeqno + 4, (*it)->getBySeqno());
    EXPECT_EQ(keyNonHistorical, (*it)->getDocKey());

    // Preconditions
    // magma
    constexpr auto statName = "magma_NSets";
    size_t initialNSets = 0;
    const auto& underlying = *store->getRWUnderlying(vbid);
    ASSERT_TRUE(underlying.getStat(statName, initialNSets));
    EXPECT_EQ(1, initialNSets);
    // KV
    const auto& manifest = vb->getManifest();
    ASSERT_EQ(0, manifest.lock(CollectionEntry::historical).getItemCount());
    ASSERT_EQ(0, manifest.lock(CollectionEntry::defaultC).getItemCount());

    // Test + postconditions
    // Note:
    // . 2 historical mutations -> both persisted
    // . 2 non-historical mutations -> only 1 persisted
    const auto expectedNumPersisted = 3;
    flush_vbucket_to_disk(vbid, expectedNumPersisted);
    // magma
    size_t nSets = 0;
    ASSERT_TRUE(underlying.getStat(statName, nSets));
    EXPECT_EQ(initialNSets + expectedNumPersisted, nSets);
    // KV
    // Note: item count doesn't increase for historical revisions
    EXPECT_EQ(1, manifest.lock(CollectionEntry::historical).getItemCount());
    EXPECT_EQ(1, manifest.lock(CollectionEntry::defaultC).getItemCount());
}

TEST_P(EPBucketCDCTest, SetVBStatePreservesHistory) {
    auto vb = store->getVBucket(vbid);
    const uint64_t initialHighSeqno = 1;
    ASSERT_EQ(initialHighSeqno, vb->getHighSeqno()); // From SetUp
    auto& manager = *vb->checkpointManager;
    manager.createNewCheckpoint();
    ASSERT_EQ(1, manager.getNumCheckpoints());
    ASSERT_EQ(1, manager.getNumItems()); // [cs
    ASSERT_EQ(1, manager.getNumOpenChkItems());

    // Write a couple of mutations to disk
    const auto collection = CollectionEntry::historical;
    const auto key = makeStoredDocKey("key", collection);
    store_item(vbid, key, "valueA");
    store_item(vbid, key, "valueB");
    EXPECT_EQ(initialHighSeqno + 2, vb->getHighSeqno());
    // Preconditions before flushing
    constexpr auto statName = "magma_NSets";
    size_t nSets = 0;
    auto& underlying =
            dynamic_cast<MagmaKVStore&>(*store->getRWUnderlying(vbid));
    ASSERT_TRUE(underlying.getStat(statName, nSets));
    ASSERT_EQ(1, nSets);
    // Flush + Postconditions
    flush_vbucket_to_disk(vbid, 2);
    ASSERT_TRUE(underlying.getStat(statName, nSets));
    EXPECT_EQ(3, nSets);

    // History enabled since bucket creation
    ASSERT_EQ(1, underlying.getHistoryStartSeqno(vbid));

    // Now a simple vbstate change (eg, new SyncRepl topology by ns_server)
    auto meta =
            nlohmann::json{{"topology", nlohmann::json::array({{"a", "b"}})}};
    ASSERT_EQ(cb::engine_errc::success,
              store->setVBucketState(vbid, vbucket_state_active, &meta));
    // Flush it to disk.
    // Before the fix for MB-55467, this step wrongly resets the history at
    // storage level.
    flushVBucket(vbid);
    // History still there, nothing discarded. Before the fix
    // history_start_seqno=0 at this point.
    EXPECT_EQ(1, underlying.getHistoryStartSeqno(vbid));
}

TEST_P(EPBucketCDCTest, CompactionPreservesHistory) {
    auto vb = store->getVBucket(vbid);
    const uint64_t initialHighSeqno = vb->getHighSeqno();
    ASSERT_GT(initialHighSeqno, 0); // From SetUp

    // Write a mutation into the historical collection to disk
    store_item(vbid,
               makeStoredDocKey("key", CollectionEntry::historical),
               "value");
    EXPECT_EQ(initialHighSeqno + 1, vb->getHighSeqno());
    flush_vbucket_to_disk(vbid, 1);

    // History enabled since bucket creation
    auto& underlying =
            dynamic_cast<MagmaKVStore&>(*store->getRWUnderlying(vbid));
    ASSERT_EQ(1, underlying.getHistoryStartSeqno(vbid));

    // Note: We need the next drop-collection step as that's what makes us flow
    // into the right compaction path that is under test here.

    // Create some other collection ..
    manifest.add(CollectionEntry::fruit,
                 cb::NoExpiryLimit,
                 false /*history*/,
                 ScopeEntry::defaultS);
    vb->updateFromManifest(
            std::shared_lock<folly::SharedMutex>(vb->getStateLock()),
            Collections::Manifest{std::string{manifest}});
    EXPECT_EQ(initialHighSeqno + 2, vb->getHighSeqno());
    // .. write some data into it
    store_item(vbid, makeStoredDocKey("key", CollectionEntry::fruit), "value");
    EXPECT_EQ(initialHighSeqno + 3, vb->getHighSeqno());
    // .. and flush to disk
    flush_vbucket_to_disk(vbid, 2);
    // Now drop the newly created collection..
    manifest.remove(CollectionEntry::fruit);
    vb->updateFromManifest(
            std::shared_lock<folly::SharedMutex>(vb->getStateLock()),
            Collections::Manifest{std::string{manifest}});
    EXPECT_EQ(initialHighSeqno + 4, vb->getHighSeqno());
    // .. and persist the drop to disk
    flush_vbucket_to_disk(vbid, 1);

    // Now trigger compaction.
    // Before the fix for MB-55467, this step wrongly resets the history at
    // storage level.
    CompactionConfig config;
    std::vector<CookieIface*> cookies;
    dynamic_cast<EPBucket&>(*store).doCompact(vbid, config, cookies);
    // History still there, nothing discarded. Before the fix
    // history_start_seqno=0 at this point.
    EXPECT_EQ(1, underlying.getHistoryStartSeqno(vbid));
}

INSTANTIATE_TEST_SUITE_P(EPBucketCDCTest,
                         EPBucketCDCTest,
                         STParameterizedBucketTest::magmaConfigValues(),
                         STParameterizedBucketTest::PrintToStringParamName);
#endif // EP_USE_MAGMA