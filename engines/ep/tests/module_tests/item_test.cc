/* -*- MODE: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *     Copyright 2017-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */

/*
 * Testsuite for Item class in ep-engine.
 */

#include "item.h"
#include "test_helpers.h"

#include <folly/portability/GTest.h>
#include <memcached/protocol_binary.h>
#include <xattr/blob.h>
#include <memory>
#include <sstream>
#include <unordered_set>

class ItemNoValuePruneTest : public ::testing::TestWithParam<
                             std::tuple<IncludeValue, IncludeXattrs>> {
public:

    SingleThreadedRCPtr<Item> item;
    void SetUp() override {
        item = make_STRCPtr<Item>(makeStoredDocKey("key"),
                                  Vbid(0),
                                  queue_op::empty,
                                  /*revSeq*/ 0,
                                  /*bySeq*/ 0);
    }
};

TEST_P(ItemNoValuePruneTest, testPrune) {
    IncludeValue includeValue = std::get<0>(GetParam());
    IncludeXattrs includeXattrs = std::get<1>(GetParam());
    item->removeBodyAndOrXattrs(
            includeValue, includeXattrs, IncludeDeletedUserXattrs::No);

    auto datatype = item->getDataType();
    EXPECT_FALSE(cb::mcbp::datatype::is_json(datatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_xattr(datatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_snappy(datatype));
    EXPECT_TRUE(cb::mcbp::datatype::is_raw(datatype));
    // should not have value
    EXPECT_EQ(0, item->getNBytes());
}

INSTANTIATE_TEST_SUITE_P(
        PruneTestWithParameters,
        ItemNoValuePruneTest,
        ::testing::Combine(
                testing::Values(IncludeValue::Yes,
                                IncludeValue::No,
                                IncludeValue::NoWithUnderlyingDatatype),
                testing::Values(IncludeXattrs::Yes, IncludeXattrs::No)));

class ItemTest : public ::testing::Test {
public:

    SingleThreadedRCPtr<Item> item;
};

/**
 * Tests for pruning the body and/or xattrs from an Item. Parameterised on
 * whether the input value is Snappy-compressed.
 */
class ItemPruneTest : public ItemTest,
                      public ::testing::WithParamInterface<bool> {
public:
    void SetUp() override {
        std::string data = createXattrValue(valueData);
        protocol_binary_datatype_t datatype = (PROTOCOL_BINARY_DATATYPE_JSON |
                                               PROTOCOL_BINARY_DATATYPE_XATTR);

        item = make_STRCPtr<Item>(makeStoredDocKey("key"),
                                  0,
                                  0,
                                  data.data(),
                                  data.size(),
                                  datatype);
        maybeCompress();
    }

    bool isCompressed() const {
        return GetParam();
    }

    /**
     * Compress the item's value if the test is parameterised on compressed
     * input.
     */
    void maybeCompress() {
        if (isCompressed()) {
            ASSERT_TRUE(item->compressValue(true /*force*/));
            ASSERT_TRUE(cb::mcbp::datatype::is_snappy(item->getDataType()));
        }
    }

    // Pad the value so compression decreases its size; compressValue() leaves
    // the value uncompressed if compression does not decrease its size.
    std::string valueData =
            R"({"json":"yes","pad":")" + std::string(64, 'a') + R"("})";
};

TEST_F(ItemTest, formatSmallUncompressibleBlob_MB_54680) {
    std::unique_ptr<Blob> b(Blob::New("a\nb", 3));
    b->setUncompressible();
    std::stringstream ss;
    ss << *b;
    EXPECT_NE(ss.str().find("<a 0a b>"), std::string::npos);
}

TEST_F(ItemTest, getAndSetCachedDataType) {
    std::string valueData = R"(raw data)";
    item = make_STRCPtr<Item>(
            makeStoredDocKey("key"), 0, 0, valueData.c_str(), valueData.size());

    // Item was created with no extended meta data so datatype should be
    // the default PROTOCOL_BINARY_RAW_BYTES
    EXPECT_EQ(PROTOCOL_BINARY_RAW_BYTES, item->getDataType());

    // We can set still set the cached datatype
    item->setDataType(PROTOCOL_BINARY_DATATYPE_SNAPPY);
    // Check that the datatype equals what we set it to
    EXPECT_EQ(PROTOCOL_BINARY_DATATYPE_SNAPPY, item->getDataType());

    std::string jsonValueData = R"({"json":"yes"})";

    auto blob = Blob::New(jsonValueData.c_str(), jsonValueData.size());

    // Replace the item's blob with one that contains extended meta data
    item->replaceValue(TaggedPtr<Blob>(blob, TaggedPtrBase::NoTagValue));
    item->setDataType(PROTOCOL_BINARY_DATATYPE_JSON);

    // Expect the cached datatype to be equal to the one in the new blob
    EXPECT_EQ(PROTOCOL_BINARY_DATATYPE_JSON,
              (PROTOCOL_BINARY_DATATYPE_JSON & item->getDataType()));
}

TEST_F(ItemTest, checkNRUandFreqCounterValueSetCorrectly) {
    std::string valueData = R"(raw data)";
    item = make_STRCPtr<Item>(makeStoredDocKey("key"),
                              0 /* flags */,
                              0 /* exptime */,
                              valueData.c_str(),
                              valueData.size(),
                              PROTOCOL_BINARY_RAW_BYTES,
                              0 /* cas */,
                              -1 /* bySeqno */,
                              Vbid(0),
                              1 /* revSeqno */,
                              128 /* freqCount */);
    EXPECT_EQ(128, item->getFreqCounterValue());
}

TEST_F(ItemTest, retainInfoUponItemCopy) {
    // Setup the item using non-default parameters
    std::string valueData = R"(oranges)";
    auto key = makeStoredDocKey("apples");
    Item item1 = Item(key,
                      0xdeadbeef /* flags */,
                      3600 /* exptime */,
                      valueData.c_str(),
                      valueData.size(),
                      PROTOCOL_BINARY_DATATYPE_JSON,
                      42 /* cas */,
                      7 /* bySeqno */,
                      Vbid(99),
                      13 /* revSeqno */,
                      128 /* freqCount */);
    // Delete the item via TTL
    item1.setDeleted(DeleteSource::TTL);

    // Set non-default committed state.
    using namespace cb::durability;
    item1.setPendingSyncWrite(
            Requirements{Level::MajorityAndPersistOnMaster, Timeout(3)});
    item1.setPreparedMaybeVisible();

    // Copy item using constructor
    Item item2 = Item(item1);

    EXPECT_EQ(item1, item2) << "Item values not retained on copy";
}

/// Check behaviour of compressValue if value is null - it should be
/// unaffected.
TEST_F(ItemTest, compressNullValue) {
    auto item1 = make_STRCPtr<Item>(makeStoredDocKey("key"), 0, 0, nullptr, 0);
    auto item2 = make_STRCPtr<Item>(makeStoredDocKey("key"), 0, 0, nullptr, 0);
    // Sanity - should start identical.
    ASSERT_EQ(*item1, *item2);
    // Test - after compressing the items should still be the same - cannot
    // compress a zero-length value to a smaller size ;)
    item2->compressValue();
    EXPECT_EQ(*item1, *item2);
}

/**
 * Verifies the behaviour of the 'force' compression flag.
 */
TEST_F(ItemTest, ForceCompression) {
    // Simulating a real scenario here. IncludeValue::NoWithUnderlyingDatatype
    // has produced an uncompressed item with the Snappy flag set.
    auto item = makeCompressibleItem(Vbid(0),
                                     makeStoredDocKey("key"),
                                     "" /*body*/,
                                     PROTOCOL_BINARY_RAW_BYTES,
                                     false /*compressed*/,
                                     true /*xattr*/);
    item->setDataType(item->getDataType() | PROTOCOL_BINARY_DATATYPE_SNAPPY);

    auto originalSize = item->getNBytes();
    ASSERT_GT(originalSize, 1);

    // 1) Datatype snappy and don't force compression -> skip compression
    EXPECT_TRUE(item->compressValue(false /*force*/));
    EXPECT_EQ(originalSize, item->getNBytes());

    // 2) Datatype snappy and force compression -> compress
    EXPECT_TRUE(item->compressValue(true /*force*/));
    EXPECT_LT(item->getNBytes(), originalSize);
}

/**
 * Note: This test verifies the behaviour of Item::compressValue() in the case
 * where compression is forced on a value that is already compressed.
 * That is not supposed to happen in production, the test just shows that the
 * call is safe and just a NOP.
 */
TEST_F(ItemTest, ForceCompressForAlreadyCompressedValue) {
    const std::string uncompressedValue = "body000000000000000000000000000000";
    auto item = makeCompressibleItem(Vbid(0),
                                     makeStoredDocKey("key"),
                                     uncompressedValue,
                                     PROTOCOL_BINARY_RAW_BYTES,
                                     true /*compressed*/,
                                     false /*xattr*/);
    ASSERT_TRUE(cb::mcbp::datatype::is_snappy(item->getDataType()));

    EXPECT_TRUE(item->compressValue(true /*force*/));

    const auto firstCompressionSize = item->getNBytes();
    EXPECT_GT(firstCompressionSize, 0);
    EXPECT_LT(firstCompressionSize, uncompressedValue.size());
    EXPECT_TRUE(cb::mcbp::datatype::is_snappy(item->getDataType()));

    // Verify that compressing twice is just a NOP
    EXPECT_TRUE(item->compressValue(true /*force*/));
    EXPECT_GT(item->getNBytes(), 0);
    EXPECT_EQ(firstCompressionSize, item->getNBytes());
    EXPECT_TRUE(cb::mcbp::datatype::is_snappy(item->getDataType()));
}

TEST_P(ItemPruneTest, testPruneNothing) {
    item->removeBodyAndOrXattrs(IncludeValue::Yes,
                                IncludeXattrs::Yes,
                                IncludeDeletedUserXattrs::No);

    auto datatype = item->getDataType();
    EXPECT_TRUE(cb::mcbp::datatype::is_json(datatype));
    EXPECT_TRUE(cb::mcbp::datatype::is_xattr(datatype));
    EXPECT_EQ(isCompressed(), cb::mcbp::datatype::is_snappy(datatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_raw(datatype));

    // data should include the value and the xattrs
    ASSERT_TRUE(item->decompressValue());
    auto data = createXattrValue(valueData);
    EXPECT_EQ(data.size(), item->getNBytes());
    EXPECT_EQ(0, memcmp(item->getData(), data.data(), item->getNBytes()));
}

TEST_P(ItemPruneTest, testPruneXattrs) {
    item->removeBodyAndOrXattrs(
            IncludeValue::Yes, IncludeXattrs::No, IncludeDeletedUserXattrs::No);

    auto datatype = item->getDataType();
    EXPECT_TRUE(cb::mcbp::datatype::is_json(datatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_xattr(datatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_snappy(datatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_raw(datatype));

    // data should include the value but not the xattrs
    EXPECT_EQ(valueData.size(), item->getNBytes());
    EXPECT_EQ(0, memcmp(item->getData(), valueData.c_str(),
                         item->getNBytes()));
}

TEST_P(ItemPruneTest, testPruneSystemXattrs) {
    item->removeSystemXattrs();

    auto datatype = item->getDataType();
    EXPECT_TRUE(cb::mcbp::datatype::is_json(datatype));
    EXPECT_TRUE(cb::mcbp::datatype::is_xattr(datatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_snappy(datatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_raw(datatype));

    // Data should include the value and user xattrs
    auto expectedData = createXattrValue(valueData, false /* withSystemKey */);
    EXPECT_EQ(expectedData.size(), item->getNBytes());
    EXPECT_TRUE(expectedData == item->getValueView());
}

TEST_P(ItemPruneTest, testPruneSystemXattrsAndDatatype) {
    // Create item with value and system xattrs - no user xattrs
    cb::xattr::Blob blob;
    blob.set("_sync", R"({"cas":"0xdeadbeefcafefeed"})");
    std::string data = std::string(blob.finalize()) + valueData;
    protocol_binary_datatype_t datatype =
            (PROTOCOL_BINARY_DATATYPE_JSON | PROTOCOL_BINARY_DATATYPE_XATTR);
    item = make_STRCPtr<Item>(
            makeStoredDocKey("key"), 0, 0, data.data(), data.size(), datatype);
    maybeCompress();

    item->removeSystemXattrs();
    auto newDatatype = item->getDataType();
    EXPECT_TRUE(cb::mcbp::datatype::is_json(newDatatype));
    // No more xattrs, so type should be removed too
    EXPECT_FALSE(cb::mcbp::datatype::is_xattr(newDatatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_snappy(newDatatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_raw(newDatatype));

    // Data should include just the value
    EXPECT_EQ(valueData.size(), item->getNBytes());
    EXPECT_TRUE(valueData == item->getValueView());
}

/// removeSystemXattrs() on a value without system xattrs: nothing is pruned,
/// so the xattr Blob still refers to the old value when setData() replaces
/// it (the Blob must not be used after that).
TEST_P(ItemPruneTest, testPruneSystemXattrsNoSystemXattrs) {
    auto data = createXattrValue(valueData, false /* withSystemKey */);
    protocol_binary_datatype_t datatype =
            (PROTOCOL_BINARY_DATATYPE_JSON | PROTOCOL_BINARY_DATATYPE_XATTR);
    item = make_STRCPtr<Item>(
            makeStoredDocKey("key"), 0, 0, data.data(), data.size(), datatype);
    maybeCompress();

    item->removeSystemXattrs();
    auto newDatatype = item->getDataType();
    EXPECT_TRUE(cb::mcbp::datatype::is_json(newDatatype));
    // The user xattrs remain
    EXPECT_TRUE(cb::mcbp::datatype::is_xattr(newDatatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_snappy(newDatatype));
    EXPECT_TRUE(data == item->getValueView());
}

TEST_P(ItemPruneTest, testPruneValue) {
    item->removeBodyAndOrXattrs(
            IncludeValue::No, IncludeXattrs::Yes, IncludeDeletedUserXattrs::No);

    auto datatype = item->getDataType();
    EXPECT_FALSE(cb::mcbp::datatype::is_json(datatype));
    EXPECT_TRUE(cb::mcbp::datatype::is_xattr(datatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_snappy(datatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_raw(datatype));

    // data should include the xattrs but not the value
    auto data = createXattrValue("");
    EXPECT_EQ(data.size(), item->getNBytes());
    EXPECT_EQ(0, memcmp(item->getData(), data.data(), item->getNBytes()));
}

/**
 * With compressed input this verifies the fix for CBSE-23696: the value is inflated to
 * remove the body, so the Snappy bit must not be restored along with the
 * underlying datatype.
 */
TEST_P(ItemPruneTest, testPruneValueUnderlyingDatatype) {
    item->removeBodyAndOrXattrs(IncludeValue::NoWithUnderlyingDatatype,
                                IncludeXattrs::Yes,
                                IncludeDeletedUserXattrs::No);

    auto datatype = item->getDataType();
    EXPECT_TRUE(cb::mcbp::datatype::is_json(datatype))
            << "Datatype should be preserved with NoWithUnderlyingDatatype";
    EXPECT_TRUE(cb::mcbp::datatype::is_xattr(datatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_snappy(datatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_raw(datatype));

    // data should include the xattrs but not the value
    auto data = createXattrValue("");
    EXPECT_EQ(data.size(), item->getNBytes());
    EXPECT_EQ(0, memcmp(item->getData(), data.data(), item->getNBytes()));
}

TEST_P(ItemPruneTest, testPruneValueAndXattrs) {
    item->removeBodyAndOrXattrs(
            IncludeValue::No, IncludeXattrs::No, IncludeDeletedUserXattrs::No);

    auto datatype = item->getDataType();
    EXPECT_FALSE(cb::mcbp::datatype::is_json(datatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_xattr(datatype));
    EXPECT_FALSE(cb::mcbp::datatype::is_snappy(datatype));
    EXPECT_TRUE(cb::mcbp::datatype::is_raw(datatype));

    // should not have value or xattrs
    EXPECT_EQ(0, item->getNBytes());
}

TEST_P(ItemPruneTest, testPruneValueAndXattrsUnderlyingDatatype) {
    item->removeBodyAndOrXattrs(IncludeValue::NoWithUnderlyingDatatype,
                                IncludeXattrs::No,
                                IncludeDeletedUserXattrs::No);

    auto datatype = item->getDataType();
    EXPECT_TRUE(cb::mcbp::datatype::is_json(datatype))
            << "Datatype should be preserved with NoWithUnderlyingDatatype";
    EXPECT_TRUE(cb::mcbp::datatype::is_xattr(datatype))
            << "Datatype should be preserved with NoWithUnderlyingDatatype";
    EXPECT_FALSE(cb::mcbp::datatype::is_snappy(datatype));

    // should not have value or xattrs
    EXPECT_EQ(0, item->getNBytes());
}

TEST_P(ItemPruneTest, testPruneValueWithNoXattrs) {
    auto datatype = PROTOCOL_BINARY_DATATYPE_JSON;

    item = make_STRCPtr<Item>(makeStoredDocKey("key"),
                              0,
                              0,
                              valueData.data(),
                              valueData.size(),
                              datatype);
    maybeCompress();

    item->removeBodyAndOrXattrs(
            IncludeValue::No, IncludeXattrs::Yes, IncludeDeletedUserXattrs::No);

    auto dtype = item->getDataType();
    EXPECT_FALSE(cb::mcbp::datatype::is_json(dtype));
    EXPECT_FALSE(cb::mcbp::datatype::is_xattr(dtype));
    EXPECT_FALSE(cb::mcbp::datatype::is_snappy(dtype));
    EXPECT_TRUE(cb::mcbp::datatype::is_raw(dtype));

    // should not have value
    EXPECT_EQ(0, item->getNBytes());
}

TEST_P(ItemPruneTest, testPruneValueWithNoXattrsUnderlyingDatatype) {
    auto datatype = PROTOCOL_BINARY_DATATYPE_JSON;

    item = make_STRCPtr<Item>(makeStoredDocKey("key"),
                              0,
                              0,
                              valueData.data(),
                              valueData.size(),
                              datatype);
    maybeCompress();

    item->removeBodyAndOrXattrs(IncludeValue::NoWithUnderlyingDatatype,
                                IncludeXattrs::Yes,
                                IncludeDeletedUserXattrs::No);

    auto dtype = item->getDataType();
    EXPECT_TRUE(cb::mcbp::datatype::is_json(dtype))
            << "Datatype should be preserved with NoWithUnderlyingDatatype";
    EXPECT_FALSE(cb::mcbp::datatype::is_xattr(dtype));
    EXPECT_FALSE(cb::mcbp::datatype::is_snappy(dtype));

    // should not have value
    EXPECT_EQ(0, item->getNBytes());
}

TEST_P(ItemPruneTest, getValueViewWithoutXattrs) {
    if (!isCompressed()) {
        EXPECT_EQ(valueData, item->getValueViewWithoutXattrs());
        ASSERT_TRUE(item->compressValue());
    }
    // cannot get a xattr view on a compressed value
    EXPECT_THROW(item->getValueViewWithoutXattrs(), std::logic_error);
}

TEST_F(ItemTest, hash_and_unordered_set) {
    const std::string value = "value";
    Item item(makeStoredDocKey("key"), 0, 0, value.data(), value.size());
    const auto itemHash = std::hash<Item>{}(item);
    // Regenerates the same hash from the same item.
    EXPECT_EQ(std::hash<Item>{}(item), itemHash);

    Item item2 = item;
    auto item2Hash = std::hash<Item>{}(item2);
    EXPECT_EQ(std::hash<Item>{}(item2), itemHash);
    // Change the cas generates a new hash
    item2.setCas(42);
    EXPECT_NE(item2Hash, std::hash<Item>{}(item2));

    // Change the bySeqno generates a new hash
    item2Hash = std::hash<Item>{}(item2);
    item2.setBySeqno(item2.getBySeqno() + 1);
    EXPECT_NE(item2Hash, std::hash<Item>{}(item2));

    // Change the vbucketId generates a new hash
    item2Hash = std::hash<Item>{}(item2);
    item2.setVBucketId(++item2.getVBucketId());
    EXPECT_NE(item2Hash, std::hash<Item>{}(item2));

    // Can create an unordered_set of Item and uniquely store our two objects.
    std::unordered_set<Item> items;
    items.insert(item);
    items.insert(item2);
    EXPECT_EQ(items.size(), 2);
}

INSTANTIATE_TEST_SUITE_P(Compression,
                         ItemPruneTest,
                         ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& testInfo) {
                             return testInfo.param ? "Snappy" : "Uncompressed";
                         });
