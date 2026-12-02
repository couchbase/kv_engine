/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *     Copyright 2017-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */

#include "dcp/backfill_disk.h"
#include "active_stream.h"
#include "bucket_logger.h"
#include "collections/vbucket_manifest_handles.h"
#include "ep_engine.h"
#include "kv_bucket.h"
#include "kvstore/kvstore.h"
#include "vbucket.h"
#include <fmt/ostream.h>

CacheCallback::CacheCallback(KVBucket& bucket,
                             std::shared_ptr<ActiveStream> s,
                             std::chrono::milliseconds backfillMaxDuration)
    : bucket(bucket), streamPtr(s), backfillMaxDuration(backfillMaxDuration) {
    if (s == nullptr) {
        throw std::invalid_argument("CacheCallback(): stream is NULL");
    }
}

// Do a get and restrict the collections lock scope to just these checks.
GetValue CacheCallback::get(VBucket& vb,
                            CacheLookup& lookup,
                            ActiveStream& stream) {
    // getInternal may generate expired items, thus we need a lock on the
    // vbucket state to prevent inconsistencies between replicas and actives.
    // getInternal will also update the collection high-seqno, so get a handle
    // on the collection manifest.
    std::shared_lock rlh(vb.getStateLock());
    auto cHandle = vb.lockCollections(lookup.getKey().getDocKey());
    if (!cHandle.valid()) {
        return {};
    }
    return vb.getInternal(rlh,
                          nullptr,
                          bucket.getEPEngine(),
                          /*options*/ NONE,
                          stream.isKeyOnly() ? VBucket::GetKeyOnly::Yes
                                             : VBucket::GetKeyOnly::No,
                          cHandle);
}

void CacheCallback::callback(CacheLookup& lookup) {
    // SystemEvents aren't stored in the HashTable, the KVStore scans don't
    // look them up in the cache.
    Expects(!lookup.getKey().getDocKey().isInSystemEventCollection());

    auto stream_ = streamPtr.lock();
    if (!stream_) {
        setStatus(cb::engine_errc::stream_not_found);
        return;
    }

    VBucketPtr vb = bucket.getVBucket(lookup.getVBucketId());
    if (!vb) {
        setStatus(cb::engine_errc::not_my_vbucket);
        return;
    }

    // If diskKey is in Prepared namespace then the in-memory StoredValue isn't
    // sufficient - as it doesn't contain the durability requirements (level).
    // Must get from disk.
    if (lookup.getKey().isPrepared()) {
        setStatus(cb::engine_errc::success);
        return;
    }

    // Check if the stream will allow the key, this is here to avoid reading
    // the value when dropping keys
    if (!stream_->collectionAllowed(lookup.getKey().getDocKey())) {
        stream_->backfillFilteredItem(lookup.getBySeqno());
        setStatus(cb::engine_errc::key_already_exists);
        return;
    }

    // A KeyOnly stream doesn't need the value, so don't look in the cache.
    // Defer to DiskCallback: returning success makes the scan build the item
    // from the stored metadata (revSeqno, cas, flags, expiry, deleted...) and
    // DiskCallback pushes it to the stream with no value. The KVStore scans
    // skip reading the value for ValueFilter::KEYS_ONLY.
    if (stream_->isKeyOnly()) {
        setStatus(cb::engine_errc::success);
        return;
    }

    auto gv = get(*vb, lookup, *stream_);
    // If we could not retrieve the value or the Item seqNo does not match,
    // return success so the stream continues onto backfilling from the
    // storage.
    if (gv.getStatus() != cb::engine_errc::success ||
        gv.item->getBySeqno() != lookup.getBySeqno()) {
        setStatus(cb::engine_errc::success);
        return;
    }
    auto item = std::move(gv.item);

    // Perform the backfill and set status to key_already_exists if successful.
    // Otherwise pause stream backfill as op failed - not enough free memory
    if (stream_->backfillReceived(std::move(item), BACKFILL_FROM_MEMORY)) {
        setStatus(cb::engine_errc::key_already_exists);
    } else {
        yield();
        return;
    }

    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
            cb::time::steady_clock::now() - backfillStartTime);
    if (duration >= getBackfillMaxDuration()) {
        yield();
    }
}

void CacheCallback::setBackfillStartTime() {
    backfillStartTime = cb::time::steady_clock::now();
}

DiskCallback::DiskCallback(std::shared_ptr<ActiveStream> s) : streamPtr(s) {
    if (s == nullptr) {
        throw std::invalid_argument("DiskCallback(): stream is NULL");
    }
}

void DiskCallback::callback(GetValue& val) {
    auto stream_ = streamPtr.lock();
    if (!stream_) {
        setStatus(cb::engine_errc::stream_not_found);
        return;
    }

    if (!val.item) {
        throw std::invalid_argument("DiskCallback::callback: val is NULL");
    }

    if (skipItem(*val.item)) {
        setStatus(cb::engine_errc::success);
        return;
    }

    // MB-26705: Make the backfilled item cold so ideally the consumer would
    // evict this before any cached item if they get into memory pressure.
    val.item->setFreqCounterValue(0);

    // A KeyOnly scan returns the document's datatype without the value, but
    // the datatype sent to a KeyOnly stream describes the (empty) payload.
    // SystemEvents are read with their value, so keep their datatype.
    if (stream_->isKeyOnly() && !val.item->getValue()) {
        val.item->setDataType(PROTOCOL_BINARY_RAW_BYTES);
    }

    if (!stream_->backfillReceived(std::move(val.item), BACKFILL_FROM_DISK)) {
        yield(); // Pause the backfill
    } else {
        setStatus(cb::engine_errc::success);
    }
}

bool BySeqnoDiskCallback::skipItem(const Item& item) const {
    switch (item.getCommitted()) {
    case CommittedState::CommittedViaMutation:
    case CommittedState::CommittedViaPrepare:
    case CommittedState::PrepareAborted:
        break;
    case CommittedState::Pending:
    case CommittedState::PreparedMaybeVisible:
    case CommittedState::PrepareCommitted:
        if (item.getBySeqno() <= int64_t(persistedCompletedSeqno)) {
            return true;
        }
    }
    return false;
}
