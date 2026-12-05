/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2017-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */

#pragma once

#include "collections/collections_types.h"
#include "dcp/backfill.h"
#include "ep_types.h"
#include "kv_bucket_iface.h"
#include "locked_vbucket_ptr.h"
#include "stored-value.h"
#include "utility.h"
#include "vbucket_fwd.h"
#include "vbucket_types.h"
#include "vbucketmap.h"
#include <executor/task_type.h>
#include <memcached/cookie_iface.h>
#include <memcached/storeddockey.h>
#include <platform/cb_time.h>
#include <utilities/testing_hook.h>

#include <folly/Expected.h>
#include <cstdlib>
#include <mutex>
#include <variant>

class CheckpointDestroyerTask;
class CheckpointMemRecoveryTask;
class DefragmenterTask;
class BucketQuotaChangeTask;
class ItemCompressorTask;
class DurabilityCompletionTask;
class EPStats;
class ExpiredItemPager;
class InitialMFUTask;
class MonitorTask;
class NotifiableTask;
class SeqnoPersistenceNotifyTask;
class VBucketCountVisitor;
class DatatypeStatVisitor;
namespace Collections {
struct CollectionEntry;
class Manager;
}

/**
 * Used to inform whether the operation is a mutation and hence should be
 * refused if takeover is backed up.
 */
enum class IsMutationOp { No, Yes };

const uint16_t EP_PRIMARY_SHARD = 0;
class KVShard;

/**
 * Return type for methods returning a value or an engine_errc.
 */
template <typename T>
using KVBucketResult = folly::Expected<T, cb::engine_errc>;

/**
 * KVBucket is the base class for concrete Key/Value bucket implementations
 * which use the concept of VBuckets to support replication, persistence and
 * failover.
 *
 */
class KVBucket : public KVBucketIface {
public:
    explicit KVBucket(EventuallyPersistentEngine& theEngine);
    virtual ~KVBucket();

    KVBucket(const KVBucket&) = delete;
    const KVBucket& operator=(const KVBucket&) = delete;

    bool initialize() override;

    void deinitialize() override;

    /**
     * Release (intentionally leak) the contents of the HashTable of every
     * vbucket, see HashTable::releaseForProcessExit. For use only when the
     * process is exiting.
     */
    void releaseHashTablesForProcessExit();

    cb::engine_errc set(Item& item,
                        CookieIface* cookie,
                        const std::optional<uint64_t>& requiredVbucketUuid = {},
                        cb::StoreIfPredicate predicate = {}) override;

    cb::engine_errc add(
            Item& item,
            CookieIface* cookie,
            const std::optional<uint64_t>& requiredVbucketUuid = {}) override;

    cb::engine_errc replace(
            Item& item,
            CookieIface* cookie,
            const std::optional<uint64_t>& requiredVbucketUuid = {},
            cb::StoreIfPredicate predicate = {}) override;

    GetValue get(const DocKeyView& key,
                 Vbid vbucket,
                 CookieIface* cookie,
                 get_options_t options) override;

    GetValue getReplica(const DocKeyView& key,
                        Vbid vbucket,
                        CookieIface* cookie,
                        get_options_t options) override;

    cb::engine_errc getMetaData(const DocKeyView& key,
                                Vbid vbucket,
                                CookieIface* cookie,
                                ItemMetaData& metadata,
                                uint32_t& deleted,
                                uint8_t& datatype) override;

    cb::engine_errc setWithMeta(
            Item& item,
            uint64_t cas,
            uint64_t* seqno,
            CookieIface* cookie,
            PermittedVBStates permittedVBStates,
            CheckConflicts checkConflicts,
            bool allowExisting,
            GenerateBySeqno genBySeqno = GenerateBySeqno::Yes,
            GenerateCas genCas = GenerateCas::No,
            EnforceMemCheck enforceMemCheck = EnforceMemCheck::Yes,
            uint64_t* vbucket_uuid = nullptr,
            const std::optional<uint64_t>& requiredVbucketUuid = {}) override;

    cb::engine_errc prepare(Item& item,
                            CookieIface* cookie,
                            EnforceMemCheck enforceMemCheck) override;

    GetValue getAndUpdateTtl(const DocKeyView& key,
                             Vbid vbucket,
                             CookieIface* cookie,
                             uint32_t exptime) override;

    cb::engine_errc deleteItem(
            const DocKeyView& key,
            uint64_t& cas,
            Vbid vbucket,
            CookieIface* cookie,
            std::optional<cb::durability::Requirements> durability,
            const std::optional<uint64_t>& requiredVbucketUuid,
            ItemMetaData* itemMeta,
            mutation_descr_t& mutInfo) override;

    cb::engine_errc deleteWithMeta(
            const DocKeyView& key,
            uint64_t& cas,
            uint64_t* seqno,
            Vbid vbucket,
            CookieIface* cookie,
            PermittedVBStates permittedVBStates,
            CheckConflicts checkConflicts,
            const ItemMetaData& itemMeta,
            GenerateBySeqno genBySeqno,
            GenerateCas generateCas,
            uint64_t bySeqno,
            DeleteSource deleteSource,
            EnforceMemCheck enforceMemCheck,
            uint64_t* vbucket_uuid = nullptr,
            const std::optional<uint64_t>& requiredVbucketUuid = {}) override;

    void reset() override;

    bool pauseFlusher() override;
    bool resumeFlusher() override;
    void wakeUpFlusher() override;

    void persistShutdownContext() override;

    void getAggregatedVBucketStats(
            const BucketStatCollector& collector,
            cb::prometheus::MetricGroup metricGroup) override;

    /**
     * Helper to default to collecting all stats, while avoiding default args
     * on a virtual method.
     */
    void getAggregatedVBucketStats(const BucketStatCollector& collector) {
        getAggregatedVBucketStats(collector, cb::prometheus::MetricGroup::All);
    }

    void completeBGFetchMulti(
            Vbid vbId,
            std::vector<bgfetched_item_t>& fetchedItems,
            cb::time::steady_clock::time_point start) override;

    /**
     * Returns the number of vbuckets in a given state.
     * @param state  the vbucket state to compare against
     * @return  the number of vbuckets in the requested state
     */
    uint16_t getNumOfVBucketsInState(vbucket_state_t state) const;

    /**
     * Calculate the amount of memory available per vbucket for a cache
     * transfer. Uses future vbucket counts from cluster configuration when
     * available, falling back to using current active VB count.
     *
     * A value is cached in KVBucket and recalculated only when the cluster
     * configuration map changes to try ensure all callers use the same value
     * during a rebalance.
     *
     * @param freeMem The total free memory available
     * @param cookie Cookie to get future vbucket counts from (required)
     * @return The memory available per vbucket (freeMem / (activeCount + 1))
     */
    size_t calculateCacheTransferMemory(size_t freeMem,
                                        const CookieIface* cookie);

    /**
     * Returns a vector containing the vbuckets from the vbMap that are in
     * the given state.
     * @param state  the state used to filter which vbuckets to return
     * @return  vector of vbuckets that are in the given state.
     */
    std::vector<Vbid> getVBucketsInState(vbucket_state_t state) const {
        return vbMap.getBucketsInState(state);
    }

    VBucketPtr getVBucket(Vbid vbid) override {
        return vbMap.getBucket(vbid);
    }

    /**
     * Return a pointer to the given VBucket, acquiring the appropriate VB
     * mutex lock at the same time.
     * @param vbid VBucket ID to get.
     * @return A RAII-style handle which owns the correct VBucket mutex,
     *         alongside a shared pointer to the requested VBucket.
     */
    LockedVBucketPtr getLockedVBucket(Vbid vbid) {
        // While the Bucket is paused, no Locked VBuckets can be acquired.
        while (paused.load()) {
            std::this_thread::yield();
        }
        std::unique_lock<std::mutex> lock(vb_mutexes[vbid.get()]);
        return {vbMap.getBucket(vbid), std::move(lock)};
    }

    /**
     * Attempt to return a pointer to the given VBucket and the VBucket's mutex,
     * if the mutex isn't already acquired.
     * @param vbid VBucket ID to get.
     * @return If the mutex was available then a pointer to the VBucket and
     *         a lock on the mutex. If the mutex was already locked then returns
     *         nullptr and a lock object which owns_lock() returns false.
     *
     * For correct usage, clients should call owns_lock() to check if they
     * successfully acquired a locked VBucket.
     */
    LockedVBucketPtr getLockedVBucket(Vbid vbid, std::try_to_lock_t) {
        // While the Bucket is paused, no Locked VBuckets can be acquired.
        if (paused.load()) {
            return {};
        }
        std::unique_lock<std::mutex> lock(vb_mutexes[vbid.get()],
                                          std::try_to_lock);
        if (!lock) {
            return {{}, std::move(lock)};
        }
        return {vbMap.getBucket(vbid), std::move(lock)};
    }

    size_t getMemFootPrint();

    std::pair<uint64_t, bool> getLastPersistedCheckpointId(Vbid vb) override {
        // No persistence at the KVBucket class level.
        return {0, false};
    }

    uint64_t getLastPersistedSeqno(Vbid vb) override;

    /**
     * Release all cookies blocked on pending requests (e.g. SyncWrites,
     * requests waiting for warmup to complete).
     *
     * This method is called during bucket shutdown to make sure that
     * all of the cookies blocked waiting on a request to complete are released
     * so that we can continue bucket deletion.
     * For example, as part of bucket deletion one of the first things we do is
     * to tear down the DCP streams so that SyncWrites will never be notified
     * and would be stuck waiting for a timeout if we don't explicitly release
     * them.
     */
    virtual void releaseBlockedCookies();

    /**
     * release the cookie if it is blocked on a pending request as the cookie's
     * connection is disconnecting
     *
     * @param cookie the cookie of the disconnecting connection
     */
    virtual void releaseBlockedCookie(CookieIface& cookie) {
    }

    /**
     * Implementation dependent handler of initiate_shutdown
     */
    virtual void initiateShutdown();

    /**
     * Mounts a vbucket from a fusion snapshot using the given paths.
     *
     * @return Vector of DEK ids for the vbucket.
     */
    virtual KVBucketResult<std::vector<std::string>> mountVBucket(
            CookieIface& cookie,
            Vbid vbid,
            VBucketSnapshotSource source,
            const std::vector<std::string>& paths) {
        return folly::Unexpected(cb::engine_errc::not_supported);
    }

    /**
     * Unmounts a vbucket that was previously mounted.
     */
    virtual cb::engine_errc unmountVBucket(Vbid vbid) {
        return cb::engine_errc::not_supported;
    }

    /**
     * Sets the vbucket or creates a vbucket with the desired state
     *
     * @param vbid vbucket id
     * @param state desired state of the vbucket
     * @param meta optional meta information to apply alongside the state
     * @param transfer indicates that the vbucket is transferred to the active
     *                 post a failover and/or rebalance
     * @param cookie under certain conditions we may use ewouldblock
     *
     * @return status of the operation
     */
    cb::engine_errc setVBucketState(Vbid vbid,
                                    vbucket_state_t state,
                                    const nlohmann::json* meta = {},
                                    TransferVB transfer = TransferVB::No,
                                    CookieIface* cookie = nullptr);

    /**
     * Sets the vbucket to the desired state
     *
     * @param vb shared_ptr to the vbucket to set the state on
     * @param to desired state for the vbucket
     * @param deleteVB indicates that the vbucket is being deleted
     * @param meta optional meta information to apply alongside the state
     * @param transfer indicates that the vbucket is transferred to the active
     *                 post a failover and/or rebalance
     * @param notifyDcp indicates whether we must consider closing DCP streams
     *                  associated with the vbucket
     * @param vbset std::lock_guard<std::mutex> acquiring the 'vbsetMutex' lock
     *              in the EventuallyPersistentStore class
     * @param vbStateLock WriterLockHolder of 'stateLock' in the vbucket class
     */
    void setVBucketState_UNLOCKED(
            VBucketPtr& vb,
            vbucket_state_t to,
            bool deleteVB,
            const nlohmann::json* meta,
            TransferVB transfer,
            bool notifyDcp,
            std::unique_lock<std::mutex>& vbset,
            std::unique_lock<folly::SharedMutex>& vbStateLock);

    /**
     * Creates the vbucket in the desired state
     *
     * @param vbid vbucket id
     * @param state desired state of the vbucket
     * @param meta optional meta information to apply alongside the state
     * @param vbset std::lock_guard<std::mutex> acquiring the 'vbsetMutex' lock
     * in the EventuallyPersistentStore class
     *
     * @return status of the operation
     */
    cb::engine_errc createVBucket_UNLOCKED(Vbid vbid,
                                           vbucket_state_t state,
                                           const nlohmann::json* meta,
                                           std::unique_lock<std::mutex>& vbset);
    /**
     * Returns the 'vbsetMutex'
     */
    std::mutex& getVbSetMutexLock() {
        return vbsetMutex;
    }

    /**
     * Takes a read lock on all vbucket states.
     * Must always be called after locking vbsetMutex.
     */
    VBucketStateLockMap<std::shared_lock<folly::SharedMutex>>
    lockAllVBucketStates();

    cb::engine_errc deleteVBucket(Vbid vbid, CookieIface* c = nullptr) override;

    cb::engine_errc checkForDBExistence(Vbid db_file_id) override;

    bool resetVBucket(Vbid vbid) override;

    size_t getMinimumHashTableSize() const {
        return minimumHashTableSize;
    }

    void setMinimumHashTableSize(size_t size) {
        minimumHashTableSize = size;
    }

    void setHtTempItemsAllowedPercent(size_t percent) {
        htTempItemsAllowedPercent = percent;
    }

    size_t getHtTempItemsAllowedPercent() const {
        return htTempItemsAllowedPercent;
    }

    void visit(VBucketVisitor &visitor) override;

    /**
     * Visit all vbuckets for each visitor in the argument list.
     * The order in which the visitors are called is unspecified.
     */
    template <typename... Visitors>
    void visitAll(Visitors&... visitors) {
        auto visit = [this](Vbid vbid, auto& visitor) {
            if (visitor.getVBucketFilter()(vbid)) {
                VBucketPtr vb = vbMap.getBucket(vbid);
                if (vb) {
                    visitor.visitBucket(*vb);
                }
            }
        };

        for (auto vbid : vbMap.getBuckets()) {
            // Call the visit() lambda for each visitor
            (visit(vbid, visitors), ...);
        }
    }

    size_t visitAsync(std::unique_ptr<InterruptableVBucketVisitor> visitor,
                      const char* lbl,
                      TaskId id,
                      std::chrono::microseconds maxExpectedDuration) override;

    Position pauseResumeVisit(PauseResumeVBVisitor& visitor,
                              Position& start_pos,
                              VBucketFilter* filter = nullptr) override;

    /**
     * Visit vbuckets in the order specified,
     * allowing the visitor to indicate a pause.
     *
     * @param visitor object with a <code>virtual bool visit(VBucket& vb)</code>
     *                method which returns true if the vb has been processed
     *                and false if iteration should be paused
     * @param currentPosition the vbsToVisit index at which iteration should
     *                        proceed
     * @param vbsToVisit span of vbids to visit in order
     * @return the next position to visit
     *         (the vbsToVisit index at which the visitor indicated a pause)
     *         or <code>vbsToVisit.size()</code> at completion
     */
    [[nodiscard]] size_t pauseResumeVisit(PauseResumeVBVisitor& visitor,
                                          size_t currentPosition,
                                          gsl::span<Vbid> vbsToVisit);

    Position startPosition() const override;

    Position endPosition() const override;

    Warmup* getPrimaryWarmup() const override;

    Warmup* getSecondaryWarmup() const override;

    cb::engine_errc getKeyStats(const DocKeyView& key,
                                Vbid vbucket,
                                CookieIface& cookie,
                                key_stats& kstats,
                                WantsDeleted wantsDeleted) override;

    std::string validateKey(const DocKeyView& key,
                            Vbid vbucket,
                            Item& diskItem) override;

    GetValue getLocked(const DocKeyView& key,
                       Vbid vbucket,
                       std::chrono::seconds lockTimeout,
                       CookieIface* cookie) override;

    cb::engine_errc unlockKey(const DocKeyView& key,
                              Vbid vbucket,
                              uint64_t cas,
                              rel_time_t currentTime,
                              CookieIface* cookie) override;

    KVStoreIface* getRWUnderlying(Vbid vbId) override {
        return vbMap.getShardByVbId(vbId)->getRWUnderlying();
    }

    KVStoreIface* getRWUnderlyingByShard(size_t shardId) override {
        return vbMap.shards[shardId]->getRWUnderlying();
    }

    const KVStoreIface* getROUnderlyingByShard(size_t shardId) const override {
        return vbMap.shards[shardId]->getROUnderlying();
    }

    const KVStoreIface* getROUnderlying(Vbid vbId) const override {
        return vbMap.getShardByVbId(vbId)->getROUnderlying();
    }

    std::unique_ptr<KVStoreIface> takeRW(size_t shardId) override;

    void setRW(size_t shardId, std::unique_ptr<KVStoreIface> rw) override;

    cb::engine_errc evictKey(const DocKeyView& key,
                             Vbid vbucket,
                             const char** msg) override;

    /**
     * Run the server-api pre-expiry hook against the Item - the function
     * may (if the pre-expiry hook dictates) mutate the Item value so that
     * xattrs and the value are removed. The method doesn't care for the Item
     * state (i.e. isDeleted) and the callers should be passing expired/deleted
     * items only.
     *
     * @param vb The vbucket it belongs to
     * @param it A reference to the Item to run the hook against and possibly
     *        mutate.
     */
    void runPreExpiryHook(VBucket& vb, Item& it);

    void processExpiredItem(Item& it,
                            time_t startTime,
                            ExpireBy source) override;

    /**
     * Get the value for the Item
     * If the value is already deleted no update occurs
     * If a value can be retrieved then it is updated via setValue
     * @param it reference to an Item which maybe updated
     */
    void getValue(Item& it);

    const StorageProperties getStorageProperties() const override;

    const VBucketMap& getVBuckets() const override {
        return vbMap;
    }

    EventuallyPersistentEngine& getEPEngine() override {
        return engine;
    }

    const EventuallyPersistentEngine& getEPEngine() const override {
        return engine;
    }

    // Retrieve Configuration from engine
    const Configuration& getConfiguration() const;
    Configuration& getConfiguration();

    size_t getExpiryPagerSleeptime() override;

    size_t getTransactionTimePerItem() override {
        return lastTransTimePerItem.load();
    }

    double getBackfillMemoryThreshold() const override {
        return backfillMemoryThreshold;
    }

    void setBackfillMemoryThreshold(double threshold) override;

    void setExpiryPagerSleeptime(size_t val) override;
    void setExpiryPagerTasktime(ssize_t val) override;
    void enableExpiryPager() override;
    void disableExpiryPager() override;

    /// Wake up the expiry pager (if enabled), scheduling it for immediate run.
    void wakeUpExpiryPager();

    // Wake up pager by calling EPNotifiable::wakeUp() which sets
    // manuallyNotified flag.
    void wakeUpStrictItemPager();

    /// Wake up the item pager (if enabled), scheduling it for immediate run.
    /// Currently this is used only during testing.
    void wakeItemPager();
    void enableItemPager();
    void disableItemPager();

    /// Wake up the ItemFreqDecayer Task, scheduling it for immediate run.
    void wakeItemFreqDecayerTask();

    /**
     * Item frequency counter was saturated
     */
    void itemFrequencyCounterSaturated();

    void enableAccessScannerTask() override;
    void disableAccessScannerTask() override;
    void setAccessScannerSleeptime(size_t val, bool useStartTime) override;
    void resetAccessScannerStartTime() override;

    void resetAccessScannerTasktime() override;

    void enableItemCompressor();

    void setAllBloomFilters(bool to) override;

    float getBfiltersResidencyThreshold() override {
        return bfilterResidencyThreshold;
    }

    void setBfiltersResidencyThreshold(float to) override {
        bfilterResidencyThreshold = to;
    }

    bool isMetaDataResident(VBucketPtr& vb, const DocKeyView& key) override;

    void logQTime(const GlobalTask& taskType,
                  std::string_view threadName,
                  cb::time::steady_clock::duration enqTime) override;

    void logRunTime(const GlobalTask& taskType,
                    std::string_view threadName,
                    cb::time::steady_clock::duration runTime) override;

    bool isMemUsageAboveBackfillThreshold() override;

    /**
     * @return The current pageable memory usage of the Bucket. This is the
     * amount of bytes which could _potentially_ be paged out (made available)
     * by the ItemPager.
     * Note: This *isn't* necessarily the same as mem_used - for example an
     * Ephemeral bucket can only page out (auto-delete) non-replica items so
     * this is a measure of active memory there.
     */
    virtual size_t getPageableMemCurrent() const = 0;

    /**
     * @return The pageable memory high watermark of the Bucket. this is the
     * threshold of pageable memory that the ItemPager will be run to attempt
     * to reduce memory usage.
     */
    virtual size_t getPageableMemHighWatermark() const = 0;

    /**
     * @return The pageable memory low watermark of the Bucket. this is the
     * amount of bytes the ItemPager will attempt to reduce pagable memory
     * usage to when it has exceeded the pageable high watermark.
     */
    virtual size_t getPageableMemLowWatermark() const = 0;

    virtual bool canPageItems(size_t limit) = 0;

    /**
     * Called from PagingVisitor to declare how many bytes have been "paged out"
     * and determine if paging should continue.
     * @param bytes The number of bytes that have been "paged out".
     * @return true if paging should continue, false if paging should pause.
     */
    virtual bool shouldContinuePaging(size_t bytes) = 0;
    virtual bool shouldContinuePaging() const = 0;
    virtual void addStats(const BucketStatCollector& collector) = 0;

    /**
     * Check the status of memory used and maybe begin to free memory if
     * required.
     */
    void checkAndMaybeFreeMemory();

    void addKVStoreStats(const AddStatFn& add_stat,
                         CookieIface& cookie) override;

    void addKVStoreTimingStats(const AddStatFn& add_stat,
                               CookieIface& cookie) override;

    GetStatsMap getKVStoreStats(
            gsl::span<const std::string_view> keys) override;

    bool getKVStoreStat(std::string_view name, size_t& value) override;

    void resetUnderlyingStats() override;
    const KVStoreIface* getOneROUnderlying() const override;
    KVStoreIface* getOneRWUnderlying() override;

    EvictionPolicy getItemEvictionPolicy() const override {
        return eviction_policy;
    }

    bool isValueEviction() const {
        return eviction_policy == EvictionPolicy::Value;
    }

    bool isFullEviction() const {
        return eviction_policy == EvictionPolicy::Full;
    }

    /**
     * Check if this bucket supports eviction from replica vbuckets.
     */
    virtual bool canEvictFromReplicas() = 0;

    /**
     * Check if the pagers should remove clean, non-temp deleted items from
     * the HashTable when visited.
     */
    virtual bool canEvictCleanDeletedItems() const = 0;

    TaskStatus rollback(Vbid vbid, uint64_t rollbackSeqno) override;

    void attemptToFreeMemory() override;

    void wakeUpCheckpointMemRecoveryTask() override;

    /**
     * Wake up the requested number of checkpoint removers and get notified
     * when they complete.
     * @param waiter The waiter to notify when the checkpoint removers complete.
     * @param count The number of checkpoint removers to wake up. If there are
     * fewer checkpoint removers than requested, the waiter will be notified
     * immediately. If there are more checkpoint removers than requested, only
     * the requested number will be woken up.
     */
    void wakeUpChkRemoversAndGetNotified(
            const std::shared_ptr<cb::Waiter>& waiter, size_t count) override;

    void runWorkloadMonitor() override;

    void runDefragmenterTask() override;

    /**
     * Wake the defragmenter tasks so they run promptly, rather than waiting
     * out their current sleep. Used by the MonitorTask to enter fragmentation
     * RECOVERY at once.
     */
    void wakeUpDefragmenter();

    /**
     * Gets the longest sleep of the defragmenter tasks during their last run.
     */
    std::chrono::milliseconds getDefragmenterTaskSleepTime() const;

    void runItemFreqDecayerTask() override;

    bool runAccessScannerTask() override;

    void runVbStatePersistTask(Vbid vbid) override;

    void setCompactionMaxConcurrency(float to) override {
        compactionMaxConcurrency = to;
    }

    void setCompactionMaxConcurrentTasks(size_t to) override {
        compactionMaxConcurrentTasks = to;
    }

    bool isAccessScannerEnabled() override;

    bool isExpPagerEnabled() override;

    bool isWarmupLoadingData() const override;
    bool isPrimaryWarmupLoadingData() const override;
    bool isWarmupOOMFailure() const override;
    cb::engine_errc doWarmupStats(const AddStatFn& add_stat,
                                  CookieIface& cookie) const override;

    bool hasWarmupSetVbucketStateFailed() const override;

    /**
     * This method store the given cookie for later notification iff Warmup has
     * yet to reach and complete the PopulateVBucketMap phase.
     *
     * @param cookie the callers cookie which might be stored for later
     *        notification (see return value)
     * @return true if the cookie was stored for later notification, false if
     *         not.
     */
    bool maybeWaitForVBucketWarmup(CookieIface* cookie) override;

    cb::engine_errc forceMaxCas(Vbid vbucket, uint64_t cas) override;

    VBucketPtr makeVBucket(Vbid id,
                           vbucket_state_t state,
                           KVShard* shard,
                           std::unique_ptr<FailoverTable> table,
                           std::unique_ptr<Collections::VB::Manifest> manifest,
                           CreateVbucketMethod creationMethod,
                           std::string uuid = {},
                           vbucket_state_t initState = vbucket_state_dead,
                           int64_t lastSeqno = 0,
                           uint64_t lastSnapStart = 0,
                           uint64_t lastSnapEnd = 0,
                           uint64_t purgeSeqno = 0,
                           uint64_t maxCas = 0,
                           int64_t hlcEpochSeqno = HlcCasSeqnoUninitialised,
                           bool mightContainXattrs = false,
                           const nlohmann::json* replicationTopology = {},
                           uint64_t maxVisibleSeqno = 0,
                           uint64_t maxPrepareSeqno = 0,
                           std::optional<vbucket_state_t> expectedNextState =
                                   std::nullopt) override = 0;

    /**
     * Method to handle set_collections commands
     * @param json a buffer containing a JSON manifest to apply to the bucket
     * @param cookie for the caller (i/o complete requirement)
     */
    cb::engine_error setCollections(std::string_view json, CookieIface* cookie);

    /**
     * Method to handle get_collections commands
     * @return a pair with the status and JSON as a std::string
     */
    std::pair<cb::mcbp::Status, nlohmann::json> getCollections(
            const Collections::IsVisibleFunction& isVisible) const;

    /**
     * Method to handle get_collection_id command
     * @param path A path for scope.collection
     * @return pair with error status and result if success
     */
    cb::EngineErrorGetCollectionIDResult getCollectionID(
            std::string_view path) const;

    /**
     * Method to handle get_scope_id command
     * @param path A path for scope
     * @return pair with error status and result if success
     */
    cb::EngineErrorGetScopeIDResult getScopeID(std::string_view path) const;

    /**
     * Method to lookup a collection's scope
     * @param cid collection to lookup
     * @return pair with the manifest uid and the optional scope,
     *              if the returned optional is empty the collection
     *              does not exist in the manifest with the returned
     *              uid
     */
    std::pair<uint64_t, std::optional<ScopeID>> getScopeID(
            CollectionID cid) const;

    /**
     * Method to lookup a collection's 'entry'
     * @param cid collection to lookup
     * @return pair with the manifest uid and the optional entry,
     *              if the returned optional is empty the collection
     *              does not exist in the manifest with the returned
     *              uid
     */
    std::pair<uint64_t, std::optional<Collections::CollectionMetaData>>
    getCollectionEntry(CollectionID cid) const;

    /**
     * @return the Collections::Manager as a const reference
     */
    const Collections::Manager& getCollectionsManager() const;

    /**
     * @return the Collections::Manager as a reference
     */
    Collections::Manager& getCollectionsManager();

    /**
     * @return the Collections::Manager (as a shared_ptr)
     */
    const std::shared_ptr<Collections::Manager>& getSharedCollectionsManager()
            const;

    bool isXattrEnabled() const;

    void setXattrEnabled(bool value);

    static InvalidCasStrategy parseHlcInvalidStrategy(std::string_view strat);

    void setHlcInvalidStrategy(InvalidCasStrategy value) {
        hlcInvalidStrategy = value;
    }

    InvalidCasStrategy getHlcInvalidStrategy(bool isReplication) const {
        if (isReplication) {
            return dcpHlcInvalidStrategy.load();
        }
        return hlcInvalidStrategy.load();
    }

    InvalidCasStrategy getHlcInvalidStrategyString() const {
        return hlcInvalidStrategy.load();
    }

    void setDcpHlcInvalidStrategy(InvalidCasStrategy value) {
        dcpHlcInvalidStrategy = value;
    }

    InvalidCasStrategy getDcpHlcInvalidStrategyString() const {
        return dcpHlcInvalidStrategy.load();
    }

    /// return the buckets maxTtl value
    std::chrono::seconds getMaxTtl() const;

    /// set the buckets maxTtl
    void setMaxTtl(size_t max);

    /**
     * Set the Bucket Minimum Durability Level to the given level.
     *
     * @param level
     * @return success if the operation succeeds, an error code otherwise
     */
    cb::engine_errc setMinDurabilityLevel(cb::durability::Level level);

    cb::durability::Level getMinDurabilityLevel() const;

    /**
     * @param vbid
     * @return The ShardId
     */
    KVShard::id_type getShardId(Vbid vbid) const;

    /**
     * Set the max ratio of bucket quota that can be allocated in checkpoints.
     *
     * @param ratio
     * @return success if the operation succeeds, an error code otherwise
     */
    cb::engine_errc setCheckpointMemoryRatio(float ratio);

    float getCheckpointMemoryRatio() const;

    /**
     * Set the ratio of the checkpoint quota (as computed by
     * checkpoint_memory_ratio) that triggers attempt of memory releasing from
     * checkpoint.
     *
     * @param ratio
     * @return success if the operation succeeds, an error code otherwise
     */
    cb::engine_errc setCheckpointMemoryRecoveryUpperMark(float ratio);

    float getCheckpointMemoryRecoveryUpperMark() const;

    /**
     * Sets the ratio of the checkpoint quota (as computed by
     * checkpoint_memory_ratio) that represents the target of checkpoint memory
     * recovery. Memory recovery yields when reached.
     *
     * @param ratio
     * @return success if the operation succeeds, an error code otherwise
     */
    cb::engine_errc setCheckpointMemoryRecoveryLowerMark(float ratio);

    float getCheckpointMemoryRecoveryLowerMark() const;

    /**
     * Sets the maximum size (in bytes) for a single checkpoint.
     * '0' triggers EP auto-setup, see 'autoConfigCheckpointMaxSize()' for
     * details.
     *
     * @param size
     * @return success if the operation succeeds, an error code otherwise
     */
    cb::engine_errc setCheckpointMaxSize(size_t size);

    /**
     * Sets the checkpoint-max-size based on other system parameters (eg, num of
     * vbuckets, checkpoint quota, max num of checkpoints per vbucket, etc..)
     * for optimal balance and checkpoint memory releasing capabilities.
     *
     * @return success if the operation succeeds, an error code otherwise
     */
    cb::engine_errc autoConfigCheckpointMaxSize();

    bool isCheckpointMaxSizeAutoConfig() const;

    /**
     * @return The size of the vb-map, ie how many checkpoint this bucket can
     *  manage.
     */
    size_t getVBMapSize() const;

    // Result type of *CheckpointMemoryState() calls. Informs the caller on
    // whether frontend ops can be accepted or rejected and on whether memory
    // recovery needs to be triggered on CheckpointManager.
    // Note that information on Checkpoint mem-state accounts for both
    // checkpoints in CM and Destroyer.
    enum class CheckpointMemoryState : uint8_t {
        // Mem alloc below the limit, nothing to recover, frontend ops accepted.
        Available,
        // Mem usage has hit the upper_mark - Frontend ops are still accepted.
        // Alloc in Destroyer doesn't cover the amount of memory that needs to
        // be released for dropping the mem usage down to lower_mark, thus we
        // need to trigger mem-recovery in CM.
        HighAndNeedsRecovery,
        // Mem usage has hit the upper_mark - Frontend ops are still accepted.
        // Alloc in Destroyer covers the (upper_mark - lower_mark) size, thus
        // no need to trigger mem-recovery in CM.
        High,
        // Mem usage has hit the CheckpointQuota - Frontend ops are rejected.
        // Same mem-recovery behaviour as HighAndNeedsRecovery.
        FullAndNeedsRecovery,
        // Mem usage has hit the CheckpointQuota - Frontend ops are rejected.
        // Same mem-recovery behaviour as High.
        Full
    };

    static bool isCheckpointMemoryStateFull(CheckpointMemoryState state) {
        return state == CheckpointMemoryState::FullAndNeedsRecovery ||
               state == CheckpointMemoryState::Full;
    }

    /**
     * @return the current state of total checkpoints memory usage as defined by
     * CheckpointMemoryState
     */
    CheckpointMemoryState getCheckpointMemoryState() const;

    /**
     * Verifies the current state of total checkpoints memory usage. This may
     * trigger attempt of checkpoint memory recovery.
     *
     * @return Information on the state of checkpoints mem-usage as defined by
     * CheckpointMemoryState
     */
    CheckpointMemoryState verifyCheckpointMemoryState();

    /**
     * @return The Checkpoint memory quota (in bytes)
     */
    size_t getCMQuota() const;

    /**
     * @return The Checkpoint memory quota + DCP consumer buffer quota (in
     * bytes). In a tmp-oom scenario, DCP consumers continue to process
     * mutations and the actual memory used is a little higher until DCP
     * consumer buffer quota is hit too.
     */
    size_t getCheckpointConsumerLimit() const;

    /**
     * @return The Checkpoint memory recovery threshold (in bytes). That is the
     * level of CM mem-usage that triggers memory recovery.
     */
    size_t getCMRecoveryUpperMarkBytes() const;

    /**
     * @return The Checkpoint memory recovery target (in bytes). When CM memory
     * recovery triggers, that is final CM mem-usage target that we aim to hit.
     */
    size_t getCMRecoveryLowerMarkBytes() const;

    /**
     * Determines if checkpoint memory recovery is necessary and returns a
     * computed memory reduction target. Everything is based on the Checkpoint
     * Quota and the memory-recovery triggers in configuration.
     *
     * The following diagram depicts the bucket memory where B is the bucket
     * quota and the labelled vertical lines each show thresholds/stats used in
     * deciding if memory reduction is needed.
     *
     * 0 <---                      Bucket Quota                          ---> B
     * ├──────────────────────────────────────────────────────────────────────┤
     * │                                                                      │
     * └──────────────────────────────────────────────────────────────────────┘
     * | <---       Checkpoint Quota      ---> Q
     * │   ┆      │              │      ┆      │
     * │   ┆      │              │      ┆      │
     * └───▼────────────────────────────▼──────┘
     *     D      L              U      X
     *
     * D = current memory used by ckpts detached to Destroyers (pending dealloc)
     * L = checkpoint_memory_recovery_lower_mark
     * U = checkpoint_memory_recovery_upper_mark
     * Q = checkpoints quota (as defined by checkpoint_memory_ratio)
     * X = current checkpoint memory used
     *     (accounts for both ckpts in CM and ckpts detached to Destroyers)
     * B = bucket quota
     *
     * This function will return (X - L - D) as the target amount to free.
     *
     * @return the calculated memory reduction target (in bytes) if positive, 0
     *  otherwise
     */
    size_t getRequiredCMMemoryReduction() const;

    /**
     * Return true if memory reduction is required to reach the lower mark.
     */
    bool isCMMemoryReductionRequired() const;

    /**
     * Schedule destructoin of the given checkpoints for vbid.
     *
     * @param checkpoints
     * @param vbid
     */
    void scheduleDestruction(CheckpointList&& checkpoints, Vbid vbid);

    size_t getCheckpointRemoverTaskCount() const {
        return chkRemovers.size();
    }

    size_t getCheckpointPendingDestructionMemoryUsage() const;

    size_t getNumCheckpointsPendingDestruction() const;

    /**
     * Sets the timeout in seconds after which a pending SeqnoPersistence
     * operation is temp-failed
     *
     * @param timeout
     */
    void setSeqnoPersistenceTimeout(std::chrono::seconds timeout);

    std::chrono::seconds getSeqnoPersistenceTimeout() const;

    std::shared_ptr<SeqnoPersistenceNotifyTask>
    createAndScheduleSeqnoPersistenceNotifier();

    void createAndScheduleCheckpointDestroyerTasks();
    void createAndScheduleCheckpointRemoverTasks();
    void createAndScheduleDefragmenterTasks();

    using DurabilityCompletionTasks =
            std::vector<std::shared_ptr<DurabilityCompletionTask>>;

    /**
     * Create and schedule the set of DurabilityCompletionTasks for this
     * bucket.
     *
     * The number of tasks is given by the durability_completion_task_count
     * config param; '0' means auto-configure to the number of QuickNonIO
     * threads (the maximum concurrency available to this task type).
     */
    void createAndScheduleDurabilityCompletionTasks();

    /**
     * Bind a vBucket to the DurabilityCompletionTask currently serving the
     * fewest vBuckets, and return it. Called by VBucket the first time it
     * resolves a SyncWrite; the returned reference is both what routes the
     * vBucket's notifications and what counts it against the task.
     */
    std::shared_ptr<DurabilityCompletionTask> getDurabilityCompletionTask();

    void createAndScheduleBucketQuotaChangeTask();

    /**
     * Add a vbucket that has a SeqnoPersistentRequest (so it can be notified
     * of expiry).
     *
     * @param vbid ID of vbucket with new SeqnoPersistenceRequest
     * @param deadline the absolute time at which a request should result in the
     *        client being notified and the request removed.
     */
    void addVbucketWithSeqnoPersistenceRequest(
            Vbid vbid, cb::time::steady_clock::time_point deadline);

    /// @return the waketime of the SeqnoPersistenceNotifyTask
    cb::time::steady_clock::time_point getSeqnoPersistenceNotifyTaskWakeTime()
            const;

    std::pair<cb::engine_errc, cb::rangescan::Id> createRangeScan(
            CookieIface& cookie,
            std::unique_ptr<RangeScanDataHandlerIFace> handler,
            const cb::rangescan::CreateParameters& params) override;
    cb::engine_errc continueRangeScan(
            CookieIface& cookie,
            const cb::rangescan::ContinueParameters& params) override;
    cb::engine_errc cancelRangeScan(Vbid vbid,
                                    cb::rangescan::Id uuid,
                                    CookieIface& cookie) override;

    /**
     * Add stats for the bucket level range scan objects. This is a no-op for
     * buckets which do not support range scans.
     */
    virtual void addRangeScanStats(const StatCollector&) {
        // no-op, overridden by buckets which support range scans
    }

    /**
     * Process a bucket quota change to the desired value
     *
     * @param desiredQuota
     */
    void processBucketQuotaChange(size_t desiredQuota);

    void processCompressionModeChange();

    /**
     * @return The mutation memory ratio. See member variable for details.
     */
    float getMutationMemRatio() const;

    /**
     * Set the new mutation memory ratio. See member variable for details.
     *
     * @param ratio
     */
    void setMutationMemRatio(float ratio);

    /// @return whether RSS/fragmentation memory back-pressure is enabled.
    bool isFragmentationBackpressureEnabled() const;

    /// Enable/disable RSS/fragmentation memory back-pressure.
    void setFragmentationBackpressureEnabled(bool enabled);

    /// @return the minimum bucket quota for RSS/fragmentation memory
    ///         back-pressure to engage (0 means no minimum).
    size_t getFragmentationBackpressureMinQuota() const;

    /// Set the minimum bucket quota for RSS/fragmentation memory back-pressure
    /// to engage (0 means no minimum).
    void setFragmentationBackpressureMinQuota(size_t quota);

    /**
     * Notify frontend of a new item added to the replication queue for the
     * given vbucket.
     *
     * @param vbid vbucket id
     * @param op The operation that triggers this notification
     */
    void notifyReplication(const Vbid vbid, queue_op op);

    KVStoreScanTracker& getKVStoreScanTracker() {
        return kvstoreScanTracker;
    }

    /**
     * Set how many of seconds of history the bucket should retain.
     * This function can influence the return result of
     *  KVBucket::isHistoryRetentionEnabled
     * In the case when the new configuration changes the return value of that
     * function (history now on or off), further actions are taken to ensure
     * the configuration is applied appropriately, e.g. open checkpoints.
     *
     * @param secs How many seconds of history should be retained by the bucket
     */
    void setHistoryRetentionSeconds(std::chrono::seconds secs);

    std::chrono::seconds getHistoryRetentionSeconds() const;

    /**
     * Set how many of bytes of history the bucket should retain.
     *
     * See setHistoryRetentionSeconds for further information about this
     * function.
     *
     * @param bytes How many bytes of history should be retained by the bucket
     */
    void setHistoryRetentionBytes(size_t bytes);

    size_t getHistoryRetentionBytes() const;

    /// @return true if the configuration defines retention seconds or size
    bool isHistoryRetentionEnabled() const;

    /**
     * Set the initial MFU used by items which are stored or bgfetched.
     *
     * Updated by InitialMFUTask based on the distribution of MFU values
     * from all vbuckets.
     */
    void setInitialMFU(uint8_t mfu);

    /**
     * Get the initial MFU items stored or bgfetched should be populated with.
     *
     * This is tuned to avoid newly resident items being immediately evicted
     * to allow time for the MFU to be updated by accesses.
     */
    uint8_t getInitialMFU() const;

    /**
     * Set whether compaction threads should immediately fetch (in the current
     * thread) values from disk, if required for expiry.
     */
    void setCompactionExpiryFetchInline(bool value);

    /**
     * Check if compaction threads should immediately fetch (in the current
     * thread) values from disk, if required for expiry.
     *
     * If false, bgfetches will be queued, and the expiry completed on the
     * thread running the bgfetcher task.
     */
    bool isCompactionExpiryFetchInline() const;

    /**
     * Set whether continuous backup is enabled.
     *
     * @param enabled
     */
    void setContinuousBackupEnabled(bool enabled);

    /**
     * @return whether continuous backup is enabled.
     */
    bool isContinuousBackupEnabled() const;

    /**
     * @return The number of checkpoint destroyer tasks enabled in this KVBucket
     */
    size_t getNumCheckpointDestroyers() const;

    /**
     * @return The number of defragmenter tasks in this KVBucket
     */
    size_t getNumDefragmenterTasks() const;

    enum class ReplicationThrottleStatus : uint8_t {
        Process,
        Pause,
        Disconnect
    };

    /**
     * @return one of the replication-throttle states, depending on the memory
     *  state of the bucket.
     */
    ReplicationThrottleStatus getReplicationThrottleStatus();

    /**
     * @return whether OOM conditions on the bucket can trigger disconnection of
     *  replication links.
     */
    virtual bool disconnectReplicationAtOOM() const = 0;

    /**
     * @return The difference between the replication-threshold and the current
     *  mem usage. Capped at 0 on the negatives.
     */
    size_t getMemAvailableForReplication();

    template <class Predicate>
    void forEachShard(Predicate p) {
        vbMap.forEachShard(p);
    }

    /// Get the encryption keys in use by the shards
    virtual std::variant<cb::engine_errc, std::unordered_set<std::string>>
    getEncryptionKeyIds() {
        return cb::engine_errc::not_supported;
    }

    std::optional<size_t> getCacheTransferFreeMemory() const {
        return cacheTransferMemoryInfo.lock()->cacheTransferFreeMemory;
    }

    void setMonitorTaskInterval(std::chrono::seconds interval);
    std::chrono::seconds getMonitorTaskInterval() const;

protected:
    /**
     * Get the checkpoint destroyer task responsible for checkpoints from the
     * given vbid.
     */
    using CheckpointDestroyer = std::shared_ptr<CheckpointDestroyerTask>;
    CheckpointDestroyer getCkptDestroyerTask(Vbid vbid) const;

    /**
     * Gets the vBucket with the given vBucket ID.
     * Increments the NMVB stat if the vBucket doesn't exist.
     *
     * @param vbid
     * @return the vBucket on success, engine_errc::not_my_vbucket on failure
     */
    KVBucketResult<VBucketPtr> lookupVBucket(Vbid vbid);

    /**
     * Checks if the vBucket is in one of the permitted states.
     *
     * If we require an active state, but the vBucket is pending, it queues
     * the operation and EWBs.
     *
     * @param vbStateLock A lock on the vBucket state.
     * @param vb The vBucket.
     * @param permittedVBStates The set of permitted states. Pending cannot be
     * specified.
     * @param cookie The operation requiring the vBucket.
     * @return non-success error code on failure
     */
    cb::engine_errc requireVBucketState(VBucketStateLockRef vbStateLock,
                                        VBucket& vb,
                                        PermittedVBStates permittedVBStates,
                                        CookieIface& cookie);

    /**
     * Called before processing mutations. Checks whether we are ready to
     * process more mutations.
     *
     * @param vb The vBucket to check against.
     * @param debugOpcode A string identifying the opcode (for logging).
     * @return success if the operation can proceed
     */
    cb::engine_errc maybeAllowMutation(VBucket& vb,
                                       std::string_view debugOpcode);

    /**
     * Called before processing an operation by the KVBucket.
     * Locates the vBucket, checks it is in the correct state and makes sure
     * we are ready to process the operation.
     *
     * @param vbid The vBucket
     * @param cookie The operation requiring the vBucket.
     * @param permittedVBStates The set of permitted states. Pending cannot be
     * specified.
     * @param isMutationOp Is this operation exepcted to queue a mutation,
     * and hence should be failed if takeover is backed up.
     * @param debugOpcode The debug name of the opcode (for logging purposes).
     * @param requiredVbucketUuid if set, the operation only proceeds if the
     *        vBucket's current failover UUID matches; otherwise it fails
     *        with cb::engine_errc::vbuuid_not_equal. The UUID cannot change
     *        while the returned state lock is held.
     * @return success if the operation can proceed, and the locked vBucket
     */
    KVBucketResult<std::tuple<VBucketPtr, std::shared_lock<folly::SharedMutex>>>
    operationPrologue(Vbid vbid,
                      CookieIface& cookie,
                      PermittedVBStates permittedVBStates,
                      IsMutationOp isMutationOp,
                      std::string_view debugOpcode,
                      const std::optional<uint64_t>& requiredVbucketUuid = {});

    GetValue getInternal(const DocKeyView& key,
                         Vbid vbucket,
                         CookieIface* cookie,
                         ForGetReplicaOp getReplicaItem,
                         get_options_t options) override;

    bool resetVBucket_UNLOCKED(LockedVBucketPtr& vb,
                               std::unique_lock<std::mutex>& vbset);

    /* Notify flusher of a new seqno being added in the vbucket */
    virtual void notifyFlusher(const Vbid vbid);

    /**
     * Returns whether the vbucket is currently loading.
     *
     * @param vbid vbucket id
     * @param vbset locked vbsetMutex holder (used as a tag; not modified)
     */
    virtual bool isVBucketLoading_UNLOCKED(
            Vbid vbid, const std::unique_lock<std::mutex>& vbset) const {
        return false;
    }

    /**
     * Create a VBucket from a snapshot.
     *
     * @param cookie Cookie to notify the result
     * @param vbid ID of the VBucket to load from snapshot
     * @param toState State to set the VBucket
     * @param meta Payload of set state command
     * @param vbset Locked vbsetMutex holder
     */
    virtual cb::engine_errc loadVBucket_UNLOCKED(
            CookieIface& cookie,
            Vbid vbid,
            vbucket_state_t toState,
            const nlohmann::json& meta,
            std::unique_lock<std::mutex>& vbset) {
        return cb::engine_errc::not_supported;
    }

    /// Helper method from setVBucketState_UNLOCKED() - extracted
    /// `to == vbucket_state_active` logic
    /// @return true if no vbstate was queued for persistence - allowing caller
    /// to queue one if needed.
    bool continueToActive(vbucket_state_t oldstate,
                          TransferVB transfer,
                          VBucketPtr& vb,
                          std::unique_lock<folly::SharedMutex>& vbStateLock,
                          std::optional<uint64_t> lowestInFlightPrepareSeqno);

    /// Helper method from initialize() to setup the expiry pager
    void initializeExpiryPager(Configuration& config);

    /// Helper method from initialize() to setup the initial MFU task
    void initializeInitialMfuUpdater(Configuration& config);

    /// Factory method to create a VBucket count visitor of the correct type.
    virtual std::unique_ptr<VBucketCountVisitor> makeVBCountVisitor(
            vbucket_state_t state);

    /**
     * Helper method used by getAggregatedVBucketStats to output aggregated
     * bucket stats.
     */
    virtual void appendAggregatedVBucketStats(
            const VBucketCountVisitor& active,
            const VBucketCountVisitor& replica,
            const VBucketCountVisitor& pending,
            const VBucketCountVisitor& dead,
            const BucketStatCollector& collector);

    /**
     * Helper method used by getAggregatedVBucketStats to output aggregated
     * datatype stats.
     */
    void appendDatatypeStats(const DatatypeStatVisitor& active,
                             const DatatypeStatVisitor& replica,
                             const BucketStatCollector& collector);

    /**
     * Returns the callback function to be invoked when SyncWrite(s) have been
     * resolved for the given vBucket and are awaiting Completion (Commit /
     * Abort). Used by makeVBucket().
     */

    /**
     * Returns the callback function to be invoked when a SyncWrite has been
     * completed. Used by makeVBucket().
     */
    SyncWriteCompleteCallback makeSyncWriteCompleteCB();

    /**
     * Returns the callback function to be invoked at Replica for sending a
     * SeqnoAck to the Active.
     */
    SeqnoAckCallback makeSeqnoAckCB() const;

    /**
     * Chech if the given level is a valid Bucket Durability Level for this
     * Bucket.
     *
     * @param level
     * @return
     */
    virtual bool isValidBucketDurabilityLevel(
            cb::durability::Level level) const = 0;

    /**
     * Closes the current open checkpoint and creates a new open one for the
     * active vbuckets in the VBMap.
     */
    void createNewActiveCheckpoints();

    /**
     * Called after history retention is changed.
     * Used to ensure new mutations are queued in a new checkpoint created with
     * the correct history flag, and to start continuous backup if enabled.
     */
    void postHistoryRetentionChange(bool enabled);

    /**
     * Should be called after warmup has populated the vBucket map and after
     * flushing the vbucket states for all vbuckets.
     */
    void completeLoadingVBuckets();

    /**
     * Called during vbucket delete and will perform any specific operatins
     * requires by the sub-class (EP/Ephemeral)
     */
    virtual void deleteVbucketImpl(LockedVBucketPtr& lockedVB) {
    }

    /**
     * Calculate the amount of memory available per vbucket for cache transfer.
     * Uses future vbucket counts from cluster configuration when available,
     * falling back to current runtime counts.
     *
     * The value is cached in the KVBucket and recalculated when the cluster
     * configuration map changes.
     *
     * @param freeMem The total free memory available
     * @param cookie Cookie to get future vbucket counts from (required)
     * @return The memory available per vbucket (freeMem / (activeCount + 1))
     */
    size_t calculateCacheTransferMemoryFromCookie(size_t freeMem,
                                                  const CookieIface& cookie);

    /**
     * Fallback calculation for memory per vbucket using current runtime state.
     * This is a static helper method that can be used when cluster
     * configuration data is unavailable.
     *
     * @param activeCount The current runtime active vbucket count
     * @param freeMem The total free memory available
     * @return The memory available per vbucket (freeMem / (activeCount + 1))
     */
    static size_t calculateCacheTransferMemoryFallback(size_t activeCount,
                                                       size_t freeMem);

    friend class VBucketLoader;
    friend class Warmup;
    friend class WarmupLoadingKVPairs;
    friend class WarmupLoadingData;
    friend class PersistenceCallback;

    // Ref to the Engine that owns this KVBucket
    EventuallyPersistentEngine& engine;

    EPStats                        &stats;

    // this ordering ensures this must destruct after vbMap
    KVStoreScanTracker kvstoreScanTracker;

    VBucketMap                      vbMap;
    ExTask itemPagerTask;

    // task responsible for periodically updating the initial MFU
    std::shared_ptr<InitialMFUTask> initialMfuUpdaterTask;
    // initial MFU value set in item when stored or bgfetched into
    // memory.
    cb::RelaxedAtomic<uint8_t> initialMfuValue;

    // Checkpoint recovery tasks. The number is determined by config param
    std::vector<std::shared_ptr<CheckpointMemRecoveryTask>> chkRemovers;

    /**
     * One or more tasks responsible for destroying checkpoints which are
     * no longer needed.
     *
     * Checkpoints are queued for a task to destroy, rather than being
     * destroyed in the thead of the last user as checkpoints may be
     * large and expensive to destroy.
     *
     * There will always be at least one task; the number is controlled by the
     * config param "checkpoint_destruction_tasks".
     * Checkpoints are distributed across the tasks based on vbid
     * (i.e., taskIndex = vbid % numTasks).
     * Multiple tasks allows checkpoint destruction to be scaled; under heavy
     * workloads checkpoints may be created and consumed faster than they can
     * be destroyed by a single task.
     *
     * Note: Thread-safe type as the number of destroyers is controlled by the
     *  related dynamic parameter in EP configuration.
     */
    using CheckpointDestroyers =
            folly::Synchronized<std::vector<CheckpointDestroyer>>;
    CheckpointDestroyers ckptDestroyerTasks;

    /**
     * Tasks responsible for defragmenting memory. The number is controlled by
     * the config param "defragmenter_tasks".
     * vBuckets are distributed across the tasks based on vbid
     * (i.e., taskIndex = vbid % numTasks).
     *
     * Note: Thread-safe type as the number of tasks is controlled by the
     *  related dynamic parameter in EP configuration.
     */
    using Defragmenter = std::shared_ptr<DefragmenterTask>;
    using Defragmenters = folly::Synchronized<std::vector<Defragmenter>>;
    Defragmenters defragmenterTasks;

    float                           bfilterResidencyThreshold;
    ExTask workloadMonitorTask;
    std::shared_ptr<ItemCompressorTask> itemCompressorTask;
    // The itemFreqDecayerTask is used to decay the frequency count of items
    // stored in the hash table.  This is required to ensure that all the
    // frequency counts do not become saturated.
    ExTask itemFreqDecayerTask;

    /**
     * Cached copy of Configuration::compaction_max_concurrent_ratio (or
     * magma_compaction_max_concurrent_ratio for Magma), to avoid taking that
     * mutex on every compaction schedule.
     */
    float compactionMaxConcurrency;

    /**
     * Cached copy of Configuration::compaction_max_concurrent_tasks. When
     * non-zero it overrides the limit derived from compactionMaxConcurrency.
     */
    std::atomic<size_t> compactionMaxConcurrentTasks{0};

    /**
     * Factory function which returns on object to handle SyncWrite timeouts
     * for a given vBucket.
     * Note this defaults to NoopSyncWriteTimeoutFactory to aid in testing;
     * initialise() will set to a non-noop factory.
     */
    SyncWriteTimeoutHandlerFactory syncWriteTimeoutFactory =
            NoopSyncWriteTimeoutFactory;

    /**
     * Responsible for completing (commiting or aborting) SyncWrites which have
     * been resolved in this KVBucket.
     *
     * Each vBucket is bound to exactly one of these tasks, so that each of the
     * vBucket's SyncWrites are still completed in-order.
     */
    DurabilityCompletionTasks durabilityCompletionTasks;

    /// Serialises getDurabilityCompletionTask(), so that vBuckets binding
    /// concurrently don't all observe the same least-referenced task.
    std::mutex durabilityCompletionTaskBindMutex;

    /* Vector of mutexes for each vbucket
     * Used by flush operations: flushVB, deleteVB, compactVB, snapshotVB */
    std::vector<std::mutex>       vb_mutexes;

    /// Is this Bucket currently paused? If true, inhibits any of the vb_mutexes
    /// from being acquired.
    std::atomic_bool paused;

    std::mutex vbsetMutex;
    double backfillMemoryThreshold;

    std::shared_ptr<ExpiredItemPager> expiryPagerTask;

    struct ALogTask {
        ALogTask() : lastTaskRuntime(cb::time::steady_clock::now()) {
        }
        size_t sleeptime = 0;
        size_t task = 0;
        cb::time::steady_clock::time_point lastTaskRuntime;
        bool enabled = true;
    };
    folly::Synchronized<ALogTask> accessScanner;

    std::atomic<size_t> lastTransTimePerItem;
    EvictionPolicy eviction_policy;

    const std::shared_ptr<Collections::Manager> collectionsManager;

    cb::RelaxedAtomic<size_t> minimumHashTableSize;

    cb::RelaxedAtomic<size_t> htTempItemsAllowedPercent;

    /// Error code to return when attempting to unlock
    /// an item that is not locked
    cb::RelaxedAtomic<cb::engine_errc> notLockedError;

    /**
     * Status of XATTR support for this bucket - this is set from the
     * bucket config and also via set_flush_param. Written/read by differing
     * threads.
     */
    cb::RelaxedAtomic<bool> xattrEnabled;

    /**
     * Indicate which strategy to implement when faced with invalid CAS values.
     */
    cb::RelaxedAtomic<InvalidCasStrategy> hlcInvalidStrategy;

    /**
     * Indicate which strategy to implement when faced with invalid CAS values
     * for DCP replication.
     */
    cb::RelaxedAtomic<InvalidCasStrategy> dcpHlcInvalidStrategy;

    std::atomic<size_t> maxTtl;

    /**
     * The Minimum Durability Level enforced by this Bucket:
     *
     *  - if Level::None, then just use the Level provided in the SW's dur-reqs,
     *   if any (Level::None actually disable the bucket durability level)
     *  - if lower than the SW's level, again just enforce the SW's dur-reqs
     *  - if higher than the SW's level, then up-level the SW
     *
     * Requires synchronization as it stores a dynamic configuration param.
     */
    std::atomic<cb::durability::Level> minDurabilityLevel;

    /**
     * Max ratio of the bucket quota that can be allocated in checkpoints.
     * Requires synchronization as it stores a dynamic configuration param.
     */
    std::atomic<float> checkpointMemoryRatio;

    /**
     * Fraction of the checkpoint quota (as computed by checkpoint_memory_ratio)
     * that triggers attempt of memory releasing from checkpoint.
     * Requires synchronization as it stores a dynamic configuration param.
     */
    std::atomic<float> checkpointMemoryRecoveryUpperMark;

    /**
     * Fraction of the checkpoint quota (as computed by checkpoint_memory_ratio)
     * that represents the target of checkpoint memory recovery. Memory recovery
     * yields when reached.
     * Requires synchronization as it stores a dynamic configuration param.
     */
    std::atomic<float> checkpointMemoryRecoveryLowerMark;

    /// Timeout in seconds after which a pending SeqnoPersistence operation is
    /// temp-failed
    std::atomic<std::chrono::seconds> seqnoPersistenceTimeout;

    /// Memory usage level (ratio of Bucket Quota) where we start rejecting
    /// (TEMP_OOM) frontend mutations
    std::atomic<float> mutationMemRatio;

    /// Whether RSS/fragmentation memory back-pressure is enabled. When on and
    /// RSS is over the bucket quota with scored fragmentation at/above
    /// defragmenter_auto_upper_threshold, mutations temp-OOM and backfill
    /// pauses.
    std::atomic<bool> fragmentationBackpressureEnabled{false};

    /// Minimum bucket quota (max_size) for RSS/fragmentation memory
    /// back-pressure to engage; 0 means no minimum. On small quotas the
    /// jemalloc thread caches (not counted in mem_used) can push RSS over
    /// quota on their own, so fragmentation is not treated as critical there.
    std::atomic<size_t> fragmentationBackpressureMinQuota{0};

    /**
     * A task that will notify (success or timeout) of SeqnoPersistenceRequests.
     */
    std::shared_ptr<SeqnoPersistenceNotifyTask> seqnoPersistenceNotifyTask;

    /**
     * A task that is used to change the Bucket quota if a client requests it.
     * It exists beyond the lifetime of a quota change for the sake of handling
     * attempted concurrent changes to the bucket quota. The latest quota change
     * requested will always be used over a currently running change request
     */
    std::shared_ptr<BucketQuotaChangeTask> bucketQuotaChangeTask;

    /// Seconds of history a bucket should aim to retain on disk.
    std::atomic<std::chrono::seconds> historyRetentionSeconds;

    /// Max bytes of history an individual vbucket should aim to retain on disk.
    std::atomic<size_t> historyRetentionBytes{0};

    /**
     * Hook called after creating (and possibly queueing) a compaction
     * bgfetch context. For tests.
     */
    TestingHook<> processExpiredItemHook;

    /**
     * How compaction threads should fetch documents from disk if required for
     * expiry:
     *
     * true -> inline, on the thead performing compaction
     * false -> queues a bgfetch, expiry is completed on thread performing
     *          bgfetch.
     *
     * Cached from config param compaction_expiry_fetch_inline to avoid taking
     * config lock on each read.
     */
    std::atomic<bool> compactionExpiryFetchInline;

    /**
     * Whether continuous backup is enabled.
     */
    std::atomic<bool> continuousBackupEnabled{false};

    struct CacheTransferMemoryInfo {
        /**
         * return/calculate the memory available per vbucket for cache transfer.
         * On first call the cookie is queried and the optionals are updated.
         * @param freeMem current available free memory for the bucket.
         * @param cookie to query for future vbucket counts if needed.
         * @return 0 if no value was calculated, otherwise the memory available
         * per vbucket for cache transfer.
         */
        size_t calculateCacheTransferMemoryFromCookie(
                size_t freeMem, const CookieIface& cookie);

        /**
         * The future vbucket info from the cluster configuration. We keep a
         * hold of this and only change it when the cluster configuration is
         * detected to have changed. This is optional so the first call will
         * initialise from the cookie.
         */
        std::optional<FutureVBucketInfo> futureVBucketInfo;

        /**
         * The amount of free memory to use for a single cache transfer. This is
         * optional for the case when we cannot calculate a memory value. All
         * cache transfers that this bucket requests should be using the same
         * value and this only changes if the cluster configuration changes (and
         * ff-map changes)
         */
        std::optional<size_t> cacheTransferFreeMemory;
    };

    folly::Synchronized<CacheTransferMemoryInfo, std::mutex>
            cacheTransferMemoryInfo;

    std::shared_ptr<MonitorTask> monitorTask;

    friend class KVBucketTest;
};
