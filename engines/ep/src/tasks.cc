/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *     Copyright 2013-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */
#include "tasks.h"
#include "bgfetcher.h"
#include "bucket_logger.h"
#include "ep_bucket.h"
#include "ep_engine.h"
#include "flusher.h"
#include "vbucket.h"
#include "warmup.h"
#include <executor/executorpool.h>

#include <climits>
#include <type_traits>

#include <phosphor/phosphor.h>

bool FlusherTask::run() {
    return flusher->step(this);
}

CompactTask::CompactTask(EPBucket& bucket,
                         const VBucketPtr& vbucket,
                         CompactionConfig config,
                         cb::time::steady_clock::time_point requestedStartTime,
                         CookieIface* ck,
                         cb::AwaitableSemaphore& semaphore,
                         bool completeBeforeShutdown)
    : EpLimitedConcurrencyTask(bucket.getEPEngine(),
                               TaskId::CompactVBucketTask,
                               semaphore,
                               completeBeforeShutdown),
      bucket(bucket),
      vbid(vbucket->getId()) {
    auto lockedState = compaction.wlock();
    lockedState->vbucket = vbucket;
    lockedState->config = config;

    if (ck) {
        lockedState->cookiesWaiting.push_back(ck);
    }

    lockedState->requestedStartTime = requestedStartTime;
}

bool CompactTask::runInner() {
    TRACE_EVENT1("ep-engine/task", "CompactTask", "file_id", vbid.get());

    // try to acquire a token
    auto guard = acquireOrWait();
    if (!guard) {
        // too many tasks are already running. We have already been snoozed
        // (see NotifiableTask::run()) so just return true to be rescheduled.
        return true;
    }
    // token acquired, guard will release it when this scope ends.

    // pull out the config we have been requested to run with and any cookies
    // that maybe waiting.
    auto compactionData = preDoCompact();

    if (!compactionData) {
        // if we ran now, we wouldn't be respecting the requested compaction
        // delay. Reschedule, preDoCompact has already updated the wake time.
        return true;
    }

    if (!compactionData->vbucket ||
        compactionData->vbucket->isDeletionDeferred()) {
        // vbucket was deleted.
        EP_LOG_INFO_CTX(
                "CompactTask vbucket deleted/deleting",
                {{"vb", vbid}, {"deleting", bool(compactionData->vbucket)}});
        ++bucket.getEPEngine().getEpStats().compactionAborted;
        // call isTaskDone to synchronously update the task cookies
        isTaskDone(compactionData->cookiesWaiting);
        // notify any cookies waiting for compaction to complete
        cancel();
        bucket.updateCompactionTasks(vbid);
        return false;
    }

    runningCallback();

    auto reschedule = bucket.doCompact(
            vbid, compactionData->config, compactionData->cookiesWaiting);

    // If this compaction has finished its work (doesn't need to be
    // re-scheduled), then clean up the task and see if any other tasks
    // should now be woken up.
    // Note that compaction for this vBucket may have been re-scheduled
    // while it was running (e.g. one or more collections have been dropped
    // and we need to compact to clean them up), hence updateCompactionTasks()
    // may cause us to have to re-run the task.
    if (!reschedule) {
        reschedule = bucket.updateCompactionTasks(vbid);
    }

    // even if compaction completed, we may still need to reschedule if the
    // config was updated by another compaction request while we were running
    reschedule = !isTaskDone(compactionData->cookiesWaiting) || reschedule;

    if (reschedule) {
        // run again as soon as possible. If the compaction has a delay set,
        // we will compute the right wake time next time we run in preDoCompact
        // Task was snoozed forever by NotifiableTask::run()
        wakeup();
    }

    return reschedule;
}

std::string CompactTask::getDescription() const {
    return "Compact DB file " + std::to_string(vbid.get());
}

bool CompactTask::isRescheduleRequired() const {
    return compaction.rlock()->rescheduleRequired;
}

bool CompactTask::isTaskDone(const std::vector<CookieIface*>& cookies) {
    auto handle = compaction.wlock();
    bool shouldReschedule = handle->rescheduleRequired;
    handle->rescheduleRequired = false;
    // Any cookies remaining must be retained for a future run
    handle->cookiesWaiting.insert(
            handle->cookiesWaiting.end(), cookies.begin(), cookies.end());
    // task is done if it did not need rescheduling, and does not have
    // any cookies waiting for notification of compaction completion.
    return !shouldReschedule && handle->cookiesWaiting.empty();
}

void CompactTask::cancel() {
    EpLimitedConcurrencyTask::cancel();

    // Notify any cookie blocked on this compaction
    const auto cookies = takeCookies();
    for (const auto& c : cookies) {
        engine->notifyIOComplete(c, cb::engine_errc::cancelled);
    }
}

CompactionConfig CompactTask::getCurrentConfig() const {
    return compaction.rlock()->config;
}

std::optional<CompactTask::CompactTaskData> CompactTask::preDoCompact() {
    auto lockedState = compaction.wlock();
    if (lockedState->requestedStartTime > cb::time::steady_clock::now()) {
        updateWaketime(lockedState->requestedStartTime);
        return {};
    }
    lockedState->rescheduleRequired = false;
    // config and cookiesWaiting are moved out to the task run loop, any
    // subsequent schedule now operates on the 'empty' objects whilst run
    // gets on with compacting using the returned values.
    return CompactTaskData{lockedState->vbucket.lock(),
                           lockedState->config.copyAndClear(),
                           std::move(lockedState->cookiesWaiting)};
}

CompactionConfig CompactTask::runCompactionWithVbucketAndConfig(
        const VBucketPtr& vbucket,
        std::optional<CompactionConfig> config,
        CookieIface* cookie,
        cb::time::steady_clock::time_point requestedStartTime) {
    auto lockedState = compaction.wlock();
    // Refresh the weak_ptr to support a vbucket being re-created and compacted
    lockedState->vbucket = vbucket;
    if (config) {
        lockedState->config.merge(config.value());
    }
    if (cookie) {
        lockedState->cookiesWaiting.push_back(cookie);
    }
    lockedState->rescheduleRequired = true;
    // Whatever delay is set by the new request takes priority.
    lockedState->requestedStartTime = requestedStartTime;
    return lockedState->config;
}

std::vector<CookieIface*> CompactTask::takeCookies() {
    std::vector<CookieIface*> ret;
    auto lockedState = compaction.wlock();
    lockedState->cookiesWaiting.swap(ret);

    return ret;
}

MultiBGFetcherTask::MultiBGFetcherTask(EventuallyPersistentEngine& e,
                                       BgFetcher* b)
    : EpTask(e,
             TaskId::MultiBGFetcherTask,
             /*sleeptime*/ INT_MAX,
             /*completeBeforeShutdown*/ false),
      bgfetcher(b) {
}

bool MultiBGFetcherTask::run() {
    TRACE_EVENT0("ep-engine/task", "MultiBGFetcherTask");
    return bgfetcher->run(this);
}

bool VKeyStatBGFetchTask::run() {
    TRACE_EVENT2("ep-engine/task",
                 "VKeyStatBGFetchTask",
                 "cookie",
                 &cookie,
                 "vb",
                 vbucket.get());
    engine->getKVBucket()->completeStatsVKey(cookie, key, vbucket, bySeqNum);
    return false;
}
