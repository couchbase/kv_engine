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

#include "dcp/backfill_to_stream.h"
#include "bucket_logger.h"
#include "configuration.h"
#include "dcp/active_stream.h"

DCPBackfillToStream::DCPBackfillToStream(std::shared_ptr<ActiveStream> s)
    : DCPBackfill(s->getVBucket()), streamPtr(s) {
}

BackfillShouldCancelResult DCPBackfillToStream::shouldCancel() {
    // Note: we may now hold the last reference to the stream. Return it so the
    // caller can release it outside of any locks (~ActiveStream calls into
    // BackfillManager::removeBackfill).
    auto stream = streamPtr.lock();

    if (!stream || !stream->isActive()) {
        return {true, std::move(stream)};
    }

    bool cancel = false;
    if (isSlow(*stream)) {
        status = cb::mcbp::DcpStreamEndStatus::Slow;
        cancel = true;
    }
    return {cancel, std::move(stream)};
}

void DCPBackfillToStream::cancel() {
    DCPBackfill::cancel();

    if (status != cb::mcbp::DcpStreamEndStatus::Ok) {
        // Set dead if we can
        auto stream = streamPtr.lock();
        if (stream && stream->isActive()) {
            stream->setDead(status);
        }
    }
}

std::optional<std::chrono::seconds>
DCPBackfillToStream::getBackfillIdleLimitSeconds(const Configuration& config) {
    if (config.isDcpBackfillIdleProtectionEnabled()) {
        return std::chrono::seconds{config.getDcpBackfillIdleLimitSeconds()};
    }
    // Return nothing disables the feature.
    return {};
}

void DCPBackfillToStream::fail() {
    DCPBackfill::fail();

    auto stream = streamPtr.lock();
    if (!stream) {
        // The stream has already been deleted by the producer conn, nothing
        // to inform.
        return;
    }

    OBJ_LOG_CRITICAL_CTX(*stream,
                         "DCPBackfillToStream::fail(): Setting stream to dead "
                         "state and disconnecting the connection.",
                         {"uuid", getUID()});

    // As per ActiveStream::handleDcpProducerException, an exception here means
    // the stream (and its connection) cannot be trusted to continue.
    stream->setDeadAndDisconnect();
}