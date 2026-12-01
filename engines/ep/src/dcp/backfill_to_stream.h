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

#pragma once

#include "dcp/backfill.h"

#include <mcbp/protocol/dcp_stream_end_status.h>

#include <chrono>
#include <memory>
#include <optional>

class ActiveStream;
class Configuration;

/**
 * Concrete class that does backfill from the disk and informs the DCP stream
 * of the backfill progress - this provides for execution of a ById (key to key)
 * backfill
 */
class DCPBackfillToStream : public DCPBackfill {
public:
    DCPBackfillToStream() = delete;

    DCPBackfillToStream(std::shared_ptr<ActiveStream> s);

    /**
     * Indicates if the DCP stream associated with the backfill is dead
     *
     * @return cancel=true if stream is deleted or not active; else false. The
     *         stream (if still alive) is returned so that the caller controls
     *         where it may be destructed.
     */
    BackfillShouldCancelResult shouldCancel() override;

    /**
     * Cancel the backfill. If a stream can be acquired from the weak_ptr and
     * that stream is active, then the stream will be set to dead with the Slow
     * reason.
     **/
    void cancel() override;

    /**
     * Sub-class can check for progress
     */
    virtual bool isSlow(const ActiveStream&) = 0;

    /// @return a limit value if the feature is enabled, nullopt if disabled
    static std::optional<std::chrono::seconds> getBackfillIdleLimitSeconds(
            const Configuration&);

    /**
     * Implements DCPBackfillIface::fail
     * Calls ActiveStream::setDeadAndDisconnect if the stream is still valid
     */
    void fail() override;

protected:
    /**
     * Ptr to the associated Active DCP stream. Backfill can be run for only
     * an active DCP stream.
     * We use a weak_ptr instead of a shared_ptr to avoid cyclic reference.
     * DCPBackfill objs do not primarily own the stream objs, they only need
     * reference to a valid stream obj when backfills are run. Hence, they
     * should only hold a weak_ptr to the stream objs.
     */
    std::weak_ptr<ActiveStream> streamPtr;

    // status may change by shouldCancel and be used in a subsequent cancel
    cb::mcbp::DcpStreamEndStatus status = cb::mcbp::DcpStreamEndStatus::Ok;
};
