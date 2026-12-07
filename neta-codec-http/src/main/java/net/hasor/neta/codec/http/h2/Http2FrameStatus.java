/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.Objects;
import java.util.Set;

/**
 * Connection-wide codec state. A header block stream ID of -1 means no block is open
 * in that direction. Decoded message stream IDs refer to objects awaiting publication.
 */
public final class Http2FrameStatus {
    private final long      inboundHeaderBlockStreamId;
    private final long      outboundHeaderBlockStreamId;
    private final int       pendingControls;
    private final int       pendingPrefaceFrames;
    private final boolean   encoding;
    private final Set<Long> decodedMessageStreamIds;

    public Http2FrameStatus(long inboundHeaderBlockStreamId, long outboundHeaderBlockStreamId, int pendingControls,
                            int pendingPrefaceFrames, boolean encoding, Set<Long> decodedMessageStreamIds) {
        this.inboundHeaderBlockStreamId = inboundHeaderBlockStreamId;
        this.outboundHeaderBlockStreamId = outboundHeaderBlockStreamId;
        this.pendingControls = pendingControls;
        this.pendingPrefaceFrames = pendingPrefaceFrames;
        this.encoding = encoding;
        this.decodedMessageStreamIds = Set.copyOf(decodedMessageStreamIds);
    }

    public long getInboundHeaderBlockStreamId() {
        return this.inboundHeaderBlockStreamId;
    }

    public long getOutboundHeaderBlockStreamId() {
        return this.outboundHeaderBlockStreamId;
    }

    public int getPendingControls() {
        return this.pendingControls;
    }

    public int getPendingPrefaceFrames() {
        return this.pendingPrefaceFrames;
    }

    public boolean isEncoding() {
        return this.encoding;
    }

    public Set<Long> getDecodedMessageStreamIds() {
        return this.decodedMessageStreamIds;
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof Http2FrameStatus other
                && this.inboundHeaderBlockStreamId == other.inboundHeaderBlockStreamId
                && this.outboundHeaderBlockStreamId == other.outboundHeaderBlockStreamId
                && this.pendingControls == other.pendingControls
                && this.pendingPrefaceFrames == other.pendingPrefaceFrames
                && this.encoding == other.encoding
                && this.decodedMessageStreamIds.equals(other.decodedMessageStreamIds);
    }

    @Override
    public int hashCode() {
        return Objects.hash(this.inboundHeaderBlockStreamId, this.outboundHeaderBlockStreamId, this.pendingControls,
                this.pendingPrefaceFrames, this.encoding, this.decodedMessageStreamIds);
    }

    @Override
    public String toString() {
        return "Http2FrameStatus[inboundHeaderBlockStreamId=" + this.inboundHeaderBlockStreamId
                + ", outboundHeaderBlockStreamId=" + this.outboundHeaderBlockStreamId
                + ", pendingControls=" + this.pendingControls + ", pendingPrefaceFrames=" + this.pendingPrefaceFrames
                + ", encoding=" + this.encoding + ", decodedMessageStreamIds=" + this.decodedMessageStreamIds + "]";
    }
}
