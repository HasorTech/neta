/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.routing.PartitionDataKind;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.routing.ProtoPartitionControl;
import net.hasor.neta.channel.routing.ProtoPartitionPolicy;

/**
 * HTTP/2 partition policy that prevents connection-level control events from leaking into
 * per-stream business handlers and strictly preserves stream lifecycle boundaries.
 * <p>
 * This policy is consulted only when the matching partition does not already exist.
 * Returning {@link ReceivePolicy#Drop} for an event means that the current event must not create a
 * new partition; it does not mean that the same class of HTTP/2 event is globally discarded.
 * RESET and GOAWAY are processed by the connection-owned lifecycle registered through
 * {@link Http2ObjectStreamManager}; affected existing partitions receive targeted notifications.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-04-03
 */
public class Http2ObjectPartitionPolicy implements ProtoPartitionPolicy {
    @Override
    public ReceivePolicy newPartition(ProtoContext context, ProtoPartitionControl control, PartitionKey key, PartitionDataKind kind, Object data) {
        switch (kind) {
            case Event:
                return this.partitionForEvent(key, data);
            case Message:
                return this.partitionForStream(context, key);
            default:
                return ReceivePolicy.Drop;
        }
    }

    private ReceivePolicy partitionForEvent(PartitionKey key, Object trigger) {
        Object eventData = (trigger instanceof SoEvent) ? ((SoEvent) trigger).getData() : null;
        if (eventData == null) {
            return ReceivePolicy.Drop;
        }

        if (PartitionKey.defaultKey().equals(key) && eventData instanceof AbstractHttp2Event) {
            return ReceivePolicy.Accept;
        } else {
            return ReceivePolicy.Drop;
        }
    }

    boolean isRejected(ProtoContext context, long streamId) {
        Http2DecoderContent connection = context.context(Http2DecoderContent.class);
        return connection != null && connection.isExcludedByGoaway(streamId);
    }

    private ReceivePolicy partitionForStream(ProtoContext context, PartitionKey key) {
        if (key == null || PartitionKey.defaultKey().equals(key)) {
            return ReceivePolicy.Drop;
        }

        long streamId;
        try {
            streamId = Long.parseLong(key.getKey());
        } catch (NumberFormatException e) {
            return ReceivePolicy.Drop;
        }

        if (this.isRejected(context, streamId)) {
            return ReceivePolicy.Drop;
        }

        Http2DecoderContent connection = context.context(Http2DecoderContent.class);
        if (connection != null) {
            Http2Stream stream = connection.getStream(streamId);
            if (stream == null && !connection.isIdleStream(streamId)) {
                return ReceivePolicy.Drop;
            }
        }
        return ReceivePolicy.Accept;
    }
}
