/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.Objects;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEventObject;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.routing.ProtoPartitionControl;
import net.hasor.neta.codec.http.HttpObject;

/**
 * Binds a partition pipeline to the HTTP/2 connection's stream lifecycle.
 * <p>Install once in the default partition. The decoder sends an ordered {@link Http2StreamEnd}
 * after the terminal object. Handlers between decoder and partition must preserve their order.
 * A stream-local installation can observe terminal content directly. Multiple managers
 * for the same partition control share one registration group. RESET/GOAWAY notifications reach
 * affected existing stream partitions before cleanup, without creating new partitions.</p>
 * <p>Each affected partition receives its own RESET/GOAWAY notification. Its consuming handler
 * owns that copy and releases it after use, including deferred use after the callback or partition
 * close. Releasing a child notification does not release the connection event or another child's
 * notification.</p>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-04-03
 */
public class Http2ObjectStreamManager implements ProtoDuplex<HttpObject, HttpObject, HttpObject, HttpObject> {
    private final ProtoPartitionControl      control;
    private final Http2ObjectPartitionPolicy policy;
    private       Http2DecoderContent        connection;
    private       Lifecycle                  lifecycle;
    private       long                       streamId;

    public Http2ObjectStreamManager(ProtoPartitionControl control, Http2ObjectPartitionPolicy policy) {
        this.control = Objects.requireNonNull(control, "control is null.");
        this.policy = Objects.requireNonNull(policy, "policy is null.");
    }

    @Override
    public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Throwable {
        this.connection = Objects.requireNonNull(context.context(Http2DecoderContent.class), "HTTP/2 codec must precede its stream manager.");
        PartitionKey key = PartitionKey.findKey(context);
        this.streamId = key == null || PartitionKey.defaultKey().equals(key) ? 0 : Long.parseLong(key.getKey());
        this.lifecycle = this.connection.registerPartitions(context, this.control, this.policy);
        if (this.streamId == 0) {
            this.lifecycle.defaultManagers++;
        }
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<HttpObject> rcvUp, ProtoSndQueue<HttpObject> rcvDown, ProtoRcvQueue<HttpObject> sndUp, ProtoSndQueue<HttpObject> sndDown) {
        ProtoRcvQueue<HttpObject> src = isRcv ? rcvUp : sndUp;
        ProtoSndQueue<HttpObject> dst = isRcv ? rcvDown : sndDown;

        while (src.hasMore()) {
            if (isRcv && src.peekMessage() instanceof Http2StreamEnd) {
                HttpObject end = src.takeMessage();
                this.inputDelivered(end.streamId());
                continue;
            }
            if (!dst.hasSlot()) {
                break;
            }

            HttpObject message = src.takeMessage();
            if (message != null) {
                // A stream-local manager observes its own input directly.
                boolean terminal = isRcv && this.streamId > 0 && this.lifecycle.defaultManagers == 0 && Http2MessageFields.terminal(message);
                if (dst.offerMessage(message) && terminal) {
                    this.inputDelivered(this.streamId);
                }
            }
        }

        return ProtoStatus.Next;
    }

    private void inputDelivered(long streamId) {
        PartitionKey key = PartitionKey.newKey(streamId);
        if (!this.control.finishInput(key)) {
            // A reset may have removed the partition while its marker was queued.
            return;
        }

        // The local side can already be closed (notably h2c stream 1). The codec
        // can also retire a completed stream before this marker reaches us.
        Http2Stream stream = this.connection.getStream(streamId);
        if (stream == null || stream.state() == Http2StreamState.CLOSED || stream.state() == Http2StreamState.HALF_CLOSED_LOCAL) {
            this.control.requestClose(key);
        }
    }

    @Override
    public void onClose(ProtoContext context) {
        if (this.connection != null && this.lifecycle != null) {
            if (this.streamId == 0) {
                this.lifecycle.defaultManagers--;
            }
            this.connection.unregisterPartitions(this.control, this.lifecycle);
        }
        this.connection = null;
        this.lifecycle = null;
    }

    static final class Lifecycle {
        private final ProtoPartitionControl      control;
        private final Http2ObjectPartitionPolicy policy;
        int registrations;
        int defaultManagers;

        Lifecycle(ProtoPartitionControl control, Http2ObjectPartitionPolicy policy) {
            this.control = control;
            this.policy = policy;
        }

        void register() {
            this.registrations++;
        }

        boolean unregister() {
            return --this.registrations == 0;
        }

        void onEvent(ProtoContext context, Object event) throws Throwable {
            if (event instanceof Http2StreamCloseEvent closed) {
                PartitionKey key = PartitionKey.newKey(closed.streamId());
                try {
                    if (this.control.contains(key)) {
                        this.notify(context, key, new Http2StreamCloseEvent(closed.streamId(), closed.inbound()).remote(closed.isRemote()));
                    }
                } finally {
                    // Only the ordered marker can acknowledge inbound delivery.
                    if (!closed.inbound()) {
                        this.outboundClosed(closed.streamId());
                    }
                }
            } else if (event instanceof Http2ResetEvent reset) {
                Http2ResetEvent notification = new Http2ResetEvent(reset.streamId(), reset.errorCode(), reset.isResponseComplete()).remote(reset.isRemote());

                try {
                    this.notify(context, PartitionKey.newKey(reset.streamId()), notification);
                } finally {
                    if (reset.isRemote() && reset.isResponseComplete()) {
                        this.outboundClosed(reset.streamId());
                    } else {
                        this.control.closePartition(PartitionKey.newKey(reset.streamId()));
                    }
                }
            } else if (event instanceof Http2GoawayEvent goaway) {
                Throwable failure = null;

                for (PartitionKey key : this.control.partitionKeys()) {
                    if (PartitionKey.defaultKey().equals(key)) {
                        continue;
                    }

                    long stream = Long.parseLong(key.getKey());
                    if (!this.policy.isRejected(context, stream)) {
                        continue;
                    }

                    Http2GoawayEvent notification = new Http2GoawayEvent(0, goaway.lastAcceptedId(), goaway.errorCode(), goaway.debugData()).remote(goaway.isRemote());
                    try {
                        this.notify(context, key, notification);
                    } catch (Throwable error) {
                        if (failure == null) {
                            failure = error;
                        } else if (failure != error) {
                            failure.addSuppressed(error);
                        }
                    } finally {
                        this.control.requestClose(key);
                    }
                }
                if (failure != null) {
                    throw failure;
                }
            }
        }

        private void notify(ProtoContext context, PartitionKey key, AbstractHttp2Event notification) throws Throwable {
            // These independent, heap-only copies follow the HTTP event consumer's release lifecycle.
            this.control.fireEvent(key, SoEventObject.of(context.getChannel(), notification.getClass(), notification), true);
        }

        private void outboundClosed(long streamId) {
            PartitionKey key = PartitionKey.newKey(streamId);
            // Local push streams have no inbound response to wait for.
            if ((streamId & 1) == 0 || this.control.isInputFinished(key)) {
                this.control.requestClose(key);
            }
        }
    }
}
