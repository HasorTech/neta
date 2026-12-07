/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.HashMap;
import java.util.Map;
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
 * <p>Install once in the default partition. Stream-local installations register with the same
 * connection-owned lifecycle, rather than infer closure from business messages. Multiple managers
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
        if (this.streamId > 0) {
            this.lifecycle.include(this.connection.getStream(this.streamId));
        }
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<HttpObject> rcvUp, ProtoSndQueue<HttpObject> rcvDown, ProtoRcvQueue<HttpObject> sndUp, ProtoSndQueue<HttpObject> sndDown) {
        ProtoRcvQueue<HttpObject> src = isRcv ? rcvUp : sndUp;
        ProtoSndQueue<HttpObject> dst = isRcv ? rcvDown : sndDown;

        while (src.hasMore() && dst.hasSlot()) {
            HttpObject message = src.takeMessage();
            if (message != null) {
                dst.offerMessage(message);
            }
        }

        return ProtoStatus.Next;
    }

    @Override
    public void onClose(ProtoContext context) {
        if (this.connection != null && this.lifecycle != null) {
            this.connection.unregisterPartitions(this.control, this.lifecycle, this.streamId);
        }
        this.connection = null;
        this.lifecycle = null;
    }

    static final class Lifecycle {
        private final ProtoPartitionControl       control;
        private final Http2ObjectPartitionPolicy  policy;
        final         Map<Long, StreamCloseState> states = new HashMap<>();
        int registrations;

        Lifecycle(ProtoPartitionControl control, Http2ObjectPartitionPolicy policy) {
            this.control = control;
            this.policy = policy;
        }

        void register() {
            this.registrations++;
        }

        boolean unregister(long streamId) {
            this.states.remove(streamId);
            return --this.registrations == 0;
        }

        private void include(Http2Stream stream) {
            if (stream == null) {
                return;
            }

            if (stream.isTerminalObjectPublished()) {
                this.recordHalfClose(stream.streamId(), true);
            }
            if (stream.state() == Http2StreamState.HALF_CLOSED_LOCAL || stream.state() == Http2StreamState.CLOSED) {
                this.recordHalfClose(stream.streamId(), false);
            }
        }

        void onEvent(ProtoContext context, Object event) throws Throwable {
            if (event instanceof Http2StreamCloseEvent closed) {
                PartitionKey key = PartitionKey.newKey(closed.streamId());
                boolean existed = this.control.contains(key);

                try {
                    if (existed) {
                        this.notify(context, key, new Http2StreamCloseEvent(closed.streamId(), closed.inbound()).remote(closed.isRemote()));
                    }
                } finally {
                    // A half-close observer may reset and retire the stream synchronously.
                    if (!existed || this.control.contains(key) && !this.control.isClose(key)) {
                        this.recordHalfClose(closed.streamId(), closed.inbound());
                    }
                }
            } else if (event instanceof Http2ResetEvent reset) {
                Http2ResetEvent notification = new Http2ResetEvent(reset.streamId(), reset.errorCode(), reset.isResponseComplete()).remote(reset.isRemote());

                try {
                    this.notify(context, PartitionKey.newKey(reset.streamId()), notification);
                } finally {
                    if (reset.isRemote() && reset.isResponseComplete()) {
                        this.recordHalfClose(reset.streamId(), false);
                    } else {
                        this.states.remove(reset.streamId());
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
                        this.states.remove(stream);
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

        private void recordHalfClose(long streamId, boolean inbound) {
            if (streamId <= 0) {
                return;
            }
            if ((streamId & 1) == 0) {
                this.control.requestClose(PartitionKey.newKey(streamId));
                return;
            }

            StreamCloseState state = this.states.computeIfAbsent(streamId, ignored -> new StreamCloseState());
            state.inboundClosed |= inbound;
            state.outboundClosed |= !inbound;
            if (state.inboundClosed && state.outboundClosed) {
                this.states.remove(streamId);
                this.control.requestClose(PartitionKey.newKey(streamId));
            }
        }
    }

    private static final class StreamCloseState {
        boolean inboundClosed;
        boolean outboundClosed;
    }
}
