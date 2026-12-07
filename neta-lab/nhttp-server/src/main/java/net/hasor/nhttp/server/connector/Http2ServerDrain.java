/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.DefaultSoTask;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.nhttp.server.internal.HttpCodecActivity;

/** Coordinates graceful shutdown of one server connection through HTTP/2 control events. */
public final class Http2ServerDrain extends DefaultSoTask {
    private static final String ATTRIBUTE = Http2ServerDrain.class.getName();

    private final NetChannel              channel;
    private final long                    deadlineNanos;
    private final byte[]                  ping       = ByteBuffer.allocate(Long.BYTES).putLong(ThreadLocalRandom.current().nextLong()).array();
    private final CompletableFuture<Void> completion = new CompletableFuture<>();
    private       Http2Context            connection;
    private       boolean                 awaitingPong;

    public Http2ServerDrain(NetChannel channel, long deadlineNanos) {
        this.channel = channel;
        this.deadlineNanos = deadlineNanos;
    }

    public CompletableFuture<Void> begin() {
        synchronized (this.channel) {
            Http2ServerDrain existing = pending(this.channel);
            if (existing != null) {
                return existing.completion;
            }
            this.channel.setAttribute(ATTRIBUTE, this);
        }

        ((SoContextService) this.channel.getContext()).submitSoTask(this, this.channel).onFailed(task -> {
            this.clearRegistration();
            this.completion.completeExceptionally(task.getCause());
        }).onCancel(task -> {
            this.clearRegistration();
            this.completion.cancel(false);
        });
        return this.completion;
    }

    @Override
    protected void doWork(int retryCnt) {
        boolean flush;
        synchronized (this.channel) {
            if (this.channel.isClose() || this.channel.isInputClosed() || this.channel.isOutputClosed()) {
                this.finish(new IOException("HTTP/2 connection ended during shutdown"));
                return;
            }
            if (System.nanoTime() - this.deadlineNanos >= 0) {
                this.finish(new TimeoutException("HTTP/2 shutdown deadline elapsed"));
                return;
            }

            boolean announce = false;
            if (this.connection == null) {
                Http2Context http2 = this.channel.findProtoContext(Http2Context.class);
                if (http2 == null || !http2.isServer() || !http2.isReady()) {
                    this.finish(new IOException("HTTP/2 shutdown requires an active server connection"));
                    return;
                }

                this.connection = http2;
                long boundary = http2.localGoawayLastStreamId();
                this.awaitingPong = boundary < 0 || boundary == Http2Frame.MAX_STREAM_ID;
                announce = boundary < 0;
            }

            long boundary = this.connection.localGoawayLastStreamId();
            if (boundary >= 0 && boundary < Http2Frame.MAX_STREAM_ID && !this.hasPendingShutdownWork()) {
                this.finish(null);
                return;
            }

            // Queue the announcement before the close handler can publish a lower boundary.
            if (announce) {
                this.connection.sendMaxStreamGoaway();
            }
            boolean sendPing = retryCnt == 0 && this.awaitingPong;
            if (sendPing) {
                Http2PingEvent pingEvent = new Http2PingEvent(0, ByteBuf.wrap(this.ping));
                try {
                    this.channel.fireEvent(Http2PingEvent.class, pingEvent);
                } finally {
                    // Dispatch is synchronous and can end before the encoder takes the event.
                    pingEvent.release();
                }
            }
            flush = announce || sendPing;
        }

        // Let the transport write the accepted control frames outside the pipeline lock.
        if (flush) {
            this.channel.flush();
        }
        this.delayTask(10, TimeUnit.MILLISECONDS);
    }

    private boolean hasPendingShutdownWork() {
        Http2FrameStatus frames = this.connection.frameStatus();
        if (frames.isEncoding() || HttpCodecActivity.hasPendingFrames(frames)) {
            return true;
        }

        Set<Long> awaitingPublication = frames.getDecodedMessageStreamIds().isEmpty() ? Set.of() : new HashSet<>(frames.getDecodedMessageStreamIds());
        for (Http2StreamStatus stream : this.connection.streams()) {
            if (!stream.isTunnelEstablished() || stream.isConnectResponsePending()) {
                return true;
            }
            if (stream.isDecoderTracked() && !awaitingPublication.isEmpty()) {
                awaitingPublication.remove(stream.getStreamId());
            }
        }
        return !awaitingPublication.isEmpty();
    }

    private void finish(Throwable failure) {
        this.clearRegistration();
        if (failure == null) {
            this.completion.complete(null);
        } else {
            this.completion.completeExceptionally(failure);
        }
        this.finishTask();
    }

    private void clearRegistration() {
        synchronized (this.channel) {
            if (pending(this.channel) == this) {
                this.channel.setAttribute(ATTRIBUTE, null);
            }
        }
    }

    static Http2ServerDrain pending(NetChannel channel) {
        return (Http2ServerDrain) channel.getAttribute(ATTRIBUTE);
    }

    void onPong(ProtoContext context, Http2PongEvent pong) throws Throwable {
        if (!this.awaitingPong || !Arrays.equals(this.ping, pong.getData().asByteArray())) {
            return;
        }

        this.awaitingPong = false;
        if (this.connection.localGoawayLastStreamId() == Http2Frame.MAX_STREAM_ID) {
            // Publish the boundary before the decoder can admit any later frames.
            context.fireEventSnd(Http2GoawayEvent.class, this.goaway(this.connection.lastAcceptedPeerStreamId()));
        }
    }

    private Http2GoawayEvent goaway(long lastStreamId) {
        return new Http2GoawayEvent(0, lastStreamId, Http2ErrorCode.NO_ERROR, null);
    }
}
