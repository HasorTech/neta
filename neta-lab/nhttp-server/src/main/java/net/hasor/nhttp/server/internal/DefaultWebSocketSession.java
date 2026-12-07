/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.internal;
import java.io.IOException;
import java.net.SocketAddress;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.codec.http.AbstractHttpObject;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.nhttp.server.ServletRequest;
import net.hasor.nhttp.server.WebSocketSession;

/**
 * Default WebSocket session implementation wrapping a neta {@link NetChannel}.
 * @author 赵永春 (zyc@hasor.net)
 */
public class DefaultWebSocketSession implements WebSocketSession {
    private final    String                             id;
    private final    ProtoContext                       context;
    private final    NetChannel                         channel;
    private final    long                               streamId;
    private final    String                             requestPath;
    private final    ServletRequest                     upgradeRequest;
    private final    Map<String, Object>                attributes     = new ConcurrentHashMap<>();
    private final    ConcurrentLinkedQueue<PendingSend> pendingSends   = new ConcurrentLinkedQueue<>();
    private final    AtomicBoolean                      drainScheduled = new AtomicBoolean(false);
    private          boolean                            drainFailed;
    private volatile boolean                            open           = true;
    private volatile boolean                            terminated;
    private          long                               closeStartedNanos;

    private static class PendingSend extends AbstractHttpObject<WebSocketMessage> implements WebSocketMessage {
        private WebSocketFrame frame;
        private int            sequence = FINAL_SEQUENCE;

        private PendingSend(WebSocketFrame frame) {
            this.frame = frame;
            this.inheritHttpObjectState(frame);
        }

        @Override
        protected WebSocketMessage self() {
            return this;
        }

        @Override
        public WebSocketOpcode type() {
            return this.frame.opcode();
        }

        @Override
        public int sequence() {
            return this.sequence;
        }

        @Override
        public WebSocketMessage sequence(int sequence) {
            this.sequence = sequence;
            return this;
        }

        @Override
        public ByteBuf content() {
            return this.frame.content();
        }

        @Override
        public int payloadLength() {
            return this.frame.payloadLength();
        }

        @Override
        public void release() {
            WebSocketFrame owned;
            synchronized (this) {
                owned = this.frame;
                this.frame = null;
            }
            // Clear the ownership token before the pooled frame can be reused.
            if (owned != null) {
                owned.release();
            }
        }
    }

    /** Copies the stream and path while the upgrade event is available. */
    public DefaultWebSocketSession(ProtoContext context, NetChannel channel, WebSocketHandshakeEvent handshake, ServletRequest upgradeRequest) {
        this(context, channel, handshake.streamId(), handshake.requestPath(), upgradeRequest);
    }

    public DefaultWebSocketSession(ProtoContext context, NetChannel channel, long streamId, String requestPath, ServletRequest upgradeRequest) {
        this.id = UUID.randomUUID().toString().replace("-", "");
        this.context = context;
        this.channel = channel;
        this.streamId = streamId;
        this.requestPath = requestPath;
        this.upgradeRequest = upgradeRequest;
    }

    @Override
    public String getId() {
        return this.id;
    }

    @Override
    public void sendText(String message) throws IOException {
        checkOpen();
        this.sendFrame(WebSocketUtils.textFrame(message));
    }

    @Override
    public void sendBinary(byte[] data) throws IOException {
        checkOpen();
        this.sendFrame(WebSocketUtils.binaryFrame(data));
    }

    @Override
    public void sendPing() throws IOException {
        checkOpen();
        this.sendFrame(WebSocketUtils.pingFrame());
    }

    @Override
    public void sendPong() throws IOException {
        checkOpen();
        this.sendFrame(WebSocketUtils.pongFrame());
    }

    /** Replies to a received PING, retaining the borrowed readable payload until transmission. */
    public void replyPing(ByteBuf payload) throws IOException {
        checkOpen();
        this.sendFrame(WebSocketUtils.pongFrame(false, null, payload.retain()));
    }

    @Override
    public void close() throws IOException {
        close(1000, "Normal Closure");
    }

    @Override
    public void close(int statusCode, String reason) throws IOException {
        synchronized (this.pendingSends) {
            if (!this.open) {
                return;
            }

            // Publish the state and frame together so peer close cannot interleave with admission.
            WebSocketFrame close = WebSocketUtils.closeFrame(statusCode, reason);
            close.streamId(this.streamId);
            this.open = false;
            this.closeStartedNanos = System.nanoTime();
            this.pendingSends.offer(new PendingSend(close));
        }
        this.dispatchPending();
    }

    @Override
    public boolean isOpen() {
        return this.open && !this.channel.isClose();
    }

    @Override
    public SocketAddress getRemoteAddress() {
        return this.channel.getRemoteAddr();
    }

    @Override
    public String getRequestPath() {
        return this.requestPath;
    }

    @Override
    public ServletRequest getUpgradeRequest() {
        return this.upgradeRequest;
    }

    @Override
    public Object getAttribute(String name) {
        return this.attributes.get(name);
    }

    @Override
    public void setAttribute(String name, Object value) {
        if (value == null) {
            this.attributes.remove(name);
        } else {
            this.attributes.put(name, value);
        }
    }

    /** Marks this session as closed */
    public void markClosed() {
        synchronized (this.pendingSends) {
            this.open = false;
            this.terminated = true;
            this.releaseQueuedSends();
        }
    }

    /** Stop application sends while the codec completes the peer's closing exchange. */
    public void markCloseReceived() {
        synchronized (this.pendingSends) {
            if (this.open) {
                this.closeStartedNanos = System.nanoTime();
            }
            this.open = false;
            this.releaseQueuedSends();
        }
    }

    /** Called by the server watchdog; returns true when tracking can be removed. */
    public boolean checkCloseTimeout(long timeoutMillis) {
        boolean expired;
        synchronized (this.pendingSends) {
            if (this.terminated || this.channel.isClose()) {
                return true;
            }

            expired = !this.open && System.nanoTime() - this.closeStartedNanos >= TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
            if (expired) {
                this.terminated = true;
            }
        }
        if (expired) {
            this.failDrain();
        }
        return expired;
    }

    /** Returns the underlying NetChannel */
    public NetChannel getChannel() {
        return this.channel;
    }

    private void sendFrame(WebSocketFrame frame) throws IOException {
        frame.streamId(this.streamId);
        PendingSend pending = new PendingSend(frame);
        synchronized (this.pendingSends) {
            if (!this.isOpen()) {
                pending.release();
                throw new IOException("WebSocket send dispatcher is unavailable or closed: " + this.id);
            }

            this.pendingSends.offer(pending);
        }

        this.dispatchPending();
    }

    private void sendPending(PendingSend pending) {
        try {
            this.channel.sendData(pending).onFinal(future -> {
                if (future.isCancelled() || future.getCause() != null) {
                    this.failSend(pending);
                }
            });
        } catch (Throwable error) {
            this.failSend(pending);
            throw error;
        }
    }

    private void failSend(PendingSend pending) {
        try {
            synchronized (this.channel) {
                try {
                    // An accepted frame can still be queued: close its pipeline before reclaiming it.
                    this.failDrain();
                } finally {
                    pending.release();
                }
            }
        } finally {
            // RESET is queued under the channel lock; a top-level failure must start its write.
            if (!this.channel.isClose() && !NetChannel.isCurrentThreadInPipeline(this.channel)) {
                this.channel.flush();
            }
        }
    }

    private void dispatchPending() {
        if (!this.drainScheduled.compareAndSet(false, true)) {
            return;
        }
        if (NetChannel.isCurrentThreadInPipeline(this.channel) && this.context.getSoContext() instanceof SoContextService) {
            ((SoContextService) this.context.getSoContext()).submitSoTask(new DefaultSoTask() {
                @Override
                protected void doWork(int retryCnt) {
                    drainPending();
                    finishTask();
                }
            }, null).onFailed(future -> this.failDrain());
        } else {
            this.drainPending();
        }
    }

    private void drainPending() {
        do {
            try {
                PendingSend pending;
                while ((pending = this.pendingSends.poll()) != null) {
                    this.sendPending(pending);
                }
            } finally {
                this.drainScheduled.set(false);
            }
            // A producer may enqueue after the last poll but before the drainer releases ownership.
        } while (!this.pendingSends.isEmpty() && this.drainScheduled.compareAndSet(false, true));
    }

    private void failDrain() {
        synchronized (this.pendingSends) {
            if (this.drainFailed) {
                return;
            }

            this.drainFailed = true;
            this.open = false;
            this.terminated = true;
            this.releaseQueuedSends();
        }

        if (isHttp2Stream()) {
            try {
                this.context.fireEventSnd(Http2ResetEvent.class, new Http2ResetEvent(this.streamId, Http2ResetEvent.CANCEL).remote(false));
                this.context.fireEventRcv(Http2ResetEvent.class, new Http2ResetEvent(this.streamId, Http2ResetEvent.CANCEL).remote(false));
            } catch (Throwable failure) {
                this.channel.closeNow();
            }
        } else {
            this.channel.closeNow();
        }
    }

    private boolean isHttp2Stream() {
        HttpVersion version = this.context.context(HttpVersion.class);
        return this.streamId > 0 && version != null && version.majorVersion() == 2;
    }

    private void releaseQueuedSends() {
        // Polled messages belong to the drainer or encoder, not this queue.
        PendingSend pending;
        while ((pending = this.pendingSends.poll()) != null)
            SoUtils.release(pending);
    }

    private void checkOpen() throws IOException {
        if (!isOpen()) {
            throw new IOException("WebSocket session is closed: " + this.id);
        }
    }
}
