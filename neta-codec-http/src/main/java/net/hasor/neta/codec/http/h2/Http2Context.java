/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.List;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.ProtoRoutingDuplex;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.codec.http.HttpProtocolStateException;

/**
 * Protocol context interface for an HTTP/2 connection.
 * <p>
 * This connection-level API exposes the current HTTP/2 connection's
 * negotiated settings, stream state and control operations.
 * <p>
 * The codec publishes this connection-level API at the protocol root when the HTTP/2
 * route activates. The peer preface may still be pending at that point.
 * </p>
 * <p>
 * When connection-level state must be read across branches, prefer accessing it from the root
 * context. If the current node already runs inside the same HTTP/2 branch, it may also be read
 * directly from the current context.
 * </p>
 * <p>
 * In a {@link ProtoRoutingDataSelector} used by
 * {@link ProtoRoutingDuplex}, a typical access pattern looks like this:
 * <pre>{@code
 * (context, rcvUp, sndDown) -> {
 *     Http2Context h2 = context.rootContext(Http2Context.class);
 *     if (h2 != null && h2.isReady()) {
 *         return "http2-stream";
 *     }
 *     return null; // Defer routing.
 * }
 * }</pre>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-20
 */
public interface Http2Context {
    /**
     * Returns {@code true} once the connection has received the peer preface.
     */
    boolean isReady();

    /** Completes after applying the first non-ACK peer SETTINGS. */
    Future<Void> whenPeerSettingsReceived();

    /** Whether the peer currently permits extended CONNECT. */
    boolean isExtendedConnectEnabled();

    /**
     * Returns {@code true} if the current endpoint is the server side.
     */
    boolean isServer();

    /**
     * Returns {@code true} if the current endpoint is the client side.
     */
    boolean isClient();

    /**
     * Returns the largest stream ID currently being tracked.
     */
    long lastStreamId();

    /**
     * Registers the HTTP/1.1 upgrade request as HTTP/2 stream 1 after an h2c upgrade.
     * The request side of the stream is already closed, leaving its response side open.
     * @param streamId the upgrade stream ID, which must be 1
     * @throws HttpProtocolStateException when the ID is invalid or the stream is already open
     */
    void openH2cUpgradeStream(long streamId);

    /** Returns the highest peer stream ID published to the application, or zero. */
    long lastAcceptedPeerStreamId();

    /** Returns the last-stream ID sent in GOAWAY, or -1 before a local GOAWAY. */
    long localGoawayLastStreamId();

    /** Whether either codec is still tracking any stream. */
    boolean hasTrackedStreams();

    /** Returns an immutable snapshot of the streams still tracked by the codecs. */
    List<Http2StreamStatus> streams();

    /** Returns the codec's frame and decoded message queue state. */
    Http2FrameStatus frameStatus();

    /**
     * Sends a NO_ERROR GOAWAY with the maximum last-stream ID on the active connection.
     * A previously sent lower boundary cannot be raised.
     */
    void sendMaxStreamGoaway();

    /**
     * Returns the currently effective remote SETTINGS_MAX_CONCURRENT_STREAMS value.
     * The initial value is {@link Long#MAX_VALUE}.
     */
    long maxConcurrentStreams();

    /**
     * Returns the negotiated remote SETTINGS_INITIAL_WINDOW_SIZE value.
     * If negotiation has not completed yet, the default value 65535 is returned.
     */
    int initialWindowSize();

    /**
     * Returns the negotiated remote SETTINGS_MAX_FRAME_SIZE value.
     * If negotiation has not completed yet, the default value 16384 is returned.
     */
    int maxFrameSize();
}
