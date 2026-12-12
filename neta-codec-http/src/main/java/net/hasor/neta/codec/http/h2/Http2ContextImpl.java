/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.codec.http.*;

/**
 * Default implementation of {@link Http2Context}.
 * <p>
 * The underlying {@link Http2DecoderContent} is installed at the protocol root during initialization.
 * Codec activation exposes this object as the public {@link Http2Context}.
 * Bridge code that must promote an already-consumed h2c upgrade request into HTTP/2 connection
 * state should depend on this implementation directly, rather than expanding the
 * {@link Http2Context} interface.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-20
 */
public class Http2ContextImpl implements Http2Context {
    private final    boolean             serverMode;
    private final    Http2DecoderContent state;
    private          Http2EncoderContent encoder;
    private volatile NetChannel          channel;

    Http2ContextImpl(boolean serverMode, Http2DecoderContent state) {
        this.serverMode = serverMode;
        this.state = state;
    }

    /** Creates a connection context using the configured local settings. */
    public Http2ContextImpl(boolean serverMode, Http2Settings localSettings) {
        this(serverMode, new Http2DecoderContent(serverMode, localSettings != null ? new Http2Settings(localSettings) : Http2Settings.defaultLocalSettings(serverMode)));
    }

    /** Installs codec state so h2c can prepare the connection before activating HTTP/2. */
    public void attach(ProtoContext context) {
        synchronized (context.getChannel()) {
            if (context.rootContext(Http2ContextImpl.class) != null) {
                return;
            }

            context.rootContext(Http2DecoderContent.class, this.state);
            context.rootContext(Http2ContextImpl.class, this);
        }
    }

    /**
     * Returns the current HTTP/2 context implementation or throws if it has not been initialized.
     */
    public static Http2ContextImpl require(ProtoContext context) {
        Objects.requireNonNull(context, "context is null");
        Http2ContextImpl h2Context = context.rootContext(Http2ContextImpl.class);
        if (h2Context == null) {
            throw new HttpProtocolStateException("HTTP/2: connection context is not initialized");
        }

        return h2Context;
    }

    @Override
    public boolean isReady() {
        return this.state.isPrefaceReceived();
    }

    void activate(ProtoContext context) {
        this.encoder = context.context(Http2EncoderContent.class);
        this.channel = (NetChannel) context.getChannel();
        context.rootContext(HttpContext.class, null);
        context.rootContext(Http2Context.class, this);
    }

    @Override
    public long lastAcceptedPeerStreamId() {
        return this.state.lastEmittedStreamId();
    }

    @Override
    public long localGoawayLastStreamId() {
        return this.state.hasSentGoaway() ? this.state.localLastStreamId() : -1;
    }

    @Override
    public boolean hasTrackedStreams() {
        NetChannel owner = this.channel;
        synchronized (owner != null ? owner : this) {
            return this.state.hasTrackedStreams() || (this.encoder != null && this.encoder.hasStreams());
        }
    }

    @Override
    public List<Http2StreamStatus> streams() {
        NetChannel owner = this.channel;
        synchronized (owner != null ? owner : this) {
            List<Http2StreamStatus> snapshot = new ArrayList<>();
            for (Http2Stream stream : this.state.trackedStreams()) {
                Http2OutboundStream outbound = this.encoder == null ? null : this.encoder.findStream(stream.streamId());
                snapshot.add(new Http2StreamStatus(stream.streamId(), stream.state(), true, stream.isTunnelEstablished(), outbound != null && outbound.handshakePending));
            }
            if (this.encoder != null) {
                for (Http2OutboundStream outbound : this.encoder.trackedStreams()) {
                    Http2Stream stream = outbound.stream;
                    if (!this.state.isTracked(stream)) {
                        snapshot.add(new Http2StreamStatus(stream.streamId(), stream.state(), false, stream.isTunnelEstablished(), outbound.handshakePending));
                    }
                }
            }
            return List.copyOf(snapshot);
        }
    }

    @Override
    public Http2FrameStatus frameStatus() {
        NetChannel owner = this.channel;
        synchronized (owner != null ? owner : this) {
            Http2EncoderContent outbound = this.encoder;
            long outboundHeaderBlock = outbound == null ? -1 : outbound.openHeaderBlockStreamId();
            return new Http2FrameStatus(this.state.openHeaderBlockStreamId(), outboundHeaderBlock, this.state.pendingControls(), outbound == null ? 0 : outbound.pendingPrefaceFrames(), outbound != null && outbound.isEncoding(), this.state.decodedMessageStreamIds());
        }
    }

    @Override
    public void sendMaxStreamGoaway() {
        NetChannel owner = this.channel;
        if (owner == null) {
            throw new HttpProtocolStateException("HTTP/2: connection context is not active");
        }

        owner.fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, Http2Frame.MAX_STREAM_ID, Http2ErrorCode.NO_ERROR, null));
    }

    @Override
    public boolean isServer() {
        return this.serverMode;
    }

    @Override
    public boolean isClient() {
        return !this.serverMode;
    }

    @Override
    public long lastStreamId() {
        return this.state.lastStreamId();
    }

    @Override
    public long maxConcurrentStreams() {
        return this.state.remoteMaxConcurrentStreams();
    }

    @Override
    public int initialWindowSize() {
        return this.state.remoteInitialWindowSize();
    }

    @Override
    public int maxFrameSize() {
        return this.state.remoteMaxFrameSize();
    }

    public void applyH2cUpgradeSettings(byte[] settingsPayload) {
        if (settingsPayload == null) {
            return;
        }
        Http2Settings.forEachEntry(settingsPayload, 0, settingsPayload.length, this.state::applyRemoteSetting);
    }

    @Override
    public void openH2cUpgradeStream(long streamId) {
        if (streamId != 1) {
            throw new HttpProtocolStateException("HTTP/2: the h2c upgrade request must use stream 1");
        }

        Http2Stream stream = this.state.getOrCreateStream(streamId);
        if (stream.state() != Http2StreamState.IDLE) {
            throw new HttpProtocolStateException("HTTP/2: the h2c upgrade stream is already open");
        }

        if (this.serverMode) {
            stream.state(Http2StreamState.HALF_CLOSED_REMOTE);
            this.state.recordRemoteStreamOpened(streamId);
            this.state.offerResponseStreamId(streamId);
        } else {
            stream.state(Http2StreamState.HALF_CLOSED_LOCAL);
            this.state.recordLocalStreamOpened(streamId);
        }
    }

    /** Maps the accepted HTTP/1 upgrade request to HTTP/2 stream 1. */
    public void promoteH2cRequest(FullHttpRequest fullRequest) {
        this.removeH2cUpgradeHeaders(fullRequest);
        this.promoteRequestTarget(fullRequest);
        fullRequest.protocolVersion(HttpVersion.HTTP_2_0);
        fullRequest.streamId(1);
        this.state.setLastEmittedStreamId(1);
        Http2Stream stream = this.state.getStream(1);
        if (this.serverMode && stream != null) {
            stream.finishUpgradeDelivery();
            this.state.retireCompletedStream(stream);
        }
    }

    /** Removes HTTP/1 hop-by-hop fields from the request promoted by an h2c upgrade. */
    private void removeH2cUpgradeHeaders(HttpHeaders headers) {
        for (String option : HttpHeaderUtils.connectionOptions(headers)) {
            // Host is the authority mapping for the already received request.
            if (!StringUtils.equals(HttpHeaderNames.HOST, option)) {
                headers.removeHeader(option);
            }
        }
        headers.removeHeader(HttpHeaderNames.CONNECTION);
        headers.removeHeader(HttpHeaderNames.UPGRADE);
        headers.removeHeader(HttpHeaderNames.HTTP2_SETTINGS);
        headers.removeHeader(HttpHeaderNames.KEEP_ALIVE);
        headers.removeHeader(HttpHeaderNames.PROXY_CONNECTION);
        headers.removeHeader(HttpHeaderNames.TRANSFER_ENCODING);
        headers.removeHeader(HttpHeaderNames.EXPECT);
        headers.removeHeader(HttpHeaderNames.TE);
    }

    private void promoteRequestTarget(FullHttpRequest request) {
        if (HttpMethod.CONNECT.equals(request.method())) {
            return;
        }

        String target = request.uri();
        if (target.startsWith("/") || StringUtils.equals(target, "*")) {
            if (request.scheme() == null) {
                request.scheme("http");
            }
            return;
        }

        // The HTTP/1 decoder has already validated the absolute URI. Its authority takes precedence over Host.
        Http2RequestTarget absolute = new Http2RequestTarget(target, request.method().name());
        request.uri(absolute.path());
        request.scheme(StringUtils.lowerCase(absolute.scheme(), Locale.ROOT));
        request.setHeader(HttpHeaderNames.HOST, StringUtils.defaultString(absolute.authority()));
    }
}
