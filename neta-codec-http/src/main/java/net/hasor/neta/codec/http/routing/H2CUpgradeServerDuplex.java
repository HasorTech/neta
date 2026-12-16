/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.routing;
import java.time.Instant;
import java.util.*;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.CompositeByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2ContextImpl;
import net.hasor.neta.codec.http.h2.Http2Settings;
import net.hasor.neta.codec.http.headers.HttpDate;
import net.hasor.neta.codec.ssl.SslContext;

/**
 * Server-side bridge handling the legacy RFC 7540 h2c upgrade flow over cleartext HTTP/1.1.
 * TLS connections pass through unchanged: HTTP/2 over TLS requires ALPN, not h2c upgrade.
 * <p>
 * This handler is designed to sit on the h2c branch after the regular HTTP/1.1 request codec. It
 * is responsible only for the upgrade transaction itself: buffering staged {@link HttpObject}
 * request parts, deciding whether the current request is a valid {@code Upgrade: h2c} exchange,
 * sending the raw HTTP/1.1 {@code 101 Switching Protocols} response, preparing stream 1 as a
 * one-shot route seed for the {@code h2} branch, and then handing control over to the regular
 * HTTP/2 pipeline. When this bridge calls the default-immediate {@link ProtoRoutingControl#switchRoute(String, Object)},
 * the {@code h2} branch runs one empty-input receive round right away so it can emit the server
 * SETTINGS preface and consume the promoted stream-1 request in the same outer routing invocation.
 * The route seed is used only for the already-consumed upgrade request. Once this handler accepts
 * the HTTP/1.1 upgrade request, it explicitly hands it off as a synthetic stream-1 request. The
 * client HTTP/2 connection preface, client SETTINGS, and SETTINGS ACK sent afterwards flow to the
 * {@code h2} branch as normal HTTP/2 traffic after the switch.
 * <p>
 * Sequence outline:
 * <pre>
 *   client                h2c branch                         h2 branch
 *     |                       |                                  |
 *     | HTTP/1.1 upgrade req  |                                  |
 *     |---------------------->| buffer staged request parts      |
 *     |                       | validate Upgrade + Settings      |
 *     |                       | if not upgrade: passthrough      |
 *     |&lt;----------------------| continue on current h2c branch tail
 *     |                       |                                  |
 *     |                       | if valid upgrade request         |
 *     |                       | send "101 Switching Protocols"   |
 *     |                       | convert consumed upgrade request |
 *     |                       | to synthetic stream-1 seed       |
 *     |                       | switchRoute(BRANCH_H2, seed) ---->| apply route cut-over
 *     |                       |                                  | emit server SETTINGS preface
 *     |                       |                                  | Http2ObjectDuplex consumes seed immediately
 *     |                       |                                  | stream 1 enters normal h2 pipeline
 *     |&lt;---------------------------------------------------------| upgraded response on stream 1
 *     | client preface        |                                  |
 *     | + client SETTINGS     |                                  |
 *     |---------------------->| routed as normal h2 traffic      |
 *     |                       |--------------------------------->| decoded by Http2Frame/Object path
 *     | SETTINGS ACK          |                                  |
 *     |---------------------->| routed as normal h2 traffic      |
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-04-07
 */
public class H2CUpgradeServerDuplex implements ProtoDuplex<HttpObject, HttpObject, HttpObject, HttpObject> {
    private static final Logger logger = Logger.getLogger(H2CUpgradeServerDuplex.class);

    private enum Phase {
        HEAD,
        BODY,
        READY,
        FORWARD,
        REJECTED,
        UPGRADING,
        UPGRADED
    }

    private final ProtoRoutingControl   control;
    private final Http2Settings         http2Settings;
    private final int                   maxContentLength;
    private final H2CUpgradePolicyCheck policyCheck;
    private final Deque<HttpObject>     parts = new ArrayDeque<>();
    private       Phase                 phase = Phase.HEAD;
    private       int                   contentLength;

    /**
     * Creates an h2c upgrade bridge with the given routing controller.
     */
    public H2CUpgradeServerDuplex(ProtoRoutingControl control) {
        this(control, 0, (context, request, headers) -> HttpHeaderUtils.evaluateRequestExpectation(headers));
    }

    /**
     * @param control routing controller
     * @param maxContentLength configured request byte limit, or a nonpositive value for the buffer's maximum size
     * @param policyCheck policy returning null, Continue, or a final rejection status for a completed head
     */
    public H2CUpgradeServerDuplex(ProtoRoutingControl control, int maxContentLength, H2CUpgradePolicyCheck policyCheck) {
        this(control, maxContentLength, policyCheck, Http2Settings.defaultLocalSettings(true));
    }

    /** Use the same local settings as the target HTTP/2 branch. */
    public H2CUpgradeServerDuplex(ProtoRoutingControl control, int maxContentLength, H2CUpgradePolicyCheck policyCheck, Http2Settings settings) {
        this.control = Objects.requireNonNull(control, "control is null");
        this.maxContentLength = maxContentLength > 0 ? maxContentLength : Integer.MAX_VALUE;
        this.policyCheck = Objects.requireNonNull(policyCheck, "policyCheck is null");
        this.http2Settings = new Http2Settings(settings);
    }

    @Override
    public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Throwable {
        if (context.context(SslContext.class) == null) {
            if (context.rootContext(Http2ContextImpl.class) == null) {
                new Http2ContextImpl(true, this.http2Settings).attach(context);
            }
        }
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv,          //
            ProtoRcvQueue<HttpObject> rcvUp, ProtoSndQueue<HttpObject> rcvDown,//
            ProtoRcvQueue<HttpObject> sndUp, ProtoSndQueue<HttpObject> sndDown) throws Throwable {
        if (isRcv) {
            if (context.context(SslContext.class) != null) {
                while (rcvUp.hasMore() && this.forwardSingle(rcvUp, rcvDown)) {
                    // Preserve downstream admission without buffering a TLS upgrade request.
                }
                return ProtoStatus.Next;
            }
            return this.handleUpgradeRequest(context, rcvUp, rcvDown);
        } else {
            if (this.phase == Phase.UPGRADED) {
                if (sndUp != null && sndUp.hasMore()) {
                    throw new HttpProtocolStateException("HTTP/2: h2c upgrade branch should switch to the h2 route before receiving post-upgrade outbound payload");
                }
                return ProtoStatus.Next;
            }

            return this.forwardSendPassthrough(sndUp, sndDown);
        }
    }

    //

    private ProtoStatus handleUpgradeRequest(ProtoContext context, ProtoRcvQueue<HttpObject> rcvUp, ProtoSndQueue<HttpObject> rcvDown) throws Throwable {
        while (true) {
            switch (this.phase) {
                case REJECTED -> {
                    while (rcvUp.hasMore()) {
                        SoUtils.release(rcvUp.takeMessage());
                    }
                    return ProtoStatus.Next;
                }
                case UPGRADING, UPGRADED -> {
                    return ProtoStatus.Next;
                }
                case READY -> {
                    FullHttpRequest request = this.buildFullHttpRequest(context.byteBufAllocator());
                    // Retire the HTTP/1 request before an outbound send can re-enter the receive path.
                    this.resetRequest(Phase.UPGRADING);
                    this.performUpgrade(context, request);
                    return ProtoStatus.Next;
                }
                case FORWARD -> {
                    if (!this.forwardRequest(rcvUp, rcvDown)) {
                        return ProtoStatus.Next;
                    }
                    continue;
                }
                default -> {
                    // Read the head or accumulate an admitted upgrade body.
                }
            }

            if (!rcvUp.hasMore()) {
                return ProtoStatus.Next;
            }

            HttpObject message = rcvUp.peekMessage();
            if (message == null) {
                rcvUp.takeMessage();
                continue;
            }
            if (this.parts.isEmpty() && !(message instanceof HttpRequest)) {
                if (!this.forwardSingle(rcvUp, rcvDown)) {
                    return ProtoStatus.Next;
                }
                continue;
            }

            if (this.phase == Phase.BODY && message instanceof HttpContent content) {
                int size = content.content().readableBytes();
                if (size > this.maxContentLength - this.contentLength) {
                    long streamId = message.streamId();
                    SoUtils.release(rcvUp.takeMessage());
                    this.reject(context, streamId, HttpStatus.REQUEST_ENTITY_TOO_LARGE);
                    continue;
                }
                this.contentLength += size;
            }

            // Staged objects are owned by the bridge instead of occupying receive queue slots.
            this.parts.addLast(rcvUp.takeMessage());
            if (this.phase == Phase.HEAD && message instanceof LastHttpHeaders) {
                this.admitHead(context, isRequestComplete(message));
            } else if (isRequestComplete(message)) {
                this.phase = this.phase == Phase.BODY ? Phase.READY : Phase.FORWARD;
            }
        }
    }

    private void admitHead(ProtoContext context, boolean complete) {
        HttpRequest request = (HttpRequest) this.parts.getFirst();
        if (request instanceof FullHttpRequest full) {
            this.admitHead(context, request, full, complete);
            return;
        }

        DefaultHttpHeaders headers = HttpObjectUtils.newHeaders();
        try {
            for (HttpObject part : this.parts) {
                if (part instanceof HttpHeaders block) {
                    headers.appendHeaders(block);
                }
            }
            this.admitHead(context, request, headers, complete);
        } finally {
            headers.release();
        }
    }

    private void admitHead(ProtoContext context, HttpRequest request, HttpHeaders headers, boolean complete) {
        if (!this.isValidUpgradeRequest(request, headers)) {
            this.phase = Phase.FORWARD;
            return;
        }

        // From here on errors belong to the upgrade, even on a reused HTTP/1 connection.
        this.phase = Phase.BODY;
        HttpStatus status = this.policyCheck.check(context, request, headers);
        if (status != null && status != HttpStatus.CONTINUE) {
            this.reject(context, request.streamId(), status);
            return;
        }

        long declared = headers.getLong(HttpHeaderNames.CONTENT_LENGTH, -1);
        int received = request instanceof FullHttpRequest full ? full.content().readableBytes() : 0;
        if (declared > this.maxContentLength || received > this.maxContentLength) {
            this.reject(context, request.streamId(), HttpStatus.REQUEST_ENTITY_TOO_LARGE);
            return;
        }

        byte[] settings = this.decodeSettingsPayload(headers.getString(HttpHeaderNames.HTTP2_SETTINGS));
        Http2ContextImpl.require(context).applyH2cUpgradeSettings(settings);
        this.contentLength = received;
        this.phase = complete ? Phase.READY : Phase.BODY;
        if (status == HttpStatus.CONTINUE) {
            // The HTTP/1 encoder must publish this before 101, even if the body arrived with the head.
            DefaultFullHttpResponse response = HttpObjectUtils.newFullResponse(HttpVersion.HTTP_1_1, HttpStatus.CONTINUE);
            response.streamId(request.streamId());
            context.sendData(response).onFailed(failed -> context.getChannel().closeNow());
        }
    }

    private boolean isValidUpgradeRequest(HttpRequest request, HttpHeaders headers) {
        if (!HttpVersion.HTTP_1_1.equals(request.protocolVersion()) || !StringUtils.equalsIgnoreCase(HttpHeaderValues.H2C, headers.getString(HttpHeaderNames.UPGRADE))) {
            return false;
        }

        List<String> settings = headers.getValues(HttpHeaderNames.HTTP2_SETTINGS);
        if (settings.size() != 1 || StringUtils.isBlank(settings.get(0))) {
            return false;
        }
        if (HttpHeaderUtils.hasAppliedTransferCoding(headers)) {
            return false;
        }

        Set<String> options = HttpHeaderUtils.connectionOptions(headers);
        return options.contains(HttpHeaderValues.UPGRADE) && options.contains(HttpHeaderNames.HTTP2_SETTINGS);
    }

    private boolean forwardRequest(ProtoRcvQueue<HttpObject> rcvUp, ProtoSndQueue<HttpObject> rcvDown) {
        while (rcvDown != null && rcvDown.hasSlot()) {
            boolean staged = !this.parts.isEmpty();
            HttpObject message = staged ? this.parts.peekFirst() : rcvUp.peekMessage();
            if (message == null) {
                if (!rcvUp.hasMore()) {
                    return false;
                }
                rcvUp.takeMessage();
                continue;
            }

            if (!rcvDown.offerMessage(message)) {
                return false;
            }
            if (staged) {
                this.parts.removeFirst();
            } else {
                rcvUp.takeMessage();
            }
            if (isRequestComplete(message)) {
                this.resetRequest(Phase.HEAD);
                return true;
            }
        }
        return false;
    }

    private FullHttpRequest buildFullHttpRequest(ByteBufAllocator alloc) {
        HttpRequest request = (HttpRequest) this.parts.getFirst();
        if (request instanceof FullHttpRequest full) {
            this.parts.removeFirst();
            return full;
        }

        DefaultHttpRequest line = HttpObjectUtils.copyRequestLine(request);
        List<HttpHeaders> headers = new ArrayList<>();
        CompositeByteBuf content = null;

        try {
            for (HttpObject part : this.parts) {
                if (part instanceof HttpHeaders block) {
                    headers.add(block);
                }
                if (part instanceof HttpContent piece && piece.content().readableBytes() > 0) {
                    if (content == null) {
                        content = ByteBufUtils.compositeBuffer(alloc);
                    }
                    ByteBuf bytes = piece.transferContent();
                    try {
                        content.addComponent(bytes);
                    } catch (RuntimeException | Error failure) {
                        SoUtils.release(bytes);
                        throw failure;
                    }
                }
            }

            FullHttpRequest full = new DefaultFullHttpRequest(line, headers.toArray(HttpHeaders[]::new), content);
            full.streamId(request.streamId());
            return full;
        } catch (RuntimeException | Error failure) {
            SoUtils.release(content);
            SoUtils.release(line);
            throw failure;
        }
    }

    private void reject(ProtoContext context, long streamId, HttpStatus status) {
        this.resetRequest(Phase.REJECTED);
        DefaultFullHttpResponse response = HttpObjectUtils.automaticResponse(HttpVersion.HTTP_1_1, status);
        // Upgrade rejections bypass the application response pipeline.
        response.setHeader(HttpHeaderNames.DATE, HttpDate.from(Instant.now()).formatImfFixdate());
        response.streamId(streamId);
        response.setHeader(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
        context.sendData(response).onFinal(sent -> {
            if (sent.isCancelled() || sent.getCause() != null) {
                context.getChannel().closeNow();
            } else {
                context.getChannel().close();
            }
        });
    }

    private void resetRequest(Phase next) {
        this.phase = next;
        while (!this.parts.isEmpty()) {
            SoUtils.release(this.parts.removeFirst());
        }
        this.contentLength = 0;
    }

    @Override
    public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable error, ProtoExceptionHolder holder) {
        // On the shared branch let the HTTP application render ordinary request errors.
        boolean ordinary = this.phase == Phase.FORWARD || this.phase == Phase.HEAD && StringUtils.equals(HttpRouteKey.BRANCH_H1, this.control.current());
        if (ordinary) {
            return ProtoStatus.Next;
        }
        if (isRcv && this.phase != Phase.UPGRADED && error instanceof HttpProtocolException failure) {
            holder.clear();
            if (this.phase != Phase.REJECTED) {
                long streamId = this.parts.isEmpty() ? 0 : this.parts.getFirst().streamId();
                this.reject(context, streamId, failure.status());
            }
            return ProtoStatus.Stop;
        }
        return ProtoStatus.Next;
    }

    @Override
    public void onClose(ProtoContext context) {
        this.resetRequest(Phase.REJECTED);
    }

    private void performUpgrade(ProtoContext context, FullHttpRequest request) throws Throwable {
        boolean handedOff = false;
        try {
            Http2ContextImpl h2Context = Http2ContextImpl.require(context);
            h2Context.openH2cUpgradeStream(1);

            sendSwitchingProtocols(context);
            context.fireEventSnd(HttpThroughEvent.class, new HttpThroughEvent(true, request.streamId()));
            this.phase = Phase.UPGRADED;

            h2Context.promoteH2cRequest(request);
            this.control.switchRoute(HttpRouteKey.BRANCH_H2, request);
            handedOff = true;
        } finally {
            if (!handedOff) {
                request.release();
            }
        }
        if (context.getConfig().isPrintLog()) {
            logger.info("[H2C-UPGRADE] channel=" + context.getChannel().getChannelId() + " upgraded request to stream=1 uri=" + request.uri());
        }
    }

    private byte[] decodeSettingsPayload(String encodedSettings) {
        String value = encodedSettings.trim();
        int padding = value.length() % 4;
        if (padding != 0) {
            value = value + "====".substring(padding);
        }
        try {
            byte[] payload = Base64.getUrlDecoder().decode(value);
            if (payload.length % 6 != 0) {
                throw new HttpBadRequestException("HTTP/2: invalid HTTP2-Settings payload length " + payload.length);
            }

            return payload;
        } catch (IllegalArgumentException e) {
            throw new HttpBadRequestException("HTTP/2: invalid HTTP2-Settings header", e);
        }
    }

    private void sendSwitchingProtocols(ProtoContext context) throws Throwable {
        DefaultFullHttpResponse response = HttpObjectUtils.newFullResponse(HttpVersion.HTTP_1_1, HttpStatus.SWITCHING_PROTOCOLS);
        response.setHeader(HttpHeaderNames.CONNECTION, HttpHeaderValues.UPGRADE);
        response.setHeader(HttpHeaderNames.UPGRADE, HttpHeaderValues.H2C);
        // The 101 is encoded and queued before switching; never wait inside the receive pipeline.
        context.sendData(response).onFailed(failed -> context.getChannel().closeNow());
    }

    private ProtoStatus forwardSendPassthrough(ProtoRcvQueue<HttpObject> sndUp, ProtoSndQueue<HttpObject> sndDown) {
        while (sndUp.hasMore()) {
            if (sndDown == null || !sndDown.hasSlot()) {
                return ProtoStatus.Next;
            }

            HttpObject message = sndUp.peekMessage();
            if (message == null) {
                sndUp.takeMessage();
                continue;
            }

            if (!sndDown.offerMessage(message)) {
                return ProtoStatus.Next;
            }

            sndUp.takeMessage();
        }
        return ProtoStatus.Next;
    }

    private boolean forwardSingle(ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
        if (dst == null || !dst.hasSlot()) {
            return false;
        }

        HttpObject message = src.takeMessage();
        if (message != null) {
            dst.offerMessage(message);
        }

        return true;
    }

    // Utils

    private static boolean isRequestComplete(HttpObject msg) {
        return msg instanceof LastHttpContent || (msg instanceof HttpRequest && msg instanceof HttpContent);
    }

}
