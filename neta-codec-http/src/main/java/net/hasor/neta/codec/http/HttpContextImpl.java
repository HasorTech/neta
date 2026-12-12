/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.*;
import net.hasor.cobble.CollectionUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.QueueByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.SoException;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoRcvQueueView;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.h2.Http2Context;
import net.hasor.neta.codec.http.headers.HttpContentRange;
import net.hasor.neta.codec.http.headers.HttpFieldSyntax;

/**
 * Mutable per-connection state shared by all HTTP/1.x handlers.
 * <p>
 * This context centralizes the state used by {@link HttpRequestDecoder}, {@link HttpRequestEncoder},
 * {@link HttpResponseDecoder}, {@link HttpResponseEncoder}, {@link HttpRequestAggregator},
 * {@link HttpResponseAggregator}, and {@link HttpServerDuplex}, and is registered in {@link ProtoContext}
 * under its implementation type. Activation publishes the same object as {@link HttpContext}
 * in the HTTP/1 scope and at the protocol root.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-28
 */
class HttpContextImpl implements HttpContext {
    enum ResponsePublished {
        INSTANCE
    }

    final   RequestDecodeState  req     = new RequestDecodeState();
    final   ResponseDecodeState resp    = new ResponseDecodeState();
    final   EncodeState         reqEnc  = new EncodeState();
    final   EncodeState         respEnc = new EncodeState();
    //
    private boolean             transparentMode;
    private long                transparentStreamId;
    long modeResetSequence;
    private InboundMessageType inboundErrorType;
    long    inboundRequestSequence;
    boolean encodeRequests;
    boolean decodeRequests;
    boolean decodeResponses;
    boolean encodeResponses;
    //
    private ArrayDeque<HttpMethod>      sentMethods;
    private ArrayDeque<HttpVersion>     sentVersions;
    private ArrayDeque<HttpMethod>      receivedMethods;
    private ArrayDeque<HttpVersion>     receivedVersions;
    private ArrayDeque<Http1Upgrade>    sentUpgrades;
    private ArrayDeque<Http1Upgrade>    receivedUpgrades;
    private long                        sentRequestCount;
    private long                        receivedRequestCount;
    private long                        sentResponseCount;
    private long                        receivedResponseCount;
    private long                        publishedResponseCount;
    private List<HttpRequestAggregator> responseWaiters;
    private boolean                     responseUpgradeMode;
    private Http1Upgrade                upgradingRequest;
    //
    private long                        sentCloseRequest     = -1;
    private long                        receivedCloseRequest = -1;
    private boolean                     sentResponseClose;
    private boolean                     receivedResponseClose;
    private boolean                     requestOutputClosed;
    boolean requestInputClosed;
    boolean responseInputClosed;
    //
    private boolean      connectRequestPending;
    private boolean      connectRequestComplete;
    private ProtoContext connectReadContext;
    private boolean      sentConnect;
    private boolean      sentConnectHeadersComplete;
    private boolean      sentConnectClose;

    HttpContextImpl() {
    }

    void recordRequest(HttpRequest request, boolean sent) {
        if (sent && this.requestOutputClosed) {
            throw new HttpProtocolStateException("cannot send another HTTP request after Connection close");
        }
        if (sent ? !this.decodeResponses : !this.encodeResponses) {
            return;
        }

        HttpMethod method = request.method();
        if (sent) {
            // RFC 9112 Section 9.3.6 (and RFC 7230 Appendix A wording): a tunnel CONNECT occupies
            // the connection, no further request may be pipelined before its 2xx response arrives.
            if (this.sentConnect && !this.sentConnectHeadersComplete) {
                throw new HttpProtocolStateException("cannot pipeline a request after an unconfirmed CONNECT");
            }
            if (method == HttpMethod.CONNECT && request.protocolVersion() == HttpVersion.HTTP_1_1) {
                this.sentConnect = true;
                this.sentConnectHeadersComplete = false;
                this.sentConnectClose = false;
            }
            if (this.sentMethods == null) {
                this.sentMethods = new ArrayDeque<>();
                this.sentVersions = new ArrayDeque<>();
            }
            this.sentMethods.add(method);
            this.sentVersions.add(request.protocolVersion());
            this.sentRequestCount++;
        } else {
            if (this.receivedMethods == null) {
                this.receivedMethods = new ArrayDeque<>();
                this.receivedVersions = new ArrayDeque<>();
            }
            this.receivedMethods.add(method);
            this.receivedVersions.add(request.protocolVersion());
            this.receivedRequestCount++;
            this.connectRequestPending |= method == HttpMethod.CONNECT && request.protocolVersion() == HttpVersion.HTTP_1_1;
        }
    }

    HttpMethod responseMethod(boolean received) {
        ArrayDeque<HttpMethod> methods = received ? this.sentMethods : this.receivedMethods;
        return methods == null ? null : methods.peek();
    }

    HttpVersion responseRequestVersion() {
        return this.receivedVersions == null ? null : this.receivedVersions.peek();
    }

    HttpVersion sentRequestVersion() {
        return this.sentVersions == null ? null : this.sentVersions.peek();
    }

    long requestErrorSequence() {
        if (this.req.pendingError != null) {
            return this.req.pendingErrorSequence;
        }
        return this.req.currentMessage instanceof HttpRequestDecoder.DecodedRequest ? ((HttpRequestDecoder.DecodedRequest) this.req.currentMessage).sequence : this.receivedRequestCount;
    }

    boolean responseCompleted(long sequence) {
        return this.encodeResponses && sequence < this.sentResponseCount;
    }

    void awaitResponse(HttpRequestAggregator aggregator) {
        if (this.responseWaiters == null) {
            this.responseWaiters = new ArrayList<>();
        }
        this.responseWaiters.add(aggregator);
    }

    void cancelResponseWait(HttpRequestAggregator aggregator) {
        if (this.responseWaiters != null) {
            this.responseWaiters.remove(aggregator);
        }
    }

    void publishResponses() throws Throwable {
        this.publishedResponseCount = this.sentResponseCount;
        if (this.connectReadContext != null && (!this.connectRequestPending || this.requestInputClosed)) {
            ProtoContext reader = this.connectReadContext;
            this.connectReadContext = null;
            reader.fireEventRcv(ResponsePublished.class, ResponsePublished.INSTANCE);
        }
        if (this.req.responseReadContext != null && (this.req.pendingError == null ? this.responseMethod(false) == null : this.req.pendingErrorSequence <= this.publishedResponseCount)) {
            ProtoContext reader = this.req.responseReadContext;
            this.req.responseReadContext = null;
            reader.fireEventRcv(ResponsePublished.class, ResponsePublished.INSTANCE);
        }

        if (this.responseWaiters != null) {
            for (int i = this.responseWaiters.size() - 1; i >= 0; i--) {
                HttpRequestAggregator waiter = this.responseWaiters.get(i);
                waiter.resumeIfResponseReady(this.publishedResponseCount);
            }
        }
    }

    boolean awaitConnectResponse(ProtoContext context, boolean bufferedInput) {
        if (!this.connectRequestPending || this.requestInputClosed || this.isRequestTransparent()) {
            return false;
        }

        this.connectRequestComplete = true;
        if (bufferedInput || this.req.inputEnded) {
            this.connectReadContext = context;
        }
        return true;
    }

    boolean awaitingConnectResponse() {
        boolean connectReady = this.connectRequestComplete && this.connectRequestPending;
        return connectReady && !this.requestInputClosed && !this.isRequestTransparent();
    }

    void recordRequestPersistence(FramingState request, boolean sent) {
        boolean sentConnectRequest = sent && this.sentConnect;
        if (sentConnectRequest && this.reqEnc.connectRequest && request.protocolVersion == HttpVersion.HTTP_1_1) {
            this.sentConnectHeadersComplete = true;
            this.sentConnectClose = request.connectionClose;
        }
        if (request.isPersistent()) {
            return;
        }

        if (sent) {
            this.requestOutputClosed = true;
            this.sentCloseRequest = this.sentRequestCount - 1;
        } else {
            this.receivedCloseRequest = this.receivedRequestCount - 1;
        }
    }

    boolean responseClosesConnection(boolean received) {
        return received ? this.receivedResponseClose || this.sentCloseRequest == this.receivedResponseCount : this.sentResponseClose || this.receivedCloseRequest == this.sentResponseCount;
    }

    void receivedResponseHeaders(ResponseDecodeState response) {
        boolean bodyAllowed = !response.informational && !response.bodyForbidden;
        boolean closeDelimited = bodyAllowed && !response.chunked && response.contentLength < 0;
        // Tunnels and protocol switches take over the connection.
        if (!response.tunnel && !response.switching &&
                // An ordinary response can disable reuse through framing or persistence.
                (!response.isPersistent() || closeDelimited)) {
            this.receivedResponseClose = true;
            this.requestOutputClosed = true;
        }
    }

    @Override
    public boolean isClosingAfterResponse() {
        return this.receivedResponseClose;
    }

    boolean finishResponseHeaders(EncodeState response) {
        response.finishHeaders();
        if (response.tunnel || response.switching) {
            return false;
        }
        if (response.informational) {
            if (response.connectionClose) {
                this.sentResponseClose = true;
                this.requestInputClosed = true;
            }
            return false;
        }

        boolean closesConnection = response.closeDelimited || !response.isPersistent() || this.responseClosesConnection(false);

        // RFC 9931: a rejected HTTP/1.1 CONNECT must not expose buffered tunnel bytes as requests.
        response.closeAfterMessage = closesConnection || (this.responseMethod(false) == HttpMethod.CONNECT && this.responseRequestVersion() == HttpVersion.HTTP_1_1);
        if (response.closeAfterMessage) {
            this.requestInputClosed = true;
        }
        return response.closeAfterMessage && !response.connectionClose;
    }

    void completeResponse(boolean received) {
        ArrayDeque<HttpMethod> methods = received ? this.sentMethods : this.receivedMethods;
        if (methods != null) {
            methods.poll();
        }
        ArrayDeque<HttpVersion> versions = received ? this.sentVersions : this.receivedVersions;
        if (versions != null) {
            versions.poll();
        }
        ArrayDeque<Http1Upgrade> upgrades = received ? this.sentUpgrades : this.receivedUpgrades;
        long sequence = received ? this.receivedResponseCount++ : this.sentResponseCount++;
        if (CollectionUtils.isNotEmpty(upgrades) && upgrades.peek().matchesRequest(sequence)) {
            upgrades.poll();
        }
    }

    void recordUpgrade(FramingState request, boolean sent) {
        Http1Upgrade upgrade = request.upgrade;
        if (upgrade == null || request.protocolVersion != HttpVersion.HTTP_1_1) {
            return;
        }

        if (sent ? !this.decodeResponses || this.sentRequestCount == this.receivedResponseCount : !this.encodeResponses || this.receivedRequestCount == this.sentResponseCount) {
            return;
        }

        long sequence = sent ? this.sentRequestCount - 1 : this.receivedRequestCount - 1;
        upgrade.recordRequest(sequence, request.connectionUpgrade, request.expectContinue);
        if (sent) {
            if (this.sentUpgrades == null) {
                this.sentUpgrades = new ArrayDeque<>();
            }
            this.sentUpgrades.add(upgrade);
        } else {
            if (this.receivedUpgrades == null) {
                this.receivedUpgrades = new ArrayDeque<>();
            }
            this.receivedUpgrades.add(upgrade);
        }
    }

    Http1Upgrade responseUpgrade(boolean received) {
        ArrayDeque<Http1Upgrade> upgrades = received ? this.sentUpgrades : this.receivedUpgrades;
        Http1Upgrade upgrade = upgrades == null ? null : upgrades.peek();
        long sequence = received ? this.receivedResponseCount : this.sentResponseCount;
        return upgrade != null && upgrade.matchesRequest(sequence) ? upgrade : null;
    }

    void continueResponse(boolean received) {
        Http1Upgrade upgrade = this.responseUpgrade(received);
        if (upgrade != null) {
            upgrade.markContinued();
        }
    }

    void validateUpgrade(FramingState response, boolean received) {
        Http1Upgrade selected = response.upgrade;
        boolean upgradeResponse = response.protocolVersion == HttpVersion.HTTP_1_1 && response.connectionUpgrade;
        if (!upgradeResponse || selected == null || !selected.hasProtocols()) {
            throw new HttpProtocolException("101 requires HTTP/1.1, Connection: upgrade and a selected Upgrade protocol");
        }

        boolean correlated = received ? this.encodeRequests : this.decodeRequests;
        if (!correlated) {
            return;
        }

        Http1Upgrade offer = this.responseUpgrade(received);
        if (offer == null || !offer.hasConnectionUpgrade()) {
            throw new HttpProtocolException("101 without a corresponding HTTP/1.1 Upgrade offer");
        }
        if (offer.isWaitingForContinue()) {
            throw new HttpProtocolException("101 before the requested 100 Continue response");
        }

        selected.requireOfferedBy(offer);
    }

    void completeRequest(Http1Upgrade request) {
        if (request != null) {
            request.markRequestComplete();
            if (request == this.upgradingRequest) {
                this.enterTunnel();
            }
        }
    }

    void enterUpgrade(Http1Upgrade request) {
        ProtoContext reader = this.connectReadContext;
        this.clearRequests();
        this.connectReadContext = reader;
        this.transparentStreamId = 0;
        if (request == null || request.isRequestComplete()) {
            this.transparentMode = true;
        } else {
            // A peer can confirm the response direction before the original request body ends.
            this.responseUpgradeMode = true;
            this.upgradingRequest = request;
        }
    }

    void clearRequests() {
        if (this.sentMethods != null) {
            this.sentMethods.clear();
            this.sentVersions.clear();
        }
        if (this.receivedMethods != null) {
            this.receivedMethods.clear();
            this.receivedVersions.clear();
        }
        if (this.sentUpgrades != null) {
            this.sentUpgrades.clear();
        }
        if (this.receivedUpgrades != null) {
            this.receivedUpgrades.clear();
        }

        this.sentRequestCount = 0;
        this.receivedRequestCount = 0;
        this.sentResponseCount = 0;
        this.publishedResponseCount = 0;
        if (this.responseWaiters != null) {
            this.responseWaiters.clear();
        }
        this.receivedResponseCount = 0;
        this.upgradingRequest = null;

        this.sentCloseRequest = -1;
        this.receivedCloseRequest = -1;
        this.sentResponseClose = false;
        this.receivedResponseClose = false;
        this.requestOutputClosed = false;
        this.requestInputClosed = false;
        this.responseInputClosed = false;

        this.connectRequestPending = false;
        this.connectRequestComplete = false;
        this.connectReadContext = null;
        this.sentConnect = false;
        this.sentConnectHeadersComplete = false;
        this.sentConnectClose = false;
    }

    void enterTunnel() {
        ProtoContext reader = this.connectReadContext;
        this.transparentMode = true;
        this.responseUpgradeMode = false;
        this.transparentStreamId = 0;
        this.clearRequests();
        // Resume buffered tunnel input only after the successful response has been published.
        this.connectReadContext = reader;
    }

    /** Installs this HTTP/1 state in the current protocol scope if needed. */
    HttpContextImpl attach(ProtoContext context) {
        HttpContextImpl existing = context.context(HttpContextImpl.class);
        if (existing != null) {
            return existing;
        }

        return context.context(HttpContextImpl.class, this);
    }

    void activate(ProtoContext context) {
        context.rootContext(Http2Context.class, null);
        context.context(HttpContext.class, this);
        context.rootContext(HttpContext.class, this);
    }

    /** Returns whether the response direction can carry opaque bytes, including an early 101. */
    @Override
    public boolean isTransparentMode() {
        return this.transparentMode || this.responseUpgradeMode;
    }

    @Override
    public long sentRequests() {
        return this.sentRequestCount;
    }

    @Override
    public long receivedResponses() {
        return this.receivedResponseCount;
    }

    @Override
    public long receivedRequests() {
        return this.receivedRequestCount;
    }

    @Override
    public long publishedResponses() {
        return this.publishedResponseCount;
    }

    @Override
    public boolean decodingRequest() {
        return isActive(this.req);
    }

    @Override
    public boolean decodingResponse() {
        return isActive(this.resp);
    }

    @Override
    public boolean encodingRequest() {
        return isActive(this.reqEnc);
    }

    @Override
    public boolean encodingResponse() {
        return isActive(this.respEnc);
    }

    private static boolean isActive(DecodeState<?> state) {
        // The decoder has started processing an HTTP message.
        return state.decoderPhase != DecodePhase.READ_INITIAL ||
                // Unread bytes may still be held outside the decoder phase.
                state.hasPendingInitialBytes() || state.accumulator != null && state.accumulator.readableBytes() > 0;
    }

    private static boolean isActive(EncodeState state) {
        return state.phase != EncodePhase.INITIAL || state.pendingInput != null || !state.outputs.isEmpty();
    }

    boolean isRequestTransparent() {
        return this.transparentMode;
    }

    /**
     * Switches transparent pass-through mode with stream identifier zero.
     * @see #switchTransparentMode(boolean, long)
     */
    public boolean switchTransparentMode(boolean enabled) {
        return this.switchTransparentMode(enabled, 0L);
    }

    /**
     * Switches transparent pass-through mode and resets this connection's HTTP codec state.
     * <p>
     * Manual control remains available for a paired HTTP/1.1 client. Before a complete successful
     * CONNECT response, enabling requires a completely encoded CONNECT request with an explicit
     * {@code Connection: close} option (RFC 9931 section 8). Disabling cannot discard an unconfirmed
     * CONNECT. Rejected switches leave the current mode and pending codec state unchanged.
     * <p>
     * An accepted switch resets codec state even if the requested mode is already active. It does
     * not replay already consumed HTTP input. Use {@link HttpThroughEvent} when other pipeline
     * handlers, such as aggregators, must also observe the mode change.
     * @return whether the transparent-mode flag changed, not whether codec state was reset
     * @throws HttpProtocolStateException if pending protocol work prevents the switch
     */
    public boolean switchTransparentMode(boolean enabled, long streamId) {
        // Both toggles reset correlation; neither may erase an unconfirmed CONNECT's admission policy.
        if (this.sentConnect && !enabled) {
            throw new ModeSwitchRejectedException("cannot reset an unconfirmed CONNECT to HTTP mode");
        }
        if (this.sentConnect && (!this.sentConnectHeadersComplete || !this.sentConnectClose)) {
            throw new ModeSwitchRejectedException("CONNECT mode reset requires a successful response or complete Connection: close request");
        }
        if (this.upgradingRequest != null && !this.upgradingRequest.isRequestComplete()) {
            throw new ModeSwitchRejectedException("cannot reset the HTTP mode before the upgraded request ends");
        }
        if (CollectionUtils.isNotEmpty(this.responseWaiters)) {
            throw new ModeSwitchRejectedException("cannot reset the HTTP mode while an automatic response is pending");
        }

        boolean changed = this.transparentMode != enabled;
        this.transparentMode = enabled;
        this.responseUpgradeMode = false;
        this.transparentStreamId = streamId;

        this.req.abandonIncompleteMessage();
        this.resp.abandonIncompleteMessage();
        this.req.releaseAndReset();
        this.resp.releaseAndReset();
        this.reqEnc.resetForMode();
        this.respEnc.resetForMode();
        this.inboundErrorType = null;
        this.clearRequests();
        this.modeResetSequence++;
        return changed;
    }

    static boolean isDecodedMessage(HttpObject message) {
        return message instanceof HttpRequestDecoder.DecodedRequest || message instanceof HttpResponseDecoder.DecodedResponse;
    }

    static boolean isAbandonedMessage(HttpObject message) {
        if (message instanceof HttpRequestDecoder.DecodedRequest) {
            return ((HttpRequestDecoder.DecodedRequest) message).abandoned;
        }
        return message instanceof HttpResponseDecoder.DecodedResponse && ((HttpResponseDecoder.DecodedResponse) message).abandoned;
    }

    static boolean isModeSwitchRejected(Throwable error) {
        // Channel event dispatch wraps handler failures before notifying the HTTP pipeline.
        if (error instanceof SoException) {
            error = error.getCause();
        }
        return error instanceof ModeSwitchRejectedException;
    }

    private static final class ModeSwitchRejectedException extends HttpProtocolStateException {
        private ModeSwitchRejectedException(String message) {
            super(message);
        }
    }

    /** Returns the stream identifier that should be applied to transparent-mode HTTP objects. */
    public long transparentStreamId() {
        return this.transparentStreamId;
    }

    /** Records the message type associated with the most recent inbound decode error on the current connection. */
    public void markInboundError(InboundMessageType messageType) {
        this.inboundErrorType = messageType;
        if (messageType == InboundMessageType.REQUEST) {
            this.inboundRequestSequence = this.requestErrorSequence();
        }
    }

    /** Returns and clears the message type associated with the most recent inbound decode error. */
    public InboundMessageType consumeInboundErrorType() {
        InboundMessageType messageType = this.inboundErrorType;
        this.inboundErrorType = null;
        return messageType;
    }

    public enum InboundMessageType {
        REQUEST,
        RESPONSE
    }

    public enum DecodePhase {
        READ_INITIAL,
        READ_HEADER,
        DONE_HEADER,
        READ_FIXED_LENGTH_CONTENT,
        READ_VARIABLE_LENGTH_CONTENT,
        READ_CHUNK_SIZE,
        READ_CHUNKED_CONTENT,
        READ_CHUNK_DELIMITER,
        READ_HEADER_TRAILER,
        READ_END
    }

    static class FramingState {
        // These fields retain message semantics across hops and cannot become connection options.
        private static final Set<String> END_TO_END_FIELDS = Set.of("accept", "accept-charset", "accept-encoding", "accept-language", "accept-ranges", "age", "allow", "authentication-info", "authorization", "cache-control", "content-encoding", "content-language", "content-length", "content-location", "content-range", "content-type", "cookie", "date", "etag", "expect", "expires", "from", "host", "if-match", "if-modified-since", "if-none-match", "if-range", "if-unmodified-since", "last-modified", "location", "max-forwards", "referer", "retry-after", "server", "set-cookie", "user-agent", "vary",
                "via", "www-authenticate");

        HttpVersion  protocolVersion;
        boolean      chunked;
        boolean      transferEncoding;
        boolean      chunkedSeen;
        long         contentLength = -1;
        Http1Upgrade upgrade;
        boolean      connectionUpgrade;
        boolean      connectionClose;
        boolean      connectionTe;
        private boolean connectionKeepAlive;
        boolean expectContinue;

        private FramingState() {
        }

        void readUpgrade(ByteBuf value, int offset, int length, boolean received) {
            if (received && this.protocolVersion == HttpVersion.HTTP_1_0) {
                return;
            }
            if (this.upgrade == null) {
                this.upgrade = new Http1Upgrade();
            }

            this.upgrade.readProtocols(value, offset, length, received);
        }

        final void readContentLength(ByteBuf line, int offset, int length) {
            if (this.transferEncoding) {
                throw new HttpBadRequestException("Transfer-Encoding with Content-Length");
            }
            // RFC 9112 permits rejecting duplicate lengths instead of normalizing them.
            if (this.contentLength >= 0) {
                throw new HttpBadRequestException("multiple Content-Length fields");
            }
            if (length == 0) {
                throw new HttpBadRequestException("empty Content-Length");
            }

            long result = 0;
            for (int i = 0; i < length; i++) {
                int digit = line.getUInt8(offset + i) - '0';
                boolean invalidDigit = digit < 0 || digit > 9;
                boolean overflow = result > Long.MAX_VALUE / 10 || result == Long.MAX_VALUE / 10 && digit > Long.MAX_VALUE % 10;
                if (invalidDigit || overflow) {
                    throw new HttpBadRequestException("invalid Content-Length");
                }

                result = result * 10 + digit;
            }

            this.contentLength = result;
        }

        final void readTransferEncoding(ByteBuf line, int offset, int length, boolean allowEmptyElements) {
            if (this.contentLength >= 0) {
                throw new HttpBadRequestException("Transfer-Encoding with Content-Length");
            }
            if (HttpVersion.HTTP_1_0.equals(this.protocolVersion)) {
                throw new HttpBadRequestException("Transfer-Encoding in HTTP/1.0");
            }

            this.transferEncoding = true;
            int end = offset + length;
            int pos = offset;
            if (!allowEmptyElements && HttpHeaderUtils.skipWhitespace(line, pos, end) == end) {
                throw new HttpBadRequestException("empty Transfer-Encoding");
            }

            while ((pos = HttpHeaderUtils.skipWhitespace(line, pos, end)) < end) {
                if (line.getUInt8(pos) == ',') {
                    if (!allowEmptyElements) {
                        throw new HttpBadRequestException("empty transfer coding element");
                    }

                    pos++;
                    continue;
                }

                int start = pos;
                pos = HttpHeaderUtils.tokenEnd(line, pos, end);
                if (pos == start) {
                    throw new HttpBadRequestException("invalid transfer coding");
                }

                boolean chunked = HttpCharSequences.equalsIgnoreCase(line, start, pos - start, HttpHeaderValues.CHUNKED);
                boolean identity = HttpCharSequences.equalsIgnoreCase(line, start, pos - start, HttpHeaderValues.IDENTITY);
                int codingLength = pos - start;
                if (chunked && this.chunkedSeen) {
                    throw new HttpBadRequestException("chunked transfer coding applied more than once");
                }

                this.chunked = chunked;
                this.chunkedSeen |= chunked;

                pos = HttpHeaderUtils.skipWhitespace(line, pos, end);
                while (pos < end && line.getUInt8(pos) == ';') {
                    if (chunked) {
                        throw new HttpBadRequestException("chunked transfer coding does not accept parameters");
                    }
                    if (HttpHeaderUtils.isCompressionCoding(line, start, codingLength)) {
                        throw new HttpBadRequestException("compression transfer coding does not accept parameters");
                    }

                    if (allowEmptyElements) {
                        pos = HttpHeaderUtils.inboundParameterEnd(line, pos + 1, end, true);
                    } else {
                        int nameStart = HttpHeaderUtils.skipWhitespace(line, pos + 1, end);
                        pos = HttpHeaderUtils.outboundParameterEnd(line, nameStart, HttpHeaderUtils.tokenEnd(line, nameStart, end), end);
                    }
                    pos = HttpHeaderUtils.skipWhitespace(line, pos, end);
                }
                if (pos < end) {
                    if (line.getUInt8(pos++) != ',') {
                        throw new HttpBadRequestException("invalid transfer coding separator");
                    }
                    if (!allowEmptyElements && HttpHeaderUtils.skipWhitespace(line, pos, end) == end) {
                        throw new HttpBadRequestException("empty transfer coding element");
                    }
                }
            }
        }

        void readConnection(ByteBuf value, int offset, int length, boolean outbound) {
            // A single recognized option accounts for the entire field, including its case variants.
            if (this.readConnectionOption(value, offset, length)) {
                return;
            }
            int end = offset + length;
            while (offset < end) {
                int comma = HttpCharSequences.nextListComma(value, null, offset, end);
                int start = offset;
                int limit = comma;

                while (start < limit && isOptionWhitespace(value.getUInt8(start))) {
                    start++;
                }
                while (limit > start && isOptionWhitespace(value.getUInt8(limit - 1))) {
                    limit--;
                }

                // RFC 9110 Section 7.6.1: every Connection option is a token; anything else is malformed.
                if (limit == start || !allTokenCharacters(value, start, limit)) {
                    throw new HttpBadRequestException("invalid Connection option token");
                }

                if (!this.readConnectionOption(value, start, limit - start) && outbound) {
                    String option = StringUtils.lowerCase(value.getString(start, limit - start, StandardCharsets.ISO_8859_1), Locale.ROOT);
                    if (END_TO_END_FIELDS.contains(option)) {
                        throw new HttpProtocolStateException("Connection cannot nominate end-to-end field: " + option);
                    }
                }
                if (comma == end) {
                    break;
                }

                offset = comma + 1;
            }
        }

        private static boolean allTokenCharacters(ByteBuf value, int start, int limit) {
            for (int pos = start; pos < limit; pos++) {
                if (!HttpFieldSyntax.isTokenCharacter(value.getUInt8(pos))) {
                    return false;
                }
            }
            return true;
        }

        private boolean readConnectionOption(ByteBuf value, int start, int length) {
            if (HttpCharSequences.equalsIgnoreCase(value, start, length, HttpHeaderValues.UPGRADE)) {
                this.connectionUpgrade = true;
            } else if (HttpCharSequences.equalsIgnoreCase(value, start, length, HttpHeaderValues.CLOSE)) {
                this.connectionClose = true;
            } else if (HttpCharSequences.equalsIgnoreCase(value, start, length, HttpHeaderValues.KEEP_ALIVE)) {
                this.connectionKeepAlive = true;
            } else if (HttpCharSequences.equalsIgnoreCase(value, start, length, HttpHeaderNames.TE)) {
                this.connectionTe = true;
            } else {
                return false;
            }
            return true;
        }

        private static boolean isOptionWhitespace(int value) {
            return value == ' ' || value == '\t';
        }

        boolean isPersistent() {
            // Neither HTTP/0.9 nor an explicit close is persistent.
            return !HttpVersion.HTTP_0_9.equals(this.protocolVersion) && !this.connectionClose &&
                    // HTTP/1.0 requires explicit keep-alive.
                    (!HttpVersion.HTTP_1_0.equals(this.protocolVersion) || this.connectionKeepAlive);
        }

        private void resetFraming() {
            this.chunked = false;
            this.transferEncoding = false;
            this.chunkedSeen = false;
            this.contentLength = -1;
            this.upgrade = null;
            this.connectionUpgrade = false;
            this.connectionClose = false;
            this.connectionTe = false;
            this.connectionKeepAlive = false;
            this.expectContinue = false;
        }
    }

    public static class DecodeState<T extends HttpObject> extends FramingState {
        DecodePhase        decoderPhase          = DecodePhase.READ_INITIAL;
        T                  currentMessage;
        boolean            currentMessageOwned;
        boolean            messageComplete;
        DefaultHttpHeaders currentHeaders;
        boolean            currentHeadersOwned;
        boolean            currentHeadersTrailer = false;
        // A framing failure cannot be reset into another message on this connection.
        boolean            failed;
        long               bytesRead             = 0;
        long               currentChunkSize      = 0;
        boolean            chunkSizeReady        = false;
        boolean            chunkDelimiterReady   = false;
        boolean            chunkDelimiterCR;
        boolean            trailerComplete       = false;
        boolean            emitEmptyEndContent   = false;
        long               packetSequence        = 0;

        final Http1LineScanner scanner = new Http1LineScanner();
        HeaderEntryStore headerEntries;

        private QueueByteBuf           accumulator;
        private ProtoRcvQueue<ByteBuf> accumulatorSource;

        void reset() {
            this.decoderPhase = DecodePhase.READ_INITIAL;
            this.currentMessage = null;
            this.protocolVersion = null;
            this.currentMessageOwned = false;
            this.messageComplete = false;
            this.currentHeaders = null;
            this.currentHeadersOwned = false;
            this.currentHeadersTrailer = false;
            super.resetFraming();
            this.bytesRead = 0;
            this.currentChunkSize = 0;
            this.chunkSizeReady = false;
            this.chunkDelimiterReady = false;
            this.chunkDelimiterCR = false;
            this.trailerComplete = false;
            this.emitEmptyEndContent = false;
            this.packetSequence = 0;
            this.scanner.reset();
            this.releaseHeaderEntries();
        }

        void abandonIncompleteMessage() {
            // Downstream owns the queued objects. Tag the start object so aggregators can discard the incomplete message.
            if (this.messageComplete) {
                return;
            }
            if (this.currentMessage instanceof HttpRequestDecoder.DecodedRequest request) {
                request.abandoned = true;
            } else if (this.currentMessage instanceof HttpResponseDecoder.DecodedResponse response) {
                response.abandoned = true;
            }
        }

        /**
         * Releases in-flight resources before resetting state on error or abort paths.
         */
        void releaseAndReset() {
            if (this.currentMessageOwned && this.currentMessage != null) {
                this.currentMessage.release();
            }
            if (this.currentHeadersOwned && this.currentHeaders != null) {
                this.currentHeaders.release();
            }
            this.releaseAccumulator();
            this.scanner.releaseHeaderScratch();
            this.releaseHeaderEntries();
            this.reset();
        }

        ByteBuf prepareInput(ProtoRcvQueue<ByteBuf> src) {
            if (src == null) {
                throw new NullPointerException("src queue is null.");
            }

            this.finishInput(src);
            if (src.queueSize() <= 1) {
                this.releaseAccumulator();
                ByteBuf first = src.peekMessage();
                return first != null ? first : ByteBuf.EMPTY;
            }

            if (this.accumulator == null || this.accumulatorSource != src || this.accumulator.isFree()) {
                this.releaseAccumulator();
                this.accumulator = ByteBufUtils.queueBuffer(src);
                this.accumulatorSource = src;
            } else {
                this.accumulator.refresh();
            }
            return this.accumulator;
        }

        void finishInput(ProtoRcvQueue<ByteBuf> src) {
            if (this.accumulator != null && !this.accumulator.isFree()) {
                this.accumulator.markReader();
            } else {
                while (src.hasMore()) {
                    ByteBuf first = src.peekMessage();
                    if (first != null && first.readableBytes() > 0) {
                        break;
                    }

                    src.skipMessage(1);
                }
            }
        }

        final void readTransferEncoding(ByteBuf line, int offset, int length) {
            super.readTransferEncoding(line, offset, length, true);
        }

        final boolean readChunkSize(ProtoRcvQueue<ByteBuf> src, int limit) {
            ByteBuf line = this.scanner.readChunkSizeLine(src, limit);
            if (line == null) {
                return false;
            }

            int end = this.scanner.lineFeedIndex();
            try {
                if (end == 0 || line.getUInt8(end - 1) != '\r') {
                    throw new HttpBadRequestException("chunk size line must end with CRLF");
                }

                this.currentChunkSize = this.readChunkSizeValue(line, end - 1, limit);
                this.bytesRead = 0;
                this.chunkSizeReady = true;
                return true;
            } finally {
                this.scanner.consumeFramingLine(line, end + 1);
            }
        }

        private long readChunkSizeValue(ByteBuf line, int length, int limit) {
            long size = 0;
            int pos = 0;
            while (pos < length) {
                int digit = hexValue(line.getUInt8(pos));
                if (digit < 0) {
                    break;
                }
                if (size > (Long.MAX_VALUE - digit) / 16) {
                    throw new HttpBadRequestException("chunk size overflow");
                }

                size = size * 16 + digit;
                pos++;
            }
            if (pos == 0) {
                throw new HttpBadRequestException("invalid chunk size");
            }

            int extensionStart = pos;
            if (length > 0) {
                int last = line.getUInt8(length - 1);
                if (last == ' ' || last == '\t') {
                    // RFC 9112 Section 7.1.1: bare whitespace may only surround the ";" of an
                    // extension, it may not trail the chunk size or the extension.
                    throw new HttpBadRequestException("trailing whitespace after the chunk size");
                }
            }
            while ((pos = HttpHeaderUtils.skipWhitespace(line, pos, length)) < length) {
                if (line.getUInt8(pos++) != ';') {
                    throw new HttpBadRequestException("invalid chunk extension");
                }
                pos = HttpHeaderUtils.inboundParameterEnd(line, pos, length, false);
            }

            if (extensionStart < length) {
                this.countChunkExtensionBytes(length - extensionStart, limit);
            }
            return size;
        }

        protected void countChunkExtensionBytes(int length, int limit) {
            // Only the request decoder applies a cumulative chunk extension limit.
        }

        private static int hexValue(int value) {
            if (value >= '0' && value <= '9') {
                return value - '0';
            }
            if (value >= 'a' && value <= 'f') {
                return value - 'a' + 10;
            }

            return value >= 'A' && value <= 'F' ? value - 'A' + 10 : -1;
        }

        boolean readChunkDelimiter(ByteBuf input) {
            while (input.readableBytes() > 0) {
                int next = input.readUInt8();
                markReaderDeferred(input);
                if (this.chunkDelimiterCR && next == '\n') {
                    this.chunkDelimiterCR = false;
                    this.chunkDelimiterReady = true;
                    return true;
                }
                if (next != '\r' || this.chunkDelimiterCR) {
                    throw new HttpBadRequestException("invalid chunk delimiter");
                }

                this.chunkDelimiterCR = true;
            }
            return false;
        }

        // A borrowed input may still back emitted slices. Only a queue view needs a deferred mark.
        static void markReaderDeferred(ByteBuf input) {
            if (input instanceof QueueByteBuf) {
                ((QueueByteBuf) input).markReaderDeferred();
            }
        }

        void releaseAccumulator() {
            if (this.accumulator == null) {
                this.accumulatorSource = null;
                return;
            }

            if (!this.accumulator.isFree()) {
                this.accumulator.free();
            }
            this.accumulator = null;
            this.accumulatorSource = null;
        }

        void releaseHeaderEntries() {
            HeaderEntryStore entries = this.headerEntries;
            this.headerEntries = null;
            if (entries != null) {
                entries.release();
            }
        }

        boolean hasPendingInitialBytes() {
            return this.scanner.hasPendingFramingLine();
        }
    }

    public static class RequestDecodeState extends DecodeState<HttpRequest> {
        boolean               inputEnded;
        /** RFC 9112 Section 2.2 tolerates a small number of empty lines before the request line. */
        int                   leadingEmptyLines;
        boolean               hostSeen;
        boolean               contentLengthRequired;
        HttpProtocolException pendingError;
        long                  pendingErrorSequence;
        ProtoContext          responseReadContext;
        private int chunkExtensionBytes;

        @Override
        protected void countChunkExtensionBytes(int length, int limit) {
            long total = (long) this.chunkExtensionBytes + length;
            if (total > limit) {
                throw new HttpHeaderTooLargeException("chunk extensions exceed request limit", limit, total);
            }
            this.chunkExtensionBytes = (int) total;
        }

        @Override
        void reset() {
            super.reset();
            this.hostSeen = false;
            this.contentLengthRequired = false;
            this.chunkExtensionBytes = 0;
            this.pendingError = null;
            this.responseReadContext = null;
        }
    }

    public static class ResponseDecodeState extends DecodeState<HttpResponse> {
        /** RFC 9112 Section 2.2 tolerates a small number of empty lines before the status line. */
        int     leadingEmptyLines;
        int     statusPrefixState;
        // EOF belongs to the connection and survives each completed response reset.
        boolean inputEnded;
        boolean bodyForbidden;
        boolean informational;
        boolean tunnel;
        boolean switching;
        private ByteBuf statusPrefix;

        ByteBuf statusPrefix() {
            return this.statusPrefix;
        }

        // The prefix can be published as HTTP/0.9 body content. Its backing array cannot be reused by the scanner.
        void appendStatusPrefix(int value, int maxLength) {
            ByteBuf prefix = this.statusPrefix;
            int pending = prefix == null ? 0 : prefix.readableBytes();
            if (pending >= maxLength) {
                throw new HttpInitialLineTooLongException("HTTP status prefix exceeds line limit", maxLength, (long) pending + 1);
            }

            if (prefix == null || prefix.writableBytes() == 0) {
                int capacity = (int) Math.min(maxLength, Math.max((long) pending + 1, prefix == null ? 64 : (long) prefix.capacity() * 2));
                ByteBuf replacement = ByteBuf.wrap(new byte[capacity], true);
                if (prefix != null) {
                    replacement.writeBuffer(prefix, pending);
                    prefix.release();
                }
                this.statusPrefix = prefix = replacement;
            }
            prefix.writeByte((byte) value);
            prefix.markWriter();
        }

        void startStatusLine() {
            this.scanner.adoptFramingPrefix(this.statusPrefix);
            this.statusPrefix = null;
        }

        void releaseStatusPrefix() {
            ByteBuf prefix = this.statusPrefix;
            this.statusPrefix = null;
            if (prefix != null) {
                prefix.release();
            }
        }

        @Override
        boolean hasPendingInitialBytes() {
            return this.statusPrefix != null || super.hasPendingInitialBytes();
        }

        @Override
        void reset() {
            super.reset();
            this.releaseStatusPrefix();
            this.statusPrefixState = 0;
            this.bodyForbidden = false;
            this.informational = false;
            this.tunnel = false;
            this.switching = false;
        }
    }

    private enum EncodePhase {
        INITIAL,
        HEADERS,
        BODY,
        TRAILERS,
        CLOSE_DELIMITED_END
    }

    public static class EncodeState extends FramingState implements Http1Writer.FieldObserver {
        HttpVersion requestVersion;
        boolean     failed;
        boolean     trailerStarted = false;
        boolean     bodyForbidden;
        boolean     suppressFraming;
        boolean     informational;
        boolean     tunnel;
        boolean     switching;
        boolean     upgradeRequired;
        boolean     partialContent;
        private String partialContentType;
        private String partialContentRange;
        String requiredChallengeField;
        private boolean challengeSeen;
        boolean allowRequired;
        private boolean allowSeen;
        boolean emptyContentResponse;
        private EncodePhase phase = EncodePhase.INITIAL;
        private boolean     request;
        private boolean     hostSeen;
        private boolean     teSeen;
        private boolean     traceRequest;
        private boolean     contentLengthRequired;
        private boolean     optionsRequest;
        private boolean     validContentType;
        private boolean     connectRequest;
        private String      targetAuthority;
        private boolean     closeDelimited;
        private boolean     closeAfterMessage;
        boolean closePending;
        private long writtenBytes;
        private long singletonFields;

        private final List<ByteBuf>                 outputs = new ArrayList<>(4);
        private       ProtoRcvQueueView<HttpObject> pendingInput;
        private       int                           outputIndex;

        void begin(HttpVersion version, boolean request) {
            if (this.phase != EncodePhase.INITIAL) {
                throw new HttpProtocolStateException("new HTTP message before the previous message has ended");
            }

            // INITIAL follows construction or reset. Only terminal flags can survive a mode switch.
            this.failed = false;
            this.closePending = false;
            this.protocolVersion = version;
            this.request = request;
            this.phase = EncodePhase.HEADERS;
        }

        void requireHeaders() {
            if (this.phase != EncodePhase.HEADERS) {
                throw new HttpProtocolStateException("initial HTTP headers outside the header section");
            }
        }

        void beginRequest(HttpRequest request) {
            this.begin(request.protocolVersion(), true);
            this.traceRequest = HttpMethod.TRACE.equals(request.method());
            this.contentLengthRequired = HttpVersion.HTTP_1_0.equals(this.protocolVersion) && HttpMethod.POST.equals(request.method());
            this.optionsRequest = HttpMethod.OPTIONS.equals(request.method());
            this.connectRequest = HttpMethod.CONNECT.equals(request.method());

            String target = request.uri();
            boolean notOriginForm = StringUtils.isNotEmpty(target) && target.charAt(0) != '/';
            if (notOriginForm && !StringUtils.equals(target, "*") && !HttpMethod.CONNECT.equals(request.method())) {
                int start = target.indexOf(':') + 1;
                this.targetAuthority = "";
                if (start > 0 && target.startsWith("//", start)) {
                    start += 2;
                    int end = start;
                    while (end < target.length() && target.charAt(end) != '/' && target.charAt(end) != '?') {
                        if (target.charAt(end) == '@') {
                            start = end + 1;
                        }
                        end++;
                    }
                    this.targetAuthority = target.substring(start, end);
                }
            }
        }

        @Override
        public void fieldEncoded(String name, ByteBuf buffer, int offset, int length) {
            this.singletonFields = HttpHeaderUtils.addSingletonField(this.singletonFields, name, false);
            if (HttpHeaderUtils.usesNegotiationWeights(name)) {
                buffer.markWriter();
                if (!HttpHeaderUtils.hasValidNegotiationWeights(buffer.getString(offset, length, StandardCharsets.ISO_8859_1))) {
                    throw new HttpProtocolStateException("invalid quality value in " + name);
                }
            }

            // Select likely field names by length before comparing their text.
            int nameLength = name.length();
            switch (nameLength) {
                case 2:
                    if (this.request && StringUtils.equalsIgnoreCase(HttpHeaderNames.TE, name)) {
                        buffer.markWriter();
                        HttpHeaderUtils.validateRequestTe(buffer, offset, length);
                        this.teSeen = true;
                    }
                    return;
                case 4:
                    if (!this.request || !StringUtils.equalsIgnoreCase(HttpHeaderNames.HOST, name)) {
                        return;
                    }
                    break;
                case 5:
                    if (this.allowRequired && StringUtils.equalsIgnoreCase(HttpHeaderNames.ALLOW, name)) {
                        this.allowSeen = true;
                    }
                    return;
                case 6:
                    if (this.request && StringUtils.equalsIgnoreCase(HttpHeaderNames.EXPECT, name)) {
                        buffer.markWriter();
                        this.expectContinue |= HttpCharSequences.containsTokenIgnoreCase(buffer, offset, length, "100-continue");
                    }
                    return;
                case 7:
                    if (StringUtils.equalsIgnoreCase(HttpHeaderNames.UPGRADE, name)) {
                        buffer.markWriter();
                        this.readUpgrade(buffer, offset, length, false);
                    } else if (StringUtils.equalsIgnoreCase(HttpHeaderNames.TRAILER, name)) {
                        buffer.markWriter();
                        HttpHeaderUtils.validateTrailerDeclarations(buffer, offset, length);
                    }
                    return;
                case 10:
                    if (StringUtils.equalsIgnoreCase(HttpHeaderNames.CONNECTION, name)) {
                        buffer.markWriter();
                        this.readConnection(buffer, offset, length, true);
                    }
                    return;
                case 12:
                    if ((this.optionsRequest || this.partialContent) && StringUtils.equalsIgnoreCase(HttpHeaderNames.CONTENT_TYPE, name)) {
                        buffer.markWriter();
                        String value = buffer.getString(offset, length, StandardCharsets.ISO_8859_1);
                        if (this.optionsRequest) {
                            this.validContentType = HttpHeaderUtils.validOptionsContentType(value);
                        } else {
                            this.partialContentType = value;
                        }
                    } else if (this.request && StringUtils.equalsIgnoreCase(HttpHeaderNames.MAX_FORWARDS, name)) {
                        buffer.markWriter();
                        String value = buffer.getString(offset, length, StandardCharsets.ISO_8859_1);
                        if (HttpHeaderUtils.normalizeMaxForwards(value) == null) {
                            throw new HttpProtocolStateException("Max-Forwards requires one decimal value");
                        }
                    }
                    return;
                case 13:
                    if (this.partialContent && StringUtils.equalsIgnoreCase(HttpHeaderNames.CONTENT_RANGE, name)) {
                        buffer.markWriter();
                        this.partialContentRange = buffer.getString(offset, length, StandardCharsets.ISO_8859_1);
                    }
                    return;
                case 14:
                    if (!StringUtils.equalsIgnoreCase(HttpHeaderNames.CONTENT_LENGTH, name)) {
                        return;
                    }
                    break;
                case 16:
                case 18:
                    if (this.requiredChallengeField != null && StringUtils.equalsIgnoreCase(this.requiredChallengeField, name)) {
                        buffer.markWriter();
                        String value = buffer.getString(offset, length, StandardCharsets.ISO_8859_1);
                        if (!HttpHeaderUtils.hasValidAuthenticationChallenges(value)) {
                            throw new HttpProtocolStateException("invalid challenge in " + this.requiredChallengeField);
                        }
                        this.challengeSeen = true;
                    }
                    return;
                case 17:
                    if (!StringUtils.equalsIgnoreCase(HttpHeaderNames.TRANSFER_ENCODING, name)) {
                        return;
                    }
                    break;
                default:
                    return;
            }

            buffer.markWriter();
            int end = offset + length;
            while (offset < end && (buffer.getUInt8(offset) == ' ' || buffer.getUInt8(offset) == '\t')) {
                offset++;
            }
            while (end > offset && (buffer.getUInt8(end - 1) == ' ' || buffer.getUInt8(end - 1) == '\t')) {
                end--;
            }

            if (nameLength == HttpHeaderNames.HOST.length()) {
                if (this.hostSeen) {
                    throw new HttpProtocolStateException("multiple Host fields in an outbound request");
                }

                HttpUriUtils.validateHost(buffer, offset, end - offset);
                if (this.targetAuthority != null) {
                    boolean matches = this.targetAuthority.length() == end - offset;
                    for (int i = 0; matches && i < this.targetAuthority.length(); i++) {
                        matches = this.targetAuthority.charAt(i) == buffer.getUInt8(offset + i);
                    }
                    if (!matches) {
                        throw new HttpProtocolStateException("Host does not match the absolute request-target authority");
                    }
                }
                this.hostSeen = true;
            } else if (nameLength == HttpHeaderNames.CONTENT_LENGTH.length()) {
                this.readContentLength(buffer, offset, end - offset);
            } else {
                if (!this.request && HttpVersion.HTTP_1_0.equals(this.requestVersion)) {
                    throw new HttpProtocolStateException("Transfer-Encoding requires an HTTP/1.1 request");
                }
                this.readTransferEncoding(buffer, offset, end - offset, false);
            }
        }

        void finishHeaders() {
            this.requireHeaders();
            if (this.request && HttpVersion.HTTP_1_1.equals(this.protocolVersion) && !this.hostSeen) {
                throw new HttpProtocolStateException("missing Host field in an outbound HTTP/1.1 request");
            }
            if (this.contentLengthRequired && this.contentLength < 0) {
                throw new HttpProtocolStateException("missing Content-Length field in an outbound HTTP/1.0 POST request");
            }
            if (this.traceRequest && this.contentLength > 0) {
                throw new HttpProtocolStateException("TRACE requests must not contain content");
            }

            this.checkOptionsContent(this.contentLength);
            if (this.connectRequest && (this.contentLength > 0 || this.transferEncoding)) {
                throw new HttpProtocolStateException("CONNECT requests must not encode HTTP content");
            }
            if (this.emptyContentResponse && this.contentLength > 0) {
                throw new HttpProtocolStateException("205 responses must not declare nonempty content");
            }
            if (this.upgrade != null && !this.connectionUpgrade) {
                throw new HttpProtocolStateException("Upgrade requires a Connection: upgrade option");
            }
            if (this.upgradeRequired && (this.upgrade == null || !this.upgrade.hasProtocols())) {
                throw new HttpProtocolStateException("426 requires a nonempty Upgrade field");
            }
            if (this.requiredChallengeField != null && !this.challengeSeen) {
                throw new HttpProtocolStateException("missing required " + this.requiredChallengeField + " challenge");
            }
            if (this.allowRequired && !this.allowSeen) {
                throw new HttpProtocolStateException("405 requires an Allow field");
            }
            if (this.partialContent) {
                this.configurePartialContent();
            }
            if (this.teSeen && !this.connectionTe) {
                throw new HttpProtocolStateException("TE requires a Connection: TE option");
            }
            if (this.transferEncoding && !this.chunked && (this.request || this.chunkedSeen)) {
                throw new HttpProtocolStateException("outbound chunked coding must be final");
            }
            if (this.request && this.expectContinue && !this.chunked && this.contentLength <= 0) {
                throw new HttpProtocolStateException("100-continue requires request content");
            }

            boolean responseNeedsFraming = !this.request && !this.bodyForbidden && !this.suppressFraming;
            this.closeDelimited = responseNeedsFraming && !this.chunked && this.contentLength < 0;
            this.phase = EncodePhase.BODY;
        }

        private void configurePartialContent() {
            String boundary = HttpHeaderUtils.partialContentBoundary(this.partialContentType, this.partialContentRange);
            if (boundary != null) {
                if (!this.bodyForbidden && this.contentLength == 0) {
                    throw new HttpProtocolStateException("multipart 206 requires a body");
                }
                return;
            }

            long length = HttpContentRange.parse(this.partialContentRange).length();
            if (this.contentLength >= 0 && !HttpContentRange.matchesLength(length, this.contentLength, true)) {
                throw new HttpProtocolStateException("Content-Length does not match the 206 byte range");
            }
        }

        void beginTrailers(HttpHeaders headers) {
            boolean outsideBodyOrTrailers = (this.phase != EncodePhase.BODY && this.phase != EncodePhase.TRAILERS);
            if (outsideBodyOrTrailers || !this.chunked || this.bodyForbidden) {
                throw new HttpProtocolStateException("trailers require a completed chunked header section");
            }

            HttpHeaderUtils.validateOutgoingTrailer(headers);
            this.singletonFields = HttpHeaderUtils.addSingletonFields(this.singletonFields, headers, false);
            this.checkTraceFields(headers);
            if (this.request && this.expectContinue && this.writtenBytes == 0) {
                throw new HttpProtocolStateException("100-continue requires request content");
            }

            this.phase = EncodePhase.TRAILERS;
        }

        void checkTraceFields(HttpHeaders headers) {
            if (this.traceRequest) {
                headers.forEachHeader((name, value, sensitive) -> {
                    if (sensitive || StringUtils.equalsIgnoreCase(HttpHeaderNames.AUTHORIZATION, name) || StringUtils.equalsIgnoreCase(HttpHeaderNames.PROXY_AUTHORIZATION, name) || StringUtils.equalsIgnoreCase(HttpHeaderNames.COOKIE, name)) {
                        throw new HttpProtocolStateException("TRACE requests must not contain sensitive fields");
                    }
                });
            }
        }

        private void checkOptionsContent(long length) {
            if (this.optionsRequest && length > 0 && !this.validContentType) {
                throw new HttpProtocolStateException("OPTIONS content requires a valid Content-Type");
            }
        }

        void content(HttpContent content) {
            ByteBuf body = content.content();
            int size = body == null ? 0 : body.readableBytes();
            boolean last = content instanceof LastHttpContent;
            if (this.phase != EncodePhase.BODY && !(this.phase == EncodePhase.TRAILERS && last && size == 0)) {
                throw new HttpProtocolStateException("HTTP content outside the body section");
            }
            if (this.traceRequest && size > 0) {
                throw new HttpProtocolStateException("TRACE requests must not contain content");
            }

            this.checkOptionsContent(size);
            if (this.bodyForbidden || this.suppressFraming) {
                return;
            }
            if (this.emptyContentResponse && size > 0) {
                throw new HttpProtocolStateException("205 responses must not contain content");
            }
            if (size > Long.MAX_VALUE - this.writtenBytes) {
                throw new HttpProtocolStateException("HTTP content length overflow");
            }

            long total = this.writtenBytes + size;
            boolean waitingForContinue = this.request && this.expectContinue;
            if (waitingForContinue && last && total == 0) {
                throw new HttpProtocolStateException("100-continue requires request content");
            }

            long expected = this.chunked ? -1 : this.contentLength < 0 && this.request ? 0 : this.contentLength;
            if (expected >= 0) {
                if (total > expected || last && total != expected) {
                    throw new HttpProtocolStateException("HTTP content does not match Content-Length");
                }
            }
            this.writtenBytes = total;
        }

        void finishMessage() {
            boolean close = this.closeDelimited || this.closeAfterMessage;
            this.reset();
            if (close) {
                // A terminal response cannot be followed by another HTTP message on this connection.
                this.phase = EncodePhase.CLOSE_DELIMITED_END;
                this.closePending = true;
            }
        }

        List<ByteBuf> prepareOutputs() {
            this.outputs.clear();
            return this.outputs;
        }

        HttpObject deferInput(ProtoRcvQueue<HttpObject> source, String key) {
            source.drainToQueue(key, 1);
            this.pendingInput = source.queueView(key);
            return this.pendingInput.peekMessage();
        }

        boolean flushOutputs(ProtoSndQueue<ByteBuf> target) {
            if (this.pendingInput == null) {
                return true;
            }

            while (this.outputIndex < this.outputs.size()) {
                if (!target.offerMessage(this.outputs.get(this.outputIndex))) {
                    return false;
                }
                this.outputs.set(this.outputIndex++, null);
            }

            this.outputs.clear();
            this.outputIndex = 0;

            // Keep the source's capacity occupied until all output has transferred ownership.
            this.pendingInput.discard();
            this.pendingInput = null;
            return true;
        }

        private void resetForMode() {
            // Already encoded bytes still precede the new mode's output, including under backpressure.
            boolean failed = this.failed;
            boolean closePending = this.closePending;
            this.reset();
            this.failed = failed;
            this.closePending = closePending;
        }

        private void reset() {
            this.failed = false;
            super.resetFraming();
            this.protocolVersion = null;
            this.requestVersion = null;
            this.phase = EncodePhase.INITIAL;
            this.request = false;
            this.hostSeen = false;
            this.teSeen = false;
            this.traceRequest = false;
            this.contentLengthRequired = false;
            this.optionsRequest = false;
            this.validContentType = false;
            this.connectRequest = false;
            this.targetAuthority = null;
            this.closeDelimited = false;
            this.closeAfterMessage = false;
            this.closePending = false;
            this.writtenBytes = 0;
            this.trailerStarted = false;
            this.singletonFields = 0;
            this.bodyForbidden = false;
            this.suppressFraming = false;
            this.informational = false;
            this.tunnel = false;
            this.switching = false;
            this.upgradeRequired = false;
            this.partialContent = false;
            this.partialContentType = null;
            this.partialContentRange = null;
            this.requiredChallengeField = null;
            this.challengeSeen = false;
            this.allowRequired = false;
            this.allowSeen = false;
            this.emptyContentResponse = false;
        }

        void releaseAndReset() {
            ByteBufUtils.releaseAll(this.outputs);
            this.outputs.clear();
            this.outputIndex = 0;
            if (this.pendingInput != null) {
                this.pendingInput.discard();
                this.pendingInput = null;
            }
            this.reset();
        }
    }

}
