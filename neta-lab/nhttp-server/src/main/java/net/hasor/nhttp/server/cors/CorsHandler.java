/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.cors;
import java.util.*;
import net.hasor.cobble.CollectionUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;

/**
 * Pipeline handler that provides CORS (Cross-Origin Resource Sharing) support.
 * <h3>How It Works</h3>
 * This handler accepts a staged {@link HttpObject} request stream rather than requiring the upstream
 * side to aggregate the whole request into a single object first.
 * It buffers the request line and header-stage objects for each stream and waits until
 * {@link LastHttpHeaders} arrives before deciding whether to:
 * <ul>
 *   <li><strong>Preflight Request</strong> ({@code OPTIONS} + {@code Access-Control-Request-Method}):
 *       emit a streaming {@code 204 No Content} response, namely
 *       {@link DefaultHttpResponse} + {@link DefaultLastHttpHeaders} + {@link DefaultLastHttpContent}。
 *       When the current origin satisfies the configuration, CORS headers are added to the response headers.
 *       The original request will not continue downstream.</li>
 *   <li><strong>Regular Request</strong>:
 *       once the header stage has been fully examined, the request objects continue downstream unchanged.
 *       This handler does not reject origins and does not add simple-request CORS headers to the eventual
 *       business response.</li>
 *   <li><strong>CORS Disabled Configuration</strong>:
 *       the request is passed through unchanged.</li>
 * </ul>
 * <h3>Usage Example</h3>
 * <pre>
 *   CorsConfig config = CorsConfig.builder()
 *       .allowOrigins("https://example.com")
 *       .allowMethods("GET", "POST")
 *       .allowHeaders("Content-Type", "Authorization")
 *       .allowCredentials(true)
 *       .maxAge(3600)
 *       .build();
 *   ProtoInitializer init = ctx -> {
 *       ctx.addLastDecoder("frame",   new HttpRequestDecoder());
 *       ctx.addLastDecoder("cors",    new CorsHandler(config));
 *       ctx.addLastEncoder("enc",     new HttpResponseEncoder());
 *   };
 *   netManager.subscribe(payload -> {
 *       Object msg = payload.getData();
 *       // Preflight responses are emitted directly as HttpResponse / LastHttpHeaders / LastHttpContent
 *       // Regular requests continue downstream as the original HttpObject stream
 *   });
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-18
 * @see CorsConfig
 * @see CorsUtil
 */
public class CorsHandler implements ProtoHandler<HttpObject, Object> {
    private static final String                    CANCELLED_INPUT = CorsHandler.class.getName() + ".cancelled";
    private final        CorsConfig                config;
    private final        Map<Long, StreamState>    streamState     = new HashMap<>();
    // Drain the current decision before consuming more input, including when only one slot is available.
    private final        ArrayDeque<HttpObject>    pendingOutput   = new ArrayDeque<>();
    private              ProtoRcvQueue<HttpObject> receiveQueue;
    private              Set<Long>                 pendingResets;
    private              boolean                   inputClosing;

    /**
     * Creates a new {@code CorsHandler} with the given configuration.
     * @param config the CORS configuration, which must not be {@code null}
     */
    public CorsHandler(CorsConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        this.config = config;
    }

    /** Returns the CORS configuration used by the current handler. */
    public CorsConfig config() {
        return config;
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) throws Throwable {
        if (event.getData() instanceof SoInputCloseEvent) {
            ((SoInputCloseEvent) event.getData()).defer();
            this.inputClosing = true;
            return false;
        }

        if (event.getData() instanceof Http2ResetEvent reset) {
            if (reset.streamId() <= 0 || reset.isRemote() && reset.isResponseComplete()) {
                return true;
            }

            this.cancelStream(reset.streamId());
        }
        return true;
    }

    private void cancelStream(long streamId) {
        ProtoRcvQueue<HttpObject> input = this.receiveQueue;
        if (input == null) {
            // The first receive callback will have the input queue.
            if (this.pendingResets == null) {
                this.pendingResets = new HashSet<>();
            }
            this.pendingResets.add(streamId);
        } else {
            input.drainToQueue(CANCELLED_INPUT, object -> object != null && object.streamId() == streamId);
        }

        try {
            removeState(streamId);
            Iterator<HttpObject> pending = this.pendingOutput.iterator();
            while (pending.hasNext()) {
                HttpObject object = pending.next();
                if (object.streamId() == streamId) {
                    pending.remove();
                    object.release();
                }
            }
        } finally {
            if (input != null) {
                input.discard(CANCELLED_INPUT);
            }
        }
    }

    /**
     * Processes staged HTTP requests and generates a preflight response or passes the request through as needed.
     */
    private ProtoStatus processMessage(ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
        if (CollectionUtils.isNotEmpty(this.pendingResets)) {
            src.drainToQueue(CANCELLED_INPUT, object -> object != null && this.pendingResets.contains(object.streamId()));
            // Clear before release callbacks can publish another reset. Keep no closed-stream history.
            this.pendingResets.clear();
            src.discard(CANCELLED_INPUT);
        }

        if (!src.hasMore() && this.pendingOutput.isEmpty()) {
            return ProtoStatus.Stop;
        }
        if (!drainOutput(dst)) {
            return ProtoStatus.Next;
        }

        while (src.hasMore()) {
            HttpObject peek = src.peekMessage();
            if (peek == null) {
                src.skipMessage(1);
                continue;
            }

            HttpObject object = src.takeMessage();
            if (object == null) {
                continue;
            }

            processObject(object);
            if (!drainOutput(dst)) {
                return ProtoStatus.Next;
            }
        }

        return ProtoStatus.Next;
    }

    private boolean drainOutput(ProtoSndQueue<Object> dst) {
        while (!this.pendingOutput.isEmpty()) {
            if (!dst.offerMessage(this.pendingOutput.peekFirst())) {
                return false;
            }
            this.pendingOutput.removeFirst();
        }
        return true;
    }

    private void processObject(HttpObject object) {
        long streamId = object.streamId();
        StreamState state = this.streamState.get(streamId);

        if (state != null && state.discarding) {
            discardObject(state, object);
            return;
        }

        if (object instanceof HttpRequest) {
            if (state != null) {
                flushBufferedRequest(state);
            }
            state = new StreamState((HttpRequest) object);
            this.streamState.put(streamId, state);
            state.buffered.add(object);
        } else if (state != null && !state.headerPhaseFinished) {
            state.buffered.add(object);
        } else {
            this.pendingOutput.addLast(object);
            return;
        }

        if (object instanceof HttpHeaders) {
            state.requestHeaders.appendHeaders((HttpHeaders) object);
        }

        if (object instanceof LastHttpHeaders) {
            state.headerPhaseFinished = true;
            if (shouldHandlePreflight(state)) {
                emitPreflightResponse(state);
                releaseBufferedRequest(state);
                if (object instanceof LastHttpContent) {
                    removeState(state.streamId);
                } else {
                    state.discarding = true;
                }
                return;
            }

            flushBufferedRequest(state);
        }
    }

    private boolean shouldHandlePreflight(StreamState state) {
        if (!this.config.isEnabled()) {
            return false;
        }

        String origin = CorsUtil.getOrigin(state.requestHeaders);
        if (StringUtils.isBlank(origin)) {
            return false;
        }

        return CorsUtil.isPreflightRequest(state.requestLine, state.requestHeaders);
    }

    private void emitPreflightResponse(StreamState state) {
        DefaultHttpResponse response = new DefaultHttpResponse(state.requestLine.protocolVersion(), HttpStatus.NO_CONTENT);
        DefaultLastHttpHeaders responseHeaders = new DefaultLastHttpHeaders();
        DefaultLastHttpContent responseContent = new DefaultLastHttpContent(ByteBuf.EMPTY);

        response.streamId(state.streamId);
        responseHeaders.streamId(state.streamId);
        responseContent.streamId(state.streamId);
        CorsUtil.applyPreflightCorsHeaders(state.requestLine, state.requestHeaders, responseHeaders, this.config);

        this.pendingOutput.addLast(response);
        this.pendingOutput.addLast(responseHeaders);
        this.pendingOutput.addLast(responseContent);
    }

    private void flushBufferedRequest(StreamState state) {
        if (!state.buffered.isEmpty()) {
            for (HttpObject object : state.buffered) {
                this.pendingOutput.addLast(object);
            }
            state.buffered.clear();
        }
        removeState(state.streamId);
    }

    private void discardObject(StreamState state, HttpObject object) {
        object.release();
        if (object instanceof LastHttpContent) {
            removeState(state.streamId);
        }
    }

    private void releaseBufferedRequest(StreamState state) {
        for (HttpObject object : state.buffered) {
            object.release();
        }
        state.buffered.clear();
    }

    private void removeState(long streamId) {
        StreamState removed = this.streamState.remove(streamId);
        if (removed != null) {
            releaseBufferedRequest(removed);
            removed.requestHeaders.release();
        }
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) throws Throwable {
        this.receiveQueue = src;
        if (!this.inputClosing) {
            return this.processMessage(src, dst);
        }

        this.processMessage(src, dst);
        if (src.hasMore() || !this.pendingOutput.isEmpty()) {
            return ProtoStatus.Next;
        }
        if (!this.streamState.isEmpty()) {
            this.onClose(context);
            throw new SoInputCloseException("Unfinished CORS request at end of input");
        }

        context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
        return ProtoStatus.Next;
    }

    @Override
    public void onClose(ProtoContext context) {
        this.receiveQueue = null;
        this.pendingResets = null;
        HttpObject object;
        while ((object = this.pendingOutput.pollFirst()) != null) {
            object.release();
        }
        for (StreamState state : this.streamState.values()) {
            releaseBufferedRequest(state);
            state.requestHeaders.release();
        }
        this.streamState.clear();
    }

    private static final class StreamState {
        private final long               streamId;
        private final HttpRequest        requestLine;
        private final DefaultHttpHeaders requestHeaders = new DefaultHttpHeaders();
        private final List<HttpObject>   buffered       = new ArrayList<>();
        private       boolean            headerPhaseFinished;
        private       boolean            discarding;

        private StreamState(HttpRequest requestLine) {
            this.streamId = requestLine.streamId();
            this.requestLine = requestLine;
            this.requestHeaders.streamId(this.streamId);
        }
    }
}
