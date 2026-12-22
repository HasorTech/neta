/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.io.Closeable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import net.hasor.cobble.ArrayUtils;
import net.hasor.cobble.function.EConsumer;
import net.hasor.cobble.function.Release;
import net.hasor.cobble.io.IOUtils;
import net.hasor.cobble.ref.Tuple;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.*;
import net.hasor.neta.codec.http.h2.Http2Context;
import net.hasor.neta.codec.http.websocket.WebSocketFrame;

public class AbstractHttpTest {
    protected static ByteBuf ascii(String value) {
        return ByteBuf.wrap(value.getBytes(StandardCharsets.US_ASCII));
    }

    protected static String body(HttpContent content) {
        return content == null || content.content() == null ? null : text(content.content());
    }

    protected static String text(List<ByteBuf> buffer) {
        return text(buffer.toArray(new ByteBuf[0]));
    }

    protected static String text(ByteBuf... buffer) {
        return new String(bytes(buffer), StandardCharsets.US_ASCII);
    }

    protected static String utf8(ByteBuf buffer) {
        return new String(bytes(buffer.retain()), StandardCharsets.UTF_8);
    }

    protected static byte[] bytes(ByteBuf... buffer) {
        ByteBuf buf = ByteBufAllocator.DEFAULT.buffer();
        try {
            for (ByteBuf b : buffer) {
                if (b == null) {
                    continue;
                }

                buf.writeBuffer(b);
                b.free();
            }
            buf.markWriter();

            byte[] bytes = new byte[buf.readableBytes()];
            buf.getBytes(0, bytes, 0, bytes.length);
            return bytes;
        } finally {
            buf.free();
        }
    }

    protected static byte[] concat(byte[]... parts) {
        int total = 0;
        for (byte[] part : parts) {
            total += part.length;
        }
        byte[] result = new byte[total];
        int offset = 0;

        for (byte[] part : parts) {
            System.arraycopy(part, 0, result, offset, part.length);
            offset += part.length;
        }

        return result;
    }

    protected static void free(Iterable<?> messages) {
        if (messages == null) {
            return;
        }
        for (Object message : messages) {
            if (message instanceof Closeable) {
                IOUtils.closeQuietly((Closeable) message);
            } else if (message instanceof ByteBuf) {
                ((ByteBuf) message).release();
            } else if (message instanceof HttpEvent) {
                ((HttpEvent) message).release();
            } else if (message instanceof Release) {
                ((Release) message).release();
            }
        }
    }

    protected static boolean containsEvent(Iterable<Class<?>> eventTypes, Class<?> targetType) {
        for (Class<?> eventType : eventTypes) {
            if (targetType.equals(eventType)) {
                return true;
            }
        }
        return false;
    }

    protected static FullHttpRequest emptyFullRequestGet(HttpMethod method, String uri) {
        return new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, method, uri);
    }

    protected static FullHttpRequest postRequest(String uri, String bodyText) {
        byte[] data = bodyText.getBytes(StandardCharsets.UTF_8);
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, uri, ByteBuf.wrap(data));
        request.scheme("https");
        request.setHeader(HttpHeaderNames.CONTENT_LENGTH, String.valueOf(data.length));
        request.setHeader(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=utf-8");
        return request;
    }

    protected static FullHttpResponse textResponse(long streamId, String bodyText) {
        byte[] data = bodyText.getBytes(StandardCharsets.UTF_8);
        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ByteBuf.wrap(data));
        response.streamId(streamId);
        response.setHeader(HttpHeaderNames.CONTENT_LENGTH, String.valueOf(data.length));
        response.setHeader(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=utf-8");
        return response;
    }

    protected static HttpHeaders joinHeaders(Class<?> type, Tuple... header) {
        DefaultHttpHeaders headers;
        if (type.isAssignableFrom(DefaultLastHttpHeaders.class)) {
            headers = new DefaultLastHttpHeaders();
        } else if (type.isAssignableFrom(DefaultHttpHeaders.class)) {
            headers = new DefaultHttpHeaders();
        } else if (type.isAssignableFrom(DefaultTrailerHttpHeaders.class)) {
            headers = new DefaultTrailerHttpHeaders();
        } else {
            throw new IllegalArgumentException("type must be DefaultHttpHeaders or DefaultLastHttpHeaders or DefaultTrailerHttpHeaders");
        }

        for (Tuple part : header) {
            headers.addHeader(part.getArg0(), part.getArg1());
        }

        return headers;
    }

    protected static HttpHeaders headers(String... pairs) {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        for (int i = 0; i < pairs.length; i += 2) {
            headers.addHeader(pairs[i], pairs[i + 1]);
        }

        return headers;
    }

    protected static List<HttpObject> castHttpObjects(List<?> messages) {
        List<HttpObject> result = new ArrayList<HttpObject>(messages.size());
        for (Object item : messages) {
            result.add((HttpObject) item);
        }

        return result;
    }

    protected static HttpByteBuf httpByteBuf(byte[] data) {
        return new DefaultHttpByteBuf(ByteBuf.wrap(data));
    }

    protected <T> List<T> receiveAndOutBound(VirtualPipe pipe, Object... messages) {
        if (ArrayUtils.isNotEmpty(messages)) {
            pipe.channel().receiveData(messages);
        }
        return drainQueue(pipe.channelOutbound());
    }

    protected <T> List<T> receiveAndIntBound(VirtualPipe pipe, Object... messages) {
        if (ArrayUtils.isNotEmpty(messages)) {
            pipe.channel().receiveData(messages);
        }
        return drainQueue(pipe.channelInbound());
    }

    protected <T extends Throwable> List<T> receiveAndIntError(VirtualPipe pipe, Object... messages) {
        if (ArrayUtils.isNotEmpty(messages)) {
            pipe.channel().receiveData(messages);
        }
        return drainQueue(pipe.channelInboundErrors());
    }

    protected <T> List<T> sendAndOutBound(VirtualPipe pipe, Object... messages) throws Throwable {
        if (messages != null) {
            for (Object message : messages) {
                pipe.channel().sendData(message).get();
            }
        }
        return drainQueue(pipe.channelOutbound());
    }

    protected List<HttpObject> clientSendRequestObjects(VirtualPipe pipe, HttpObject... messages) throws Throwable {
        for (HttpObject message : messages) {
            pipe.client().sendData(message).get();
        }
        waitUntil(() -> !pipe.serverInbound().isEmpty() || !pipe.serverInboundErrors().isEmpty() || !pipe.clientOutboundErrors().isEmpty(), 200L);
        List<HttpObject> result = new ArrayList<>();
        for (Object item : drainQueue(pipe.serverInbound())) {
            result.add((HttpObject) item);
        }

        return result;
    }

    protected List<HttpObject> serverSendResponseObjects(VirtualPipe pipe, HttpObject... messages) throws Throwable {
        for (HttpObject message : messages) {
            pipe.server().sendData(message).get();
        }
        waitUntil(() -> !pipe.clientInbound().isEmpty() || !pipe.clientInboundErrors().isEmpty() || !pipe.serverOutboundErrors().isEmpty(), 200L);
        List<HttpObject> result = new ArrayList<>();
        for (Object item : drainQueue(pipe.clientInbound())) {
            result.add((HttpObject) item);
        }

        return result;
    }

    /** Advances a response-decoder fixture through its normal outbound request path. */
    protected void prepareHttp2ResponseDecoder(VirtualPipe pipe, long stream, HttpMethod method, String uri) throws Throwable {
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, method, uri);
        request.scheme("https");
        request.streamId(stream);
        request.addHeader("host", "example.com");
        free(sendAndOutBound(pipe, request));
    }

    protected void acceptH2cUpgrade(VirtualPipe pipe) {
        pipe.channel().findProtoContext(Http2Context.class).openH2cUpgradeStream(1);
    }

    protected void autoCloseNeta(EConsumer<NetManager, Throwable> consumer) throws Throwable {
        NetManager neta = new NetManager();
        try {
            consumer.eAccept(neta);
        } finally {
            neta.shutdown();
        }
    }

    protected VirtualPipe openVirtualPipe(NetManager neta, ProtoInitializer clientInit, ProtoInitializer serverInit) throws Throwable {
        return openVirtualPipe(neta, clientInit, serverInit, VrtTransfer.duplicate());
    }

    protected VirtualPipe openVirtualPipe(NetManager neta, ProtoInitializer clientInit, ProtoInitializer serverInit, VrtTransferHandler transferHandler) throws Throwable {
        PipeEndpoint client = new PipeEndpoint(neta, 1, clientInit, VrtSoConfig.asClient());
        PipeEndpoint server = new PipeEndpoint(neta, 2, serverInit, VrtSoConfig.asServer());

        VrtTransfer transfer = new VrtTransfer(neta);
        VrtTransferHandler handler = transferHandler == null ? VrtTransfer.duplicate() : transferHandler;
        transfer.linkTo(client.channel, server.channel, handler);
        transfer.linkTo(server.channel, client.channel, handler);

        client.channel.subscribe(PlayLoad::isInbound, d -> client.inbound.offer(d.getData()));
        server.channel.subscribe(PlayLoad::isInbound, d -> server.inbound.offer(d.getData()));
        client.observeErrors();
        server.observeErrors();
        return new VirtualPipe(client, server);
    }

    protected VirtualPipe openVirtualPipe(NetManager neta, ProtoInitializer initializer, VrtSoConfig config) throws Throwable {
        PipeEndpoint local = new PipeEndpoint(neta, 1, initializer, config);
        Queue<Object> outbound = new ConcurrentLinkedQueue<>();
        local.channel.subscribe(PlayLoad::isInbound, d -> {
            if (d.getData() != null) {
                local.inbound.offer(d.getData());
            }
        });

        // A standalone pipe owns its output snapshots until the test drains them.
        local.channel.subscribe(PlayLoad::isOutbound, d -> {
            Object message = d.getData();
            if (message instanceof ByteBuf) {
                outbound.offer(((ByteBuf) message).retain());
            } else if (message != null) {
                outbound.offer(snapshotOutbound(message));
            }
        });
        local.observeErrors();
        return new VirtualPipe(local, outbound);
    }

    private Object snapshotOutbound(Object outbound) {
        if (outbound instanceof WebSocketFrame) {
            return snapshotWebSocketFrame((WebSocketFrame) outbound);
        }
        if (outbound instanceof FullHttpResponse) {
            return snapshotFullHttpResponse((FullHttpResponse) outbound);
        }
        if (outbound instanceof FullHttpRequest) {
            return snapshotFullHttpRequest((FullHttpRequest) outbound);
        }
        if (outbound instanceof HttpResponse) {
            return snapshotHttpResponse((HttpResponse) outbound);
        }
        if (outbound instanceof HttpRequest) {
            return snapshotHttpRequest((HttpRequest) outbound);
        }
        if (outbound instanceof LastHttpHeaders) {
            return snapshotLastHttpHeaders((LastHttpHeaders) outbound);
        }
        if (outbound instanceof HttpHeaders) {
            return snapshotHttpHeaders((HttpHeaders) outbound);
        }
        if (outbound instanceof LastHttpContent) {
            return snapshotLastHttpContent((LastHttpContent) outbound);
        }
        if (outbound instanceof HttpContent) {
            return snapshotHttpContent((HttpContent) outbound);
        }
        if (outbound instanceof HttpByteBuf) {
            return snapshotHttpByteBuf((HttpByteBuf) outbound);
        }

        return outbound;
    }

    private DefaultHttpRequest snapshotHttpRequest(HttpRequest request) {
        DefaultHttpRequest copy = new DefaultHttpRequest(request.protocolVersion(), request.method(), request.uri());
        return inheritHttpObjectState(copy, request);
    }

    private DefaultHttpResponse snapshotHttpResponse(HttpResponse response) {
        DefaultHttpResponse copy = new DefaultHttpResponse(response.protocolVersion(), response.status());
        return inheritHttpObjectState(copy, response);
    }

    private DefaultHttpHeaders snapshotHttpHeaders(HttpHeaders headers) {
        DefaultHttpHeaders copy = new DefaultHttpHeaders();
        copy.appendHeaders(headers);
        return inheritHttpObjectState(copy, headers);
    }

    private DefaultLastHttpHeaders snapshotLastHttpHeaders(LastHttpHeaders headers) {
        DefaultLastHttpHeaders copy = new DefaultLastHttpHeaders(headers);
        return inheritHttpObjectState(copy, headers);
    }

    private DefaultHttpContent snapshotHttpContent(HttpContent content) {
        DefaultHttpContent copy = new DefaultHttpContent(retainContent(content.content()));
        return inheritHttpObjectState(copy, content);
    }

    private DefaultLastHttpContent snapshotLastHttpContent(LastHttpContent content) {
        DefaultLastHttpContent copy = new DefaultLastHttpContent(retainContent(content.content()));
        return inheritHttpObjectState(copy, content);
    }

    private DefaultHttpByteBuf snapshotHttpByteBuf(HttpByteBuf content) {
        DefaultHttpByteBuf copy = new DefaultHttpByteBuf(retainContent(content.content()), content.streamId());
        return inheritHttpObjectState(copy, content);
    }

    private WebSocketFrame snapshotWebSocketFrame(WebSocketFrame frame) {
        ByteBuf content = frame.content();
        byte[] maskKey = frame.maskingKey();
        byte[] maskCopy = null;
        if (ArrayUtils.isNotEmpty(maskKey)) {
            maskCopy = new byte[maskKey.length];
            System.arraycopy(maskKey, 0, maskCopy, 0, maskKey.length);
        }

        WebSocketFrame copy = WebSocketFrame.create(frame.opcode(), frame.isFinalFragment(), frame.isRsv1(), frame.isRsv2(), frame.isRsv3(), frame.isMasked(), maskCopy, retainContent(content), frame.payloadLength());
        return inheritHttpObjectState(copy, frame);
    }

    private DefaultFullHttpRequest snapshotFullHttpRequest(FullHttpRequest request) {
        DefaultFullHttpRequest copy = new DefaultFullHttpRequest(request.protocolVersion(), request.method(), request.uri(), retainContent(request.content()));
        copy.appendHeaders(request);
        if (request.hasTrailingHeaders()) {
            copy.trailingHeaders().appendHeaders(request.trailingHeaders());
        }
        return inheritHttpObjectState(copy, request);
    }

    private DefaultFullHttpResponse snapshotFullHttpResponse(FullHttpResponse response) {
        DefaultFullHttpResponse copy = new DefaultFullHttpResponse(response.protocolVersion(), response.status(), retainContent(response.content()));
        copy.appendHeaders(response);
        if (response.hasTrailingHeaders()) {
            copy.trailingHeaders().appendHeaders(response.trailingHeaders());
        }
        return inheritHttpObjectState(copy, response);
    }

    private ByteBuf retainContent(ByteBuf content) {
        return content == null ? ByteBuf.EMPTY : content.retain();
    }

    private <T extends HttpObject> T inheritHttpObjectState(T target, HttpObject source) {
        target.streamId(source.streamId());
        if (source.isBad()) {
            target.markBad(source.badReason());
        }
        return target;
    }

    protected static boolean waitUntil(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(1L, timeoutMs));
        long pauseMs = 1L;

        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }

            // Observe short async completions promptly without busy-polling long waits.
            Thread.sleep(pauseMs);
            pauseMs = Math.min(10L, pauseMs * 2L);
        }

        return condition.getAsBoolean();
    }

    @SuppressWarnings("unchecked")
    protected <T> List<T> drainQueue(Queue<?> queue) {
        List<T> result = new ArrayList<>(queue.size());
        while (!queue.isEmpty()) {
            result.add((T) queue.poll());
        }

        return result;
    }

    private static final class PipeEndpoint {
        private final VrtChannel       channel;
        private final Queue<Object>    inbound        = new ConcurrentLinkedQueue<>();
        private final Queue<Throwable> inboundErrors  = new ConcurrentLinkedQueue<>();
        private final Queue<Throwable> outboundErrors = new ConcurrentLinkedQueue<>();
        private final Queue<SoEvent>   events         = new ConcurrentLinkedQueue<>();

        private PipeEndpoint(NetManager neta, int port, ProtoInitializer initializer, VrtSoConfig config) throws Throwable {
            this.channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(port), attachEventCollector(initializer, this.events), config);
        }

        private void observeErrors() {
            this.channel.subscribe(d -> d.isInbound() && !d.isSuccess(), d -> this.inboundErrors.offer(d.getError()));
            this.channel.subscribe(d -> d.isOutbound() && !d.isSuccess(), d -> this.outboundErrors.offer(d.getError()));
        }
    }

    protected static final class VirtualPipe {
        private final PipeEndpoint  local;
        private final Queue<Object> outbound;
        private final PipeEndpoint  client;
        private final PipeEndpoint  server;

        private VirtualPipe(PipeEndpoint local, Queue<Object> outbound) {
            this.local = local;
            this.outbound = outbound;
            this.client = null;
            this.server = null;
        }

        private VirtualPipe(PipeEndpoint client, PipeEndpoint server) {
            this.local = null;
            this.outbound = null;
            this.client = client;
            this.server = server;
        }

        // A blocked transport write and a slow asynchronous subscriber have different lifetimes.
        public VrtTransfer interceptWrite(java.util.function.Predicate<PlayLoad> filter, PlayLoadListener listener) throws Exception {
            NetManager manager = this.channel().getContext().getNetManager();
            VrtTransfer transfer = new VrtTransfer(manager);
            VrtChannel sink = (VrtChannel) manager.connectSync(new VrtSocketAddress(3), ctx -> {
            }, VrtSoConfig.asServer());
            transfer.linkTo(this.channel(), sink, (source, target) -> {
                while (source.hasMore()) {
                    PlayLoad fragment = source.takeMessage();
                    try {
                        if (filter.test(fragment)) {
                            listener.onEvent(fragment);
                        }
                    } finally {
                        if (fragment.getData() instanceof ByteBuf copy) {
                            copy.release();
                        }
                    }
                }
            });
            return transfer;
        }

        private static void awaitDelivery(PipeEndpoint endpoint) {
            if (endpoint != null) {
                endpoint.channel.whenEventsDelivered().orTimeout(5, TimeUnit.SECONDS).join();
            }
        }

        public VrtChannel client() {
            return this.client == null ? null : this.client.channel;
        }

        public Queue<Object> clientInbound() {
            awaitDelivery(this.client);
            return this.client == null ? null : this.client.inbound;
        }

        public Queue<Throwable> clientInboundErrors() {
            awaitDelivery(this.client);
            return this.client == null ? null : this.client.inboundErrors;
        }

        public Queue<Throwable> clientOutboundErrors() {
            awaitDelivery(this.client);
            return this.client == null ? null : this.client.outboundErrors;
        }

        public Queue<SoEvent> clientEvents() {
            awaitDelivery(this.client);
            return this.client == null ? null : this.client.events;
        }

        public VrtChannel server() {
            return this.server == null ? null : this.server.channel;
        }

        public Queue<Object> serverInbound() {
            awaitDelivery(this.server);
            return this.server == null ? null : this.server.inbound;
        }

        public Queue<Throwable> serverInboundErrors() {
            awaitDelivery(this.server);
            return this.server == null ? null : this.server.inboundErrors;
        }

        public Queue<Throwable> serverOutboundErrors() {
            awaitDelivery(this.server);
            return this.server == null ? null : this.server.outboundErrors;
        }

        public Queue<SoEvent> serverEvents() {
            awaitDelivery(this.server);
            return this.server == null ? null : this.server.events;
        }

        public VrtChannel channel() {
            return this.local == null ? null : this.local.channel;
        }

        public Queue<Object> channelInbound() {
            awaitDelivery(this.local);
            return this.local == null ? null : this.local.inbound;
        }

        public Queue<Object> channelOutbound() {
            awaitDelivery(this.local);
            return this.outbound;
        }

        public Queue<Throwable> channelInboundErrors() {
            awaitDelivery(this.local);
            return this.local == null ? null : this.local.inboundErrors;
        }

        public Queue<Throwable> channelOutboundErrors() {
            awaitDelivery(this.local);
            return this.local == null ? null : this.local.outboundErrors;
        }

        public Queue<SoEvent> channelEvents() {
            awaitDelivery(this.local);
            return this.local == null ? null : this.local.events;
        }
    }

    private record EventCollectDuplex(Queue<SoEvent> events) implements ProtoDuplex<Object, Object, Object, Object> {

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
            this.events.offer(event);
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<Object> rcvUp, ProtoSndQueue<Object> rcvDown, ProtoRcvQueue<Object> sndUp, ProtoSndQueue<Object> sndDown) {
            if (isRcv) {
                while (rcvUp.hasMore()) {
                    rcvDown.offerMessage(rcvUp.takeMessage());
                }
            } else {
                while (sndUp.hasMore()) {
                    sndDown.offerMessage(sndUp.takeMessage());
                }
            }
            return ProtoStatus.Next;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof EventCollectDuplex other && Objects.equals(this.events, other.events);
        }

        @Override
        public String toString() {
            return "EventCollectDuplex[events=" + this.events + "]";
        }
    }

    private static ProtoInitializer attachEventCollector(ProtoInitializer initializer, Queue<SoEvent> events) {
        return ctx -> {
            if (initializer != null) {
                initializer.config(ctx);
            }
            ctx.addLast("__test-user-event-collector__", new EventCollectDuplex(events));
        };
    }

    protected abstract static class ThroughProtoHandler<T> implements ProtoHandler<T, T> {
        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<T> src, ProtoSndQueue<T> dst) throws Throwable {
            while (src.hasMore()) {
                dst.offerMessage(src.takeMessage());
            }
            return ProtoStatus.Next;
        }
    }
}
