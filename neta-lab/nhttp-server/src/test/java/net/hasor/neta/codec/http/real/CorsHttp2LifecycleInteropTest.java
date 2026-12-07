/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.data.ProtoSndQueueView;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.nhttp.server.cors.CorsConfig;
import net.hasor.nhttp.server.cors.CorsHandler;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.client.HTTP2Client;
import org.eclipse.jetty.http2.frames.DataFrame;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.eclipse.jetty.http2.frames.ResetFrame;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.FuturePromise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

@ParameterizedClass(name = "transport={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("transports")
public class CorsHttp2LifecycleInteropTest {
    public static Collection<Object[]> transports() {
        return Arrays.asList(new Object[] { "TCP" }, new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    private final String transport;

    public CorsHttp2LifecycleInteropTest(String transport) {
        this.transport = transport;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void remoteResetReleasesBackloggedPreflightAndPreservesSibling() throws Throwable {
        verify(false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void localGoawayPreservesPublishedPreflightAndSibling() throws Throwable {
        verify(true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void localResetReleasesBackloggedPreflightAndPreservesSibling() throws Throwable {
        verify(false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetReleasesQueuedInputWhileAnotherStreamBlocksOutput() throws Throwable {
        verify(false, false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void localResetReleasesQueuedInputWithoutAnotherPeerFrame() throws Throwable {
        verify(false, true, true);
    }

    private void verify(boolean goaway, boolean localReset) throws Throwable {
        verify(goaway, localReset, false);
    }

    private void verify(boolean goaway, boolean localReset, boolean queuedReset) throws Throwable {
        NetManager manager = new NetManager();
        HTTP2Client peer = new HTTP2Client();
        InteropTls tls = StringUtils.equals(this.transport, "TCP") ? null : new InteropTls();
        CompletableFuture<Void> firstHeaders = new CompletableFuture<>();
        CompletableFuture<Integer> survivingResponse = new CompletableFuture<>();
        CompletableFuture<Integer> preflightResponse = new CompletableFuture<>();
        CompletableFuture<HttpHeaders> blockedHeaders = new CompletableFuture<>();
        CompletableFuture<Void> afterCancellation = new CompletableFuture<>();
        CompletableFuture<ProtoContext> ready = new CompletableFuture<>();
        CompletableFuture<HttpHeaders> queuedHeaders = new CompletableFuture<>();
        AtomicInteger cancelledDispatches = new AtomicInteger();
        AtomicInteger offeredAfterReset = new AtomicInteger();
        AtomicBoolean accept = new AtomicBoolean(true);
        AtomicLong cancelled = new AtomicLong(-1);

        try {
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), stack -> {
                if (tls != null) {
                    stack.addLast("tls", new SslDuplex(tls.netaConfig(true, "h2")));
                }
                stack.addLast("frames", new Http2FrameDuplex(true));
                stack.addLast("http", new Http2ObjectDuplex(true));
                stack.addLastDecoder("cors", new CorsHandler(CorsConfig.builder().allowAnyOrigin().build()) {
                    @Override
                    public void onInit(String name, int size, ProtoContext context) {
                        ready.complete(context);
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) throws Throwable {
                        ProtoSndQueue<Object> observed = new ObservedQueue(dst, (object, accepted) -> {
                            if (object instanceof LastHttpHeaders fields) {
                                if (!accepted && !accept.get() && StringUtils.equals("*", fields.getString(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN))) {
                                    blockedHeaders.complete(fields);
                                }
                                boolean directCancellation = !goaway && !queuedReset;
                                if (directCancellation && afterCancellation.isDone() && object == blockedHeaders.getNow(null)) {
                                    offeredAfterReset.incrementAndGet();
                                }
                            }
                        });
                        ProtoStatus result = super.onMessage(context, src, observed);
                        if (queuedReset) {
                            src.peekEachMessage(object -> {
                                if (object instanceof HttpHeaders && StringUtils.equals("yes", ((HttpHeaders) object).getString("x-cancelled"))) {
                                    queuedHeaders.complete((HttpHeaders) object);
                                }
                            });
                        }
                        return result;
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) throws Throwable {
                        boolean result = super.onEvent(context, event);
                        Object data = event.getData();
                        if (goaway ? data instanceof Http2GoawayEvent : data instanceof Http2ResetEvent && ((Http2ResetEvent) data).streamId() == cancelled.get()) {
                            afterCancellation.complete(null);
                        }
                        return result;
                    }
                });
                ProtoConfig capacity = new ProtoConfig();
                capacity.setRcvSlotSize(1);
                stack.addLastDecoder("application", capacity, new ProtoHandler<Object, Object>() {
                    private boolean forwardingResponse;

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                        if (!accept.get()) {
                            return ProtoStatus.Next;
                        }

                        while (src.hasMore()) {
                            HttpObject object = (HttpObject) src.takeMessage();
                            if (queuedReset && object.streamId() == cancelled.get()) {
                                if (object instanceof HttpRequest || object instanceof HttpResponse) {
                                    cancelledDispatches.incrementAndGet();
                                }
                                object.release();
                                continue;
                            }
                            if ((goaway || queuedReset) && (object instanceof HttpResponse || this.forwardingResponse)) {
                                this.forwardingResponse = !(object instanceof LastHttpContent);
                                context.sendData(object);
                                continue;
                            }

                            try {
                                if (!goaway && object.streamId() == cancelled.get()) {
                                    continue;
                                }

                                if (object instanceof LastHttpHeaders) {
                                    firstHeaders.complete(null);
                                }
                                if (object instanceof LastHttpContent) {
                                    context.sendData(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ByteBuf.EMPTY).streamId(object.streamId()));
                                }
                            } finally {
                                object.release();
                            }
                        }

                        return ProtoStatus.Next;
                    }
                });
            }, SoConfig.TCP());
            int port = ((InetSocketAddress) listener.getLocalAddr()).getPort();
            SslContextFactory.Client ssl = null;
            if (tls != null) {
                ssl = new SslContextFactory.Client();
                ssl.setSslContext(tls.clientContext);
                ssl.setIncludeProtocols(this.transport);
                ssl.setEndpointIdentificationAlgorithm("HTTPS");
                peer.addBean(ssl);
            }
            peer.setProtocols(List.of("h2"));
            peer.start();
            FuturePromise<Session> connected = new FuturePromise<>();
            peer.connect(ssl, new InetSocketAddress("localhost", port), new Session.Listener.Adapter(), connected);
            Session session = connected.get(5, TimeUnit.SECONDS);
            String uri = (tls == null ? "http" : "https") + "://localhost:" + port + "/cors";
            Stream first = open(session, uri, false, new Stream.Listener.Adapter() {
                private int status;

                @Override
                public void onHeaders(Stream stream, HeadersFrame frame) {
                    this.status = ((MetaData.Response) frame.getMetaData()).getStatus();
                    if (frame.isEndStream()) {
                        survivingResponse.complete(this.status);
                    }
                }

                @Override
                public void onData(Stream stream, DataFrame frame, Callback callback) {
                    callback.succeeded();
                    if (frame.isEndStream()) {
                        survivingResponse.complete(this.status);
                    }
                }

                @Override
                public void onReset(Stream stream, ResetFrame frame) {
                    survivingResponse.completeExceptionally(new AssertionError("accepted sibling reset: " + frame));
                }
            });
            firstHeaders.get(5, TimeUnit.SECONDS);
            accept.set(false);
            Stream second = open(session, uri, true, new Stream.Listener.Adapter() {
                private int status;

                @Override
                public void onHeaders(Stream stream, HeadersFrame frame) {
                    this.status = ((MetaData.Response) frame.getMetaData()).getStatus();
                    if (frame.isEndStream()) {
                        preflightResponse.complete(this.status);
                    }
                }

                @Override
                public void onData(Stream stream, DataFrame frame, Callback callback) {
                    callback.succeeded();
                    if (frame.isEndStream()) {
                        preflightResponse.complete(this.status);
                    }
                }

                @Override
                public void onReset(Stream stream, ResetFrame frame) {
                    preflightResponse.completeExceptionally(new AssertionError("preflight reset: " + frame));
                }
            });
            cancelled.set(second.getId());
            HttpHeaders headers = blockedHeaders.get(5, TimeUnit.SECONDS);
            assertEquals("*", headers.getString(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN));
            Stream resetTarget = second;
            if (queuedReset) {
                HttpFields fields = new HttpFields();
                fields.put("x-cancelled", "yes");
                MetaData.Request request = new MetaData.Request("GET", new HttpURI(uri), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
                FuturePromise<Stream> opened = new FuturePromise<>();
                session.newStream(new HeadersFrame(request, null, true), opened, new Stream.Listener.Adapter());
                resetTarget = opened.get(5, TimeUnit.SECONDS);
                cancelled.set(resetTarget.getId());
                assertEquals(resetTarget.getId(), queuedHeaders.get(5, TimeUnit.SECONDS).streamId());
            }
            ProtoContext context = ready.get(5, TimeUnit.SECONDS);
            if (goaway) {
                context.fireEventSnd(Http2GoawayEvent.class, new Http2GoawayEvent(0, second.getId(), Http2ErrorCode.NO_ERROR, null).remote(false));
            } else if (localReset) {
                context.fireEventSnd(Http2ResetEvent.class, new Http2ResetEvent(resetTarget.getId(), Http2ErrorCode.CANCEL).remote(false));
            } else {
                resetTarget.reset(new ResetFrame(resetTarget.getId(), (int) Http2ErrorCode.CANCEL), Callback.NOOP);
            }
            afterCancellation.get(5, TimeUnit.SECONDS);
            if (queuedReset) {
                assertEquals(0, queuedHeaders.get().headerSize(), "the reset callback releases queued cancelled headers");
            }
            if (goaway || queuedReset) {
                assertEquals("*", headers.getString(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN));
            } else {
                assertEquals(0, headers.headerSize(), "cancelled preflight headers are released");
            }
            accept.set(true);
            TestReceiveEvent.publish(context);
            if (goaway || queuedReset) {
                assertEquals(204, (int) preflightResponse.get(5, TimeUnit.SECONDS));
            }
            assertFalse(context.getChannel().isClose(), "accepted sibling is still active");
            first.data(new DataFrame(first.getId(), ByteBuffer.allocate(0), true), Callback.NOOP);

            assertEquals(200, (int) survivingResponse.get(5, TimeUnit.SECONDS));
            assertEquals(0, cancelledDispatches.get(), "cancelled input must never be dispatched");
            assertEquals(0, offeredAfterReset.get(), "cancelled preflight output must never be offered again");
        } finally {
            try {
                peer.stop();
            } finally {
                manager.shutdown();
            }
        }
    }

    private static Stream open(Session session, String uri, boolean preflight, Stream.Listener listener) throws Exception {
        HttpFields fields = new HttpFields();
        if (preflight) {
            fields.put("origin", "https://example.test");
            fields.put("access-control-request-method", "POST");
        }
        MetaData.Request request = new MetaData.Request(preflight ? "OPTIONS" : "GET", new HttpURI(uri), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
        FuturePromise<Stream> opened = new FuturePromise<>();
        session.newStream(new HeadersFrame(request, null, preflight), opened, listener);
        return opened.get(5, TimeUnit.SECONDS);
    }

    private static final class ObservedQueue implements ProtoSndQueue<Object> {
        private final ProtoSndQueue<Object> delegate;
        private final BiConsumer<Object, Boolean> observer;

        private ObservedQueue(ProtoSndQueue<Object> delegate, BiConsumer<Object, Boolean> observer) {
            this.delegate = delegate;
            this.observer = observer;
        }

        @Override
        public boolean offerMessage(Object message) {
            boolean accepted = this.delegate.offerMessage(message);
            this.observer.accept(message, accepted);
            return accepted;
        }

        @Override
        public boolean offerMessage(Object[] messages) {
            return this.delegate.offerMessage(messages);
        }

        @Override
        public boolean offerMessage(List<Object> messages) {
            return this.delegate.offerMessage(messages);
        }

        @Override
        public boolean offerMessage(ProtoRcvQueue<Object> messages) {
            return this.delegate.offerMessage(messages);
        }

        @Override
        public int slotSize() {
            return this.delegate.slotSize();
        }

        @Override
        public int getCapacity() {
            return this.delegate.getCapacity();
        }

        @Override
        public ProtoSndQueueView<Object> subQueue(String key) {
            return this.delegate.subQueue(key);
        }

        @Override
        public List<String> subKeys() {
            return this.delegate.subKeys();
        }

        @Override
        public boolean hasSub(String key) {
            return this.delegate.hasSub(key);
        }

        public ProtoSndQueue<Object> getDelegate() {
            return this.delegate;
        }

        public BiConsumer<Object, Boolean> getObserver() {
            return this.observer;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof ObservedQueue other
                && java.util.Objects.equals(this.delegate, other.delegate)
                && java.util.Objects.equals(this.observer, other.observer);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.delegate);
            hash = 31 * hash + java.util.Objects.hashCode(this.observer);
            return hash;
        }

        @Override
        public String toString() {
            return "ObservedQueue[delegate=" + this.delegate + ", observer=" + this.observer + "]";
        }
    }
}
