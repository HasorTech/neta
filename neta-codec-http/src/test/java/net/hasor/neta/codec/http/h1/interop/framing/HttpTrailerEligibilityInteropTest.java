/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.framing;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2ErrorCode;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import okhttp3.*;
import okhttp3.internal.http2.ErrorCode;
import okhttp3.internal.http2.StreamResetException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "h2={0},transport={1},staged={2},oneSlot={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpTrailerEligibilityInteropTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean h2 : new boolean[] { false, true }) {
            for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
                for (boolean staged : new boolean[] { false, true }) {
                    for (boolean oneSlot : new boolean[] { false, true })
                        result.add(new Object[] { h2, transport, staged, oneSlot });
                }
            }
        }

        return result;
    }

    private final boolean h2;
    private final String  transport;
    private final boolean staged;
    private final boolean oneSlot;

    public HttpTrailerEligibilityInteropTest(boolean h2, String transport, boolean staged, boolean oneSlot) {
        this.h2 = h2;
        this.transport = transport;
        this.staged = staged;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerObservesFailureWithoutAcceptingAnIllegalTrailerAndCanContinue() throws Exception {
        exercise(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerObservesDuplicateSingletonRejectionAndCanContinue() throws Exception {
        exercise(true);
    }

    private void exercise(boolean duplicate) throws Exception {
        InteropTls tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
        HttpVersion version = h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
        NetManager manager = new NetManager();
        Set<Long> connections = ConcurrentHashMap.newKeySet();
        LinkedBlockingQueue<Future<?>> sends = new LinkedBlockingQueue<>();
        CompletableFuture<Throwable> outboundRejection = new CompletableFuture<>();
        LinkedBlockingQueue<Http2ResetEvent> resets = new LinkedBlockingQueue<>();
        ConcurrentLinkedQueue<ByteBuf> bodies = new ConcurrentLinkedQueue<>();
        CompletableFuture<Runnable> heldReply = new CompletableFuture<>();
        CompletableFuture<String> heldResult = new CompletableFuture<>();
        OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).readTimeout(5, TimeUnit.SECONDS);
        if (tls != null) {
            builder.sslSocketFactory(tls.clientContext.getSocketFactory(), tls.trustManager);
            builder.connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(TlsVersion.forJavaName(transport)).build()));
        }
        builder.protocols(h2 ? (tls == null ? List.of(Protocol.H2_PRIOR_KNOWLEDGE) : List.of(Protocol.HTTP_2, Protocol.HTTP_1_1)) : List.of(Protocol.HTTP_1_1));
        OkHttpClient client = builder.build();
        try {
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                if (tls != null) {
                    SslConfig config = tls.netaConfig(true, h2 ? "h2" : "http/1.1");
                    config.setProtocols(new String[] { transport });
                    ctx.addLast("tls", limits, new SslDuplex(config));
                }
                if (h2) {
                    ctx.addLast("frames", limits, new Http2FrameDuplex(true));
                    ctx.addLast("objects", limits, new Http2ObjectDuplex(true));
                } else {
                    ctx.addLast("http", limits, new HttpServerDuplex());
                }
                ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                ctx.addLastDecoder("application", limits, new ProtoHandler<HttpObject, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            FullHttpRequest request = (FullHttpRequest) src.takeMessage();
                            try {
                                assertFalse(request.isBad());
                                if (tls != null) {
                                    assertEquals(transport, context.context(SslContext.class).getProtocol());
                                }
                                connections.add(context.getChannel().getChannelId());
                                if (h2 && StringUtils.equals(request.uri(), "/held")) {
                                    long streamId = request.streamId();
                                    heldReply.complete(() -> {
                                        assertFalse(context.getChannel().isClose());
                                        ByteBuf body = ByteBuf.wrap(new byte[] { 'o', 'k' });
                                        bodies.add(body);
                                        FullHttpResponse response = new DefaultFullHttpResponse(version, HttpStatus.OK, body);
                                        response.streamId(streamId);
                                        response.addHeader("content-type", "text/plain");
                                        response.trailingHeaders().addHeader("x-complete", "yes");
                                        context.sendData(response);
                                    });
                                    continue;
                                }

                                boolean bad = StringUtils.equals(request.uri(), "/bad");
                                ByteBuf body = ByteBuf.wrap(new byte[] { 'o', 'k' });
                                bodies.add(body);
                                if (bad && !h2) {
                                    context.getChannel().subscribe(p -> p.isOutbound() && !p.isSuccess(), SubscribeMode.SYNC, p -> outboundRejection.complete(p.getError()));
                                }
                                if (staged) {
                                    DefaultHttpResponse start = new DefaultHttpResponse(version, HttpStatus.OK);
                                    start.streamId(request.streamId());
                                    DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                                    fields.streamId(request.streamId());
                                    fields.addHeader("content-type", "text/plain");
                                    if (bad && duplicate) {
                                        fields.addHeader("CONTENT-TYPE", "text/plain");
                                    }
                                    if (!h2) {
                                        fields.addHeader("transfer-encoding", "chunked");
                                    }
                                    DefaultHttpContent content = new DefaultHttpContent(body);
                                    content.streamId(request.streamId());
                                    DefaultTrailerHttpHeaders trailers = new DefaultTrailerHttpHeaders();
                                    trailers.streamId(request.streamId());
                                    trailers.addHeader(bad && !duplicate ? "Content-Type" : "x-complete", bad && !duplicate ? "application/invalid" : "yes");
                                    context.sendData(start);
                                    Future<?> headerSend = context.sendData(fields);
                                    if (bad && duplicate) {
                                        sends.add(headerSend);
                                        // The rejected header block never transfers these later, unsent objects.
                                        content.release();
                                        trailers.release();
                                        continue;
                                    }

                                    context.sendData(content);
                                    Future<?> trailerSend = context.sendData(trailers);
                                    if (!bad || !duplicate) {
                                        sends.add(trailerSend);
                                    }
                                    if (!bad || !h2) {
                                        DefaultLastHttpContent last = new DefaultLastHttpContent(ByteBuf.EMPTY);
                                        last.streamId(request.streamId());
                                        context.sendData(last);
                                    }
                                } else {
                                    FullHttpResponse response = new DefaultFullHttpResponse(version, HttpStatus.OK, body);
                                    response.streamId(request.streamId());
                                    response.addHeader("content-type", "text/plain");
                                    if (bad && duplicate) {
                                        response.addHeader("CONTENT-TYPE", "text/plain");
                                    }
                                    response.trailingHeaders().addHeader(bad && !duplicate ? "Content-Type" : "x-complete", bad && !duplicate ? "application/invalid" : "yes");
                                    sends.add(context.sendData(response));
                                }
                            } finally {
                                request.release();
                            }
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof Http2ResetEvent) {
                            resets.add((Http2ResetEvent) event.getData());
                        }
                        return true;
                    }
                });
            }, TcpProvider.newConfig());
            String base = (tls == null ? "http" : "https") + "://localhost:" + listener.getListenPort();
            assertAccepted(client, base + "/before");
            take(sends).get(5, TimeUnit.SECONDS);
            if (h2) {
                client.newCall(new Request.Builder().url(base + "/held").build()).enqueue(new Callback() {
                    @Override
                    public void onFailure(Call call, IOException failure) {
                        heldResult.completeExceptionally(failure);
                    }

                    @Override
                    public void onResponse(Call call, Response response) {
                        try (Response received = response) {
                            assertEquals(200, received.code());
                            String content = received.body().string();
                            assertEquals("yes", received.trailers().get("x-complete"));
                            heldResult.complete(content);
                        } catch (Throwable failure) {
                            heldResult.completeExceptionally(failure);
                        }
                    }
                });
                heldReply.get(5, TimeUnit.SECONDS);
                assertEquals(1, connections.size());
            }
            try (Response response = client.newCall(new Request.Builder().url(base + "/bad").build()).execute()) {
                response.body().string();
                fail("OkHttp accepted the invalid outgoing fields: " + response.headers() + response.trailers());
            } catch (IOException expected) {
                assertFalse(expected instanceof SocketTimeoutException, "a timeout is not protocol rejection");
                if (h2) {
                    assertInstanceOf(StreamResetException.class, expected, expected.toString());
                    assertEquals(ErrorCode.PROTOCOL_ERROR, ((StreamResetException) expected).errorCode);
                }
            }
            Future<?> rejected = take(sends);
            if (h2) {
                rejected.get(5, TimeUnit.SECONDS);
                Http2ResetEvent reset = resets.poll(5, TimeUnit.SECONDS);
                assertNotNull(reset);
                assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
                assertFalse(reset.isRemote());
                heldReply.get(5, TimeUnit.SECONDS).run();

                assertEquals("ok", heldResult.get(5, TimeUnit.SECONDS));
                assertEquals(1, connections.size());
            } else {
                Throwable cause = outboundRejection.get(5, TimeUnit.SECONDS);
                assertInstanceOf(HttpProtocolException.class, cause);
                if (!duplicate) {
                    assertEquals("header-only field in trailer: content-type", cause.getMessage().toLowerCase(java.util.Locale.ROOT));
                }
                try {
                    rejected.get(5, TimeUnit.SECONDS);
                    // Single-slot TLS can defer trailer validation to recovery after both sends return.
                    assertTrue(staged && oneSlot && tls != null && !duplicate, "expected the send itself to fail");
                } catch (ExecutionException failure) {
                    assertSame(cause, failure.getCause());
                }
            }
            assertAccepted(client, base + "/after");
            take(sends).get(5, TimeUnit.SECONDS);
            // OkHttp retires a connection for new exchanges after PROTOCOL_ERROR, not existing streams.
            assertEquals(2, connections.size());
            for (ByteBuf body : bodies)
                assertEquals(0, body.refCnt());
        } finally {
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
            manager.shutdown();
            for (ByteBuf body : bodies)
                assertEquals(0, body.refCnt());
        }
    }

    private Future<?> take(LinkedBlockingQueue<Future<?>> sends) throws InterruptedException {
        Future<?> result = sends.poll(5, TimeUnit.SECONDS);
        assertNotNull(result);
        return result;
    }

    private void assertAccepted(OkHttpClient client, String url) throws IOException {
        try (Response response = client.newCall(new Request.Builder().url(url).build()).execute()) {
            assertEquals(200, response.code());
            assertEquals(h2 ? (StringUtils.equals(transport, "TCP") ? Protocol.H2_PRIOR_KNOWLEDGE : Protocol.HTTP_2) : Protocol.HTTP_1_1, response.protocol());
            if (!StringUtils.equals(transport, "TCP")) {
                assertEquals(transport, response.handshake().tlsVersion().javaName());
            }

            assertEquals("text/plain", response.header("content-type"));
            assertEquals("ok", response.body().string());
            assertEquals("yes", response.trailers().get("x-complete"));
            assertNull(response.trailers().get("content-type"));
        }
    }
}
