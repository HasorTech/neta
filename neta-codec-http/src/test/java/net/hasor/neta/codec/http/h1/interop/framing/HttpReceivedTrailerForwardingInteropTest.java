/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.framing;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.*;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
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
import okhttp3.Request;
import okhttp3.Response;
import okhttp3.internal.http2.ErrorCode;
import okhttp3.internal.http2.StreamResetException;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http2.server.HTTP2CServerConnectionFactory;
import org.eclipse.jetty.http2.server.HTTP2ServerConnectionFactory;
import org.eclipse.jetty.server.*;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "upstreamH2={0},downstreamH2={1},transport={2},oneSlot={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpReceivedTrailerForwardingInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean h2 : new boolean[] { false, true }) {
            for (boolean downstreamH2 : new boolean[] { false, true }) {
                for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
                    for (boolean oneSlot : new boolean[] { false, true })
                        result.add(new Object[] { h2, downstreamH2, transport, oneSlot });
                }
            }
        }

        return result;
    }

    private final boolean h2;
    private final boolean downstreamH2;
    private final String  transport;
    private final boolean oneSlot;

    public HttpReceivedTrailerForwardingInteropTest(boolean h2, boolean downstreamH2, String transport, boolean oneSlot) {
        this.h2 = h2;
        this.downstreamH2 = downstreamH2;
        this.transport = transport;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedHeaderOnlyTrailersStaySeparateAndCannotBeForwarded() throws Exception {
        try (Relay relay = new Relay()) {
            for (String field : new String[] { "content-type", "authorization", "host", "location", "cache-control" }) {
                relay.exchange(field, true);
                relay.exchange("x-audit", false);
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedIntegrityAndExtensionTrailersSurviveForwardingInOrder() throws Exception {
        try (Relay relay = new Relay()) {
            relay.exchange("content-digest", false);
            relay.exchange("authentication-info", false);
            relay.exchange("x-audit", false);
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedValidatorAndRangeTrailersSurviveForwarding() throws Exception {
        try (Relay relay = new Relay()) {
            relay.exchange("etag", false);
            relay.exchange("accept-ranges", false);
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedContentLanguageCannotBeForwardedAsATrailer() throws Exception {
        try (Relay relay = new Relay()) {
            relay.exchange("content-language", true);
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedContentLocationCannotBeForwardedAsATrailer() throws Exception {
        try (Relay relay = new Relay()) {
            relay.exchange("content-location", true);
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedAllowCannotBeForwardedAsATrailer() throws Exception {
        try (Relay relay = new Relay()) {
            relay.exchange("allow", true);
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedSetCookieStaysSeparateAndCannotBeForwardedAsATrailer() throws Exception {
        try (Relay relay = new Relay()) {
            relay.exchange("set-cookie", true);
            relay.exchange("x-audit", false);
        }
    }

    private final class Relay implements AutoCloseable {
        final InteropTls                            tls          = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
        final NetManager                            manager      = new NetManager();
        final Server                                origin       = new Server();
        final Queue<Throwable>                      originErrors = new ConcurrentLinkedQueue<>();
        final Queue<Throwable>                      relayErrors  = new ConcurrentLinkedQueue<>();
        final LinkedBlockingQueue<FullHttpResponse> responses    = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<Destination>      destinations = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<Http2ResetEvent>  resets       = new LinkedBlockingQueue<>();
        final OkHttpClient                          downstream;
        final int                                   originPort;
        final int                                   relayPort;
        final NetChannel                            upstream;
        long nextStream = 1;

        private Relay() throws Exception {
            String protocol = h2 ? "h2" : "http/1.1";
            OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).readTimeout(5, TimeUnit.SECONDS).connectTimeout(5, TimeUnit.SECONDS);
            builder.protocols(downstreamH2 ? tls == null ? List.of(Protocol.H2_PRIOR_KNOWLEDGE) : List.of(Protocol.HTTP_2, Protocol.HTTP_1_1) : List.of(Protocol.HTTP_1_1));
            if (tls != null) {
                builder.sslSocketFactory(tls.clientContext.getSocketFactory(), tls.trustManager);
                builder.connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(TlsVersion.forJavaName(transport)).build()));
            }
            downstream = builder.build();
            try {
                ConnectionFactory http = h2 ? tls == null ? new HTTP2CServerConnectionFactory(new HttpConfiguration()) : new HTTP2ServerConnectionFactory(new HttpConfiguration()) : new HttpConnectionFactory();
                ServerConnector connector;
                if (tls == null) {
                    connector = new ServerConnector(origin, http);
                } else {
                    SslContextFactory.Server ssl = new SslContextFactory.Server();
                    ssl.setSslContext(tls.serverContext);
                    ssl.setIncludeProtocols(transport);
                    if (h2) {
                        ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory(protocol);
                        connector = new ServerConnector(origin, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, http);
                    } else {
                        connector = new ServerConnector(origin, new SslConnectionFactory(ssl, protocol), http);
                    }
                }
                connector.setHost("127.0.0.1");
                connector.setPort(0);
                origin.addConnector(connector);
                origin.setHandler(new AbstractHandler() {
                    @Override
                    public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                        try {
                            assertEquals(h2 ? "HTTP/2.0" : "HTTP/1.1", request.getProtocol());
                            response.setStatus(200);
                            response.setHeader("content-type", "text/plain");
                            response.setHeader("content-language", "en");
                            response.setHeader("content-location", "/initial");
                            response.setHeader("allow", "GET, HEAD");
                            response.setHeader("x-shared", "initial");
                            base.getResponse().setTrailers(() -> {
                                HttpFields fields = new HttpFields();
                                fields.add("x-shared", "first");
                                fields.add("x-shared", "second");
                                fields.add(target.substring(1), trailerValue(target.substring(1)));
                                return fields;
                            });
                            response.getOutputStream().write(new byte[] { 'a', 'b', 'c' });
                        } catch (Throwable failure) {
                            originErrors.add(failure);
                            response.setStatus(500);
                        } finally {
                            base.setHandled(true);
                        }
                    }
                });

                origin.start();
                originPort = connector.getLocalPort();
                upstream = manager.connectSync(new InetSocketAddress("localhost", originPort), ctx -> {
                    configure(ctx, false);
                    ctx.addLastDecoder("aggregate", limits(), new HttpResponseAggregator());
                    ctx.addLastDecoder("capture", limits(), (ProtoHandler<FullHttpResponse, Object>) (context, src, dst) -> {
                        while (src.hasMore())
                            responses.add(src.takeMessage());
                        return ProtoStatus.Next;
                    });
                    ctx.getChannel().subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> originErrors.add(p.getError()));
                }, SoConfig.TCP());
                if (tls != null) {
                    assertTrue(waitUntil(() -> upstream.findProtoContext(SslContext.class).isReady(), 5000), "upstream TLS: " + originErrors);
                    assertEquals(transport, upstream.findProtoContext(SslContext.class).getProtocol());
                    if (h2) {
                        assertEquals(protocol, upstream.findProtoContext(SslContext.class).getApplicationProtocol());
                    }
                }
                relayPort = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    configure(ctx, true);
                    ctx.addLastDecoder("aggregate", limits(), new HttpRequestAggregator());
                    ctx.addLastDecoder("capture", limits(), new ProtoHandler<FullHttpRequest, Object>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, net.hasor.neta.channel.data.ProtoRcvQueue<FullHttpRequest> src, net.hasor.neta.channel.data.ProtoSndQueue<Object> dst) {
                            while (src.hasMore()) {
                                FullHttpRequest request = src.takeMessage();
                                try {
                                    assertFalse(request.isBad());
                                    destinations.add(new Destination((NetChannel) context.getChannel(), request.streamId()));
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
                    ctx.getChannel().subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> relayErrors.add(p.getError()));
                }, SoConfig.TCP()).getListenPort();
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private void exchange(String field, boolean rejected) throws Exception {
            FullHttpRequest request = new DefaultFullHttpRequest(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, HttpMethod.GET, "/" + field, ByteBuf.EMPTY).scheme(tls == null ? "http" : "https");
            request.streamId(nextStream);
            nextStream += 2;
            request.addHeader("host", "localhost:" + originPort);
            upstream.sendData(request).get(5, TimeUnit.SECONDS);
            FullHttpResponse received = responses.poll(5, TimeUnit.SECONDS);
            assertNotNull(received, "upstream: " + originErrors);
            boolean transferred = false;
            ByteBuf body = received.content();

            try {
                assertFalse(received.isBad());
                assertEquals(200, received.status().code());
                assertEquals("abc", body.getString(0, body.readableBytes(), StandardCharsets.US_ASCII));
                assertEquals("text/plain", received.getString("content-type"));
                assertEquals("en", received.getString("content-language"));
                assertEquals("/initial", received.getString("content-location"));
                assertEquals("GET, HEAD", received.getString("allow"));
                assertEquals(List.of("initial"), received.getValues("x-shared"));
                if (!List.of("content-type", "content-language", "content-location", "allow").contains(field)) {
                    assertNull(received.getString(field));
                }
                assertEquals(List.of("first", "second"), received.trailingHeaders().getValues("x-shared"));
                String expected = trailerValue(field);
                assertEquals(expected, received.trailingHeaders().getString(field));
                CompletableFuture<String> result = new CompletableFuture<>();
                downstream.newCall(new Request.Builder().url((tls == null ? "http" : "https") + "://localhost:" + relayPort + "/receive").build()).enqueue(new Callback() {
                    @Override
                    public void onFailure(Call call, IOException failure) {
                        result.completeExceptionally(failure);
                    }

                    @Override
                    public void onResponse(Call call, Response response) {
                        try (Response current = response) {
                            String text = current.body().string();
                            assertEquals(200, current.code());
                            assertEquals(downstreamH2 ? tls == null ? Protocol.H2_PRIOR_KNOWLEDGE : Protocol.HTTP_2 : Protocol.HTTP_1_1, current.protocol());
                            if (tls != null) {
                                assertEquals(transport, current.handshake().tlsVersion().javaName());
                            }

                            assertEquals("text/plain", current.header("content-type"));
                            assertEquals("en", current.header("content-language"));
                            assertEquals("/initial", current.header("content-location"));
                            assertEquals("GET, HEAD", current.header("allow"));
                            assertEquals(List.of("initial"), current.headers("x-shared"));
                            assertEquals(List.of("first", "second"), current.trailers().values("x-shared"));
                            assertEquals(expected, current.trailers().get(field));
                            result.complete(text);
                        } catch (Throwable failure) {
                            result.completeExceptionally(failure);
                        }
                    }
                });
                Destination target = destinations.poll(5, TimeUnit.SECONDS);
                assertNotNull(target, "downstream request: " + relayErrors);
                received.protocolVersion(downstreamH2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1);
                received.streamId(target.stream);
                transferred = true;
                net.hasor.cobble.concurrent.future.Future<?> sent = target.channel.sendData(received);
                if (!rejected) {
                    sent.get(5, TimeUnit.SECONDS);
                    assertEquals("abc", result.get(5, TimeUnit.SECONDS));
                    target.channel.flush().get(5, TimeUnit.SECONDS);
                    assertTrue(relayErrors.isEmpty(), relayErrors.toString());
                } else {
                    ExecutionException failure = assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS), "peer accepted forbidden trailer " + field);
                    assertInstanceOf(IOException.class, failure.getCause(), failure.toString());
                    assertFalse(failure.getCause() instanceof SocketTimeoutException, failure.toString());
                    if (downstreamH2) {
                        sent.get(5, TimeUnit.SECONDS);
                        Http2ResetEvent reset = resets.poll(5, TimeUnit.SECONDS);
                        assertNotNull(reset);
                        assertFalse(reset.isRemote());
                        assertEquals(target.stream, reset.streamId());
                        assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
                    } else {
                        ExecutionException sendFailure = assertThrows(ExecutionException.class, () -> sent.get(5, TimeUnit.SECONDS));
                        assertInstanceOf(HttpProtocolException.class, sendFailure.getCause(), sendFailure.toString());
                    }
                    if (downstreamH2) {
                        assertInstanceOf(StreamResetException.class, failure.getCause(), failure.toString());
                        assertEquals(ErrorCode.PROTOCOL_ERROR, ((StreamResetException) failure.getCause()).errorCode);
                    }
                    for (Throwable error : relayErrors)
                        assertInstanceOf(HttpProtocolException.class, error, error.toString());
                    relayErrors.clear();
                }

                assertTrue(originErrors.isEmpty(), originErrors.toString());
                assertTrue(waitUntil(() -> body.refCnt() == 0, 5000), "forwarded body not released");
            } finally {
                if (!transferred) {
                    received.release();
                }
            }
        }

        private ProtoConfig limits() {
            ProtoConfig config = new ProtoConfig();
            if (oneSlot) {
                config.setRcvSlotSize(1);
                config.setSndSlotSize(1);
            }
            return config;
        }

        private void configure(ProtoBuildContext context, boolean server) {
            boolean protocolH2 = server ? downstreamH2 : h2;
            if (tls != null) {
                SslConfig config = tls.netaConfig(server, protocolH2 ? "h2" : "http/1.1");
                config.setProtocols(new String[] { transport });
                if (!server) {
                    config.setPeerHost("localhost");
                    config.setEndpointAlgorithm("HTTPS");
                }
                context.addLast("tls", limits(), new SslDuplex(config));
            }
            if (protocolH2) {
                context.addLast("frames", limits(), new Http2FrameDuplex(server));
                context.addLast("objects", limits(), new Http2ObjectDuplex(server));
            } else {
                context.addLast("http", limits(), server ? new HttpServerDuplex() : new HttpClientDuplex());
            }
        }

        @Override
        public void close() throws Exception {
            downstream.connectionPool().evictAll();
            downstream.dispatcher().executorService().shutdownNow();
            try {
                manager.shutdown();
            } finally {
                FullHttpResponse response;
                while ((response = responses.poll()) != null)
                    response.release();
                origin.stop();
                origin.join();
            }
        }
    }

    private static String trailerValue(String field) {
        switch (field) {
            case "etag":
                return "\"complete\"";
            case "accept-ranges":
                return "bytes";
            case "content-language":
                return "fr";
            case "content-location":
                return "/representation";
            case "allow":
                return "POST";
            case "content-type":
                return "application/invalid";
            case "content-digest":
                return "sha-256=:ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=:";
            case "authentication-info":
                return "nextnonce=\"next\"";
            case "set-cookie":
                return "session=late; Path=/";
            default:
                return "trailing";
        }
    }

    private static final class Destination {
        private final NetChannel channel;
        private final long stream;

        private Destination(NetChannel channel, long stream) {
            this.channel = channel;
            this.stream = stream;
        }

        public NetChannel getChannel() {
            return this.channel;
        }

        public long getStream() {
            return this.stream;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Destination other
                && java.util.Objects.equals(this.channel, other.channel)
                && this.stream == other.stream;
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.channel);
            hash = 31 * hash + Long.hashCode(this.stream);
            return hash;
        }

        @Override
        public String toString() {
            return "Destination[channel=" + this.channel + ", stream=" + this.stream + "]";
        }
    }
}
