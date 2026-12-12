/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.*;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpContent;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpServerDuplex;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.nhttp.server.ServerConfig;
import net.hasor.nhttp.server.connector.HeaderOwnershipFixture;
import okhttp3.*;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}, http2={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class HttpRequestHeaderOwnershipInteropTest {
    private static ServletInteropTls tls;
    private final  String            transport;
    private final  boolean           http2;

    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            cases.add(new Object[] { transport, false });
            cases.add(new Object[] { transport, true });
        }

        return cases;
    }

    public HttpRequestHeaderOwnershipInteropTest(String transport, boolean http2) {
        this.transport = transport;
        this.http2 = http2;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void successfulRequestsReleaseSourceHeadersAndPreserveCopiedFields() throws Exception {
        try (Peer peer = new Peer(false)) {
            peer.exchange("/first", "payload");
            peer.assertSourcesReleased();
            peer.exchange("/second", "successor");
            peer.assertSourcesReleased();
            if (this.http2) {
                assertEquals(2, peer.connections.size());
                assertSame(peer.connections.get(0), peer.connections.get(1));
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headerRejectionReleasesSourceBlocksWithoutDispatch() throws Exception {
        try (Peer peer = new Peer(true)) {
            try (Response response = peer.post("/rejected", "oversized").get(5, TimeUnit.SECONDS)) {
                peer.assertProtocol(response);
                assertEquals(413, response.code());
                assertTrue(response.body().string().contains("413"));
            }
            assertTrue(peer.fixture.requests.isEmpty());
            peer.assertSourcesReleased();
            peer.exchange("/allowed", "");
            peer.assertSourcesReleased();
        }
    }

    private final class Peer implements AutoCloseable {
        private final NetManager             manager     = new NetManager();
        private final HeaderOwnershipFixture fixture     = new HeaderOwnershipFixture();
        private final ExecutorService        calls       = Executors.newSingleThreadExecutor();
        private final List<Connection>       connections = new CopyOnWriteArrayList<>();
        private final boolean                secure      = !StringUtils.equals(transport, "TCP");
        private final Protocol               protocol    = http2 ? (this.secure ? Protocol.HTTP_2 : Protocol.H2_PRIOR_KNOWLEDGE) : Protocol.HTTP_1_1;
        private final OkHttpClient           client;
        private final int                    port;

        private Peer(boolean limited) throws Exception {
            ServerConfig config = ServerConfig.builder().maxContentLength(limited ? 1 : 1024).build();
            SslConfig ssl = new SslConfig();
            ssl.setSslContext(tls.server);
            ssl.setProtocols(new String[] { transport });
            ssl.setAppProtocol(new String[] { http2 ? "h2" : "http/1.1" });
            ProtoInitializer requests = this.fixture.initializer(config, this.secure);
            ProtoInitializer initializer = ctx -> {
                if (this.secure) {
                    ctx.addLast("tls", new SslDuplex(ssl));
                }
                if (http2) {
                    ProtoHelper.standard().nextDuplex("frames", new Http2FrameDuplex(true)).nextDuplex("objects", new Http2ObjectDuplex(true)).nextPartition("streams", new Http2ObjectPartitionSelector(), partition -> {
                        Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
                        partition.policy(policy).byDefault(control -> control.addLast("lifecycle", new Http2ObjectStreamManager(partition.control(), policy))).byInitializer(requests);
                    }).build().config(ctx);
                } else {
                    ctx.addLast("http", new HttpServerDuplex());
                    ctx.addLast("application", ProtoHelper.typedRoutingAsDefault("http", requests).build());
                }
            };

            OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).connectTimeout(3, TimeUnit.SECONDS).readTimeout(8, TimeUnit.SECONDS).callTimeout(10, TimeUnit.SECONDS).eventListener(new EventListener() {
                @Override
                public void connectionAcquired(Call call, Connection connection) {
                    connections.add(connection);
                }
            });
            if (this.secure) {
                builder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(transport).build())).protocols(http2 ? List.of(Protocol.HTTP_2, Protocol.HTTP_1_1) : List.of(Protocol.HTTP_1_1));
            } else {
                builder.protocols(List.of(this.protocol));
            }
            this.client = builder.build();
            try {
                this.port = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), initializer, TcpProvider.newConfig()).getListenPort();
            } catch (Exception | Error failure) {
                close();
                throw failure;
            }
        }

        private Future<Response> post(String path, String payload) {
            return this.calls.submit(() -> this.client.newCall(new Request.Builder().url((this.secure ? "https" : "http") + "://localhost:" + this.port + path).addHeader("X-Source", "first").addHeader("X-Source", "second").post(RequestBody.create(payload, MediaType.parse("text/plain"))).build()).execute());
        }

        private void exchange(String path, String payload) throws Exception {
            Future<Response> future = post(path, payload);
            try {
                HeaderOwnershipFixture.Request request = this.fixture.requests.poll(5, TimeUnit.SECONDS);
                assertNotNull(request, "request was not dispatched");

                StringBuilder content = new StringBuilder();
                while (!request.body.isComplete()) {
                    HttpContent chunk = request.body.read(3, TimeUnit.SECONDS);
                    assertNotNull(chunk, "request body was lost");
                    try {
                        assertFalse(chunk.isBad());
                        content.append(chunk.content().getString(chunk.content().readerIndex(), chunk.content().readableBytes(), StandardCharsets.US_ASCII));
                    } finally {
                        chunk.release();
                    }
                }

                assertEquals(payload, content.toString());
                assertEquals(path, request.line.uri());
                assertEquals(List.of("first", "second"), request.headers.getValues("x-source"));

                DefaultHttpHeaders responseHeaders = new DefaultHttpHeaders().addHeader("content-length", "8");
                try {
                    request.response.sendHeaders(200, responseHeaders, false);
                } finally {
                    responseHeaders.release();
                }
                request.response.sendContent(ByteBuf.wrap("accepted".getBytes(StandardCharsets.US_ASCII)), true);
                request.response.flush();

                try (Response response = future.get(5, TimeUnit.SECONDS)) {
                    assertProtocol(response);
                    assertEquals(200, response.code());
                    assertEquals("accepted", response.body().string());
                }
                request.close();
            } finally {
                future.cancel(true);
            }
        }

        private void assertProtocol(Response response) {
            assertEquals(this.protocol, response.protocol());
            if (this.secure) {
                assertEquals(transport, response.handshake().tlsVersion().javaName());
            }
        }

        private void assertSourcesReleased() {
            assertTrue(this.fixture.sources.stream().anyMatch(source -> source != net.hasor.neta.codec.http.DefaultLastHttpHeaders.EMPTY));
            for (HttpHeaders source : this.fixture.sources) {
                assertEquals(0, source.headerSize(), "connector retained a consumed source header block");
            }
        }

        @Override
        public void close() throws Exception {
            this.client.dispatcher().cancelAll();
            this.client.connectionPool().evictAll();
            this.client.dispatcher().executorService().shutdownNow();
            this.manager.shutdown();
            this.fixture.close();
            this.calls.shutdownNow();
            assertTrue(this.calls.awaitTermination(3, TimeUnit.SECONDS));
        }
    }
}
