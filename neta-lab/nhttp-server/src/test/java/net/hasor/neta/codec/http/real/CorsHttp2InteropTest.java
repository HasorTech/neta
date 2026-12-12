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
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.nhttp.server.cors.CorsConfig;
import net.hasor.nhttp.server.cors.CorsHandler;
import okhttp3.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0},oneSlot={1},aggregated={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class CorsHttp2InteropTest extends AbstractHttpTest {
    public static Collection<Object[]> modes() {
        Collection<Object[]> result = new ArrayList<>();
        for (String tls : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (boolean aggregated : new boolean[] { false, true })
                    result.add(new Object[] { tls, oneSlot, aggregated });
            }
        }

        return result;
    }

    private final String  transport;
    private final boolean oneSlot;
    private final boolean aggregated;

    public CorsHttp2InteropTest(String transport, boolean oneSlot, boolean aggregated) {
        this.transport = transport;
        this.oneSlot = oneSlot;
        this.aggregated = aggregated;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void preflightAndSuccessorRemainOnTheSameConnection() throws Exception {
        verify("OPTIONS", true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void lowercaseMethodAndSuccessorRemainOnTheSameConnection() throws Exception {
        verify("options", false);
    }

    private void verify(String method, boolean preflight) throws Exception {
        InteropTls tls = StringUtils.equals("TCP", this.transport) ? null : new InteropTls();
        NetManager manager = new NetManager();
        OkHttpClient.Builder builder = new OkHttpClient.Builder().callTimeout(5, TimeUnit.SECONDS);
        if (tls == null) {
            builder.protocols(List.of(Protocol.H2_PRIOR_KNOWLEDGE));
        } else {
            builder.protocols(List.of(Protocol.HTTP_2, Protocol.HTTP_1_1)).sslSocketFactory(tls.clientContext.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(this.transport).build()));
        }
        OkHttpClient peer = builder.build();
        AtomicInteger applicationRequests = new AtomicInteger();
        Set<Object> connections = ConcurrentHashMap.newKeySet();
        Set<Long> streams = ConcurrentHashMap.newKeySet();

        try {
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), stack -> {
                if (tls != null) {
                    stack.addLast("tls", new SslDuplex(tls.netaConfig(true, "h2")));
                }
                stack.addLast("frames", new Http2FrameDuplex(true));
                stack.addLast("http", new Http2ObjectDuplex(true));
                ProtoConfig limits = new ProtoConfig();
                if (this.oneSlot) {
                    limits.setRcvSlotSize(1);
                }
                ProtoHelper.typed(HttpObject.class, HttpObject.class).nextPartition("streams", limits, new Http2ObjectPartitionSelector(), parts -> {
                    Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
                    parts.policy(policy).byDefault(ctx -> ctx.addLast("lifecycle", new Http2ObjectStreamManager(parts.control(), policy))).byInitializer(ctx -> {
                        if (this.aggregated) {
                            ctx.addLast("aggregate", limits, new HttpServerDuplexAggregator());
                        }
                        ctx.addLastDecoder("cors", limits, new CorsHandler(CorsConfig.builder().allowAnyOrigin().allowMethods("POST", "x-Custom").build()));
                        ctx.addLastDecoder("application", limits, new ProtoHandler<Object, Object>() {
                            private boolean forwardingResponse;
                            private String  requestMethod;

                            @Override
                            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                                while (src.hasMore()) {
                                    HttpObject object = (HttpObject) src.takeMessage();
                                    connections.add(context.getChannel().getChannelId());
                                    streams.add(object.streamId());
                                    if (object instanceof HttpResponse) {
                                        this.forwardingResponse = true;
                                    }
                                    if (this.forwardingResponse) {
                                        boolean last = object instanceof LastHttpContent;
                                        context.sendData(object).onFailed(failed -> context.getChannel().closeNow());
                                        if (last) {
                                            this.forwardingResponse = false;
                                        }
                                    } else {
                                        try {
                                            if (object instanceof HttpRequest) {
                                                this.requestMethod = ((HttpRequest) object).method().name();
                                            }
                                            if (object instanceof LastHttpContent) {
                                                applicationRequests.incrementAndGet();
                                                ByteBuf body = ByteBuf.wrap(this.requestMethod.getBytes(StandardCharsets.US_ASCII));
                                                DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, body);
                                                response.streamId(object.streamId());
                                                response.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.readableBytes()));
                                                context.sendData(response).onFailed(failed -> context.getChannel().closeNow());
                                            }
                                        } finally {
                                            object.release();
                                        }
                                    }
                                }
                                return ProtoStatus.Next;
                            }
                        });
                    });
                }).build().config(stack);
            }, TcpProvider.newConfig());
            int port = ((InetSocketAddress) listener.getLocalAddr()).getPort();
            String url = (tls == null ? "http" : "https") + "://localhost:" + port + "/cors";

            for (int i = 0; i < 3; i++) {
                try (Response response = peer.newCall(new Request.Builder().url(url).method(method, null).header("Origin", "https://example.test").header("Access-Control-Request-Method", "POST").build()).execute()) {
                    assertEquals(tls == null ? Protocol.H2_PRIOR_KNOWLEDGE : Protocol.HTTP_2, response.protocol());
                    assertEquals(preflight ? 204 : 200, response.code());
                    if (preflight) {
                        assertNull(response.header("Content-Length"));
                        assertNull(response.header("Transfer-Encoding"));
                        assertEquals("*", response.header("Access-Control-Allow-Origin"));
                        assertEquals("POST, x-Custom", response.header("Access-Control-Allow-Methods"));
                        assertEquals("", response.body().string());
                    } else {
                        assertEquals(method, response.body().string());
                    }
                }
                try (Response response = peer.newCall(new Request.Builder().url(url).build()).execute()) {
                    assertEquals(200, response.code());
                    assertEquals("GET", response.body().string());
                }
            }

            assertEquals(preflight ? 3 : 6, applicationRequests.get());
            assertEquals(1, connections.size(), "all requests reused the native connection");
            assertEquals(6, streams.size(), "independent stream IDs");
            assertFalse(streams.contains(0L));
        } finally {
            peer.connectionPool().evictAll();
            peer.dispatcher().executorService().shutdownNow();
            manager.shutdown();
        }
    }
}
