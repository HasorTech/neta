/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.connection;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.FullHttpRequest;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpRequestAggregator;
import net.hasor.neta.codec.http.HttpServerDuplex;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import okhttp3.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "h2={0},transport={1},oneSlot={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpUnobservedRequestInteropTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean h2 : new boolean[] { false, true }) {
            for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
                for (boolean oneSlot : new boolean[] { false, true })
                    result.add(new Object[] { h2, transport, oneSlot });
            }
        }

        return result;
    }

    private final boolean h2;
    private final String  transport;
    private final boolean oneSlot;

    public HttpUnobservedRequestInteropTest(boolean h2, String transport, boolean oneSlot) {
        this.h2 = h2;
        this.transport = transport;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void decodedRequestWithoutSubscriberReleasesBody() throws Exception {
        InteropTls tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
        NetManager manager = new NetManager();
        CompletableFuture<ByteBuf> observed = new CompletableFuture<>();
        CompletableFuture<SoChannel<?>> accepted = new CompletableFuture<>();
        CompletableFuture<Void> peerFinished = new CompletableFuture<>();
        OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).readTimeout(5, TimeUnit.SECONDS);
        if (tls != null) {
            builder.sslSocketFactory(tls.clientContext.getSocketFactory(), tls.trustManager);
            builder.connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(TlsVersion.forJavaName(transport)).build()));
        }
        builder.protocols(h2 ? (tls == null ? List.of(Protocol.H2_PRIOR_KNOWLEDGE) : List.of(Protocol.HTTP_2, Protocol.HTTP_1_1)) : List.of(Protocol.HTTP_1_1));
        OkHttpClient client = builder.build();
        ByteBuf held = null;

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
                ctx.addLastDecoder("observe", limits, new ProtoHandler<HttpObject, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            FullHttpRequest request = (FullHttpRequest) src.takeMessage();
                            try {
                                assertFalse(request.isBad());
                                assertEquals("/unobserved", request.uri());
                                if (tls != null) {
                                    assertEquals(transport, context.context(SslContext.class).getProtocol());
                                }
                                ByteBuf body = request.content().retain();
                                dst.offerMessage(request);
                                accepted.complete(context.getChannel());
                                observed.complete(body);
                            } catch (Throwable failure) {
                                request.release();
                                observed.completeExceptionally(failure);
                            }
                        }
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
            String url = (tls == null ? "http" : "https") + "://localhost:" + listener.getListenPort() + "/unobserved";
            client.newCall(new Request.Builder().url(url).post(RequestBody.create(MediaType.parse("text/plain"), new byte[] { 1, 2, 3 })).build()).enqueue(new Callback() {
                @Override
                public void onFailure(Call call, IOException failure) {
                    peerFinished.complete(null);
                }

                @Override
                public void onResponse(Call call, Response response) {
                    response.close();
                    peerFinished.completeExceptionally(new AssertionError("no application response was sent"));
                }
            });
            held = observed.get(5, TimeUnit.SECONDS);
            // Closing takes the protocol lock, so observing the decoder alone cannot race tail delivery.
            accepted.get(5, TimeUnit.SECONDS).closeNow();
            peerFinished.get(5, TimeUnit.SECONDS);

            assertEquals(1, held.refCnt(), "only the explicitly retained test reference survives");
            assertArrayEquals(new byte[] { 1, 2, 3 }, held.asByteArray());
        } finally {
            client.dispatcher().cancelAll();
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
            try {
                manager.shutdown();
            } finally {
                if (held == null && !observed.isCompletedExceptionally()) {
                    held = observed.getNow(null);
                }
                if (held != null) {
                    held.release();
                }
            }
        }
    }
}
