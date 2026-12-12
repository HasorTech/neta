/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.message;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.Connection;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.client.api.Request;
import org.eclipse.jetty.client.util.FutureResponseListener;
import org.eclipse.jetty.util.Promise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},version={1},oneSlot={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1RequestSchemeInteropTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (org.eclipse.jetty.http.HttpVersion version : new org.eclipse.jetty.http.HttpVersion[] { org.eclipse.jetty.http.HttpVersion.HTTP_1_0, org.eclipse.jetty.http.HttpVersion.HTTP_1_1 }) {
                for (boolean oneSlot : new boolean[] { false, true })
                    result.add(new Object[] { transport, version, oneSlot });
            }
        }

        return result;
    }

    private final String                             transport;
    private final org.eclipse.jetty.http.HttpVersion version;
    private final boolean                            oneSlot;

    public Http1RequestSchemeInteropTest(String transport, org.eclipse.jetty.http.HttpVersion version, boolean oneSlot) {
        this.transport = transport;
        this.version = version;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJettyRequestsPreserveTargetAndTransportSchemeWithoutTrustingProxyFields() throws Exception {
        InteropTls tls = StringUtils.equals(this.transport, "TCP") ? null : new InteropTls();
        NetManager manager = new NetManager();
        Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
        SslContextFactory.Client ssl = new SslContextFactory.Client();
        if (tls != null) {
            ssl.setSslContext(tls.clientContext);
            ssl.setIncludeProtocols(this.transport);
            ssl.setEndpointIdentificationAlgorithm("HTTPS");
        }
        HttpClient client = tls == null ? new HttpClient() : new HttpClient(ssl);
        Connection connection = null;

        try {
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (this.oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                if (tls != null) {
                    SslConfig config = tls.netaConfig(true, "http/1.1");
                    config.setProtocols(new String[] { this.transport });
                    ctx.addLast("tls", limits, new SslDuplex(config));
                }

                ctx.addLast("http", limits, new HttpServerDuplex());
                ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                ctx.addLastDecoder("inspect", limits, new ProtoHandler<HttpObject, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            FullHttpRequest request = (FullHttpRequest) src.takeMessage();
                            try {
                                assertFalse(request.isBad(), request.badReason());
                                if (tls != null) {
                                    assertTrue(context.context(SslContext.class).isReady());
                                }
                                DefaultHttpRequest copy = new DefaultHttpRequest(request);
                                String proxy = request.getString("x-forwarded-proto");
                                HttpVersion responseVersion = request.protocolVersion();
                                boolean connect = request.method().equals(HttpMethod.CONNECT);
                                request.release();
                                request = null;
                                String body;
                                try {
                                    body = copy.scheme() + "\n" + copy.uri() + "\n" + proxy + "\n" + copy.isSchemeSensitive();
                                } finally {
                                    copy.release();
                                }
                                FullHttpResponse response = new DefaultFullHttpResponse(responseVersion, connect ? HttpStatus.FORBIDDEN : HttpStatus.OK, ByteBuf.wrap(body.getBytes(java.nio.charset.StandardCharsets.US_ASCII)));
                                response.addHeader("content-length", Integer.toString(response.content().readableBytes()));
                                response.addHeader("connection", "keep-alive");
                                context.sendData(response).onFailed(failed -> errors.add(failed.getCause()));
                            } finally {
                                if (request != null) {
                                    request.release();
                                }
                            }
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public ProtoStatus onError(ProtoContext context, Throwable failure, ProtoExceptionHolder holder) {
                        errors.add(failure);
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
            client.start();
            String scheme = tls == null ? "http" : "https";
            String base = scheme + "://localhost:" + listener.getListenPort();
            Promise.Completable<Connection> connected = new Promise.Completable<>();
            client.getDestination(scheme, "localhost", listener.getListenPort()).newConnection(connected);
            connection = connected.get(5, TimeUnit.SECONDS);
            for (String[] sample : new String[][] { { "GET", "/inspect?next=https://ignored.test", scheme }, { "GET", "http://actual.test/path?", "http" }, { "GET", "https://[2001:db8::1]:8443/path", "https" }, { "OPTIONS", "*", scheme }, { "CONNECT", "[::1]:443", "null" } }) {
                String target = sample[1].startsWith("http") ? sample[1] : base;
                Request request = client.newRequest(target).version(this.version).method(sample[0]).path(sample[1]).header("Host", "ignored.test").header("X-Forwarded-Proto", "https, http").header("Connection", "keep-alive").timeout(5, TimeUnit.SECONDS);
                FutureResponseListener response = new FutureResponseListener(request);
                connection.send(request, response);
                ContentResponse received = response.get(5, TimeUnit.SECONDS);
                assertEquals(StringUtils.equals(sample[0], "CONNECT") ? 403 : 200, received.getStatus(), received.getContentAsString());
                assertEquals(sample[2] + "\n" + sample[1] + "\nhttps, http\nfalse", received.getContentAsString());
            }
            assertTrue(errors.isEmpty(), errors.toString());
        } finally {
            try {
                if (connection != null) {
                    connection.close();
                }
                client.stop();
            } finally {
                manager.shutdown();
            }
        }
    }
}
