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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.nhttp.server.cors.CorsConfig;
import net.hasor.nhttp.server.cors.CorsHandler;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

@ParameterizedClass(name = "tls={0},oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class CorsHttp1InteropTest extends AbstractHttpTest {
    public static Collection<Object[]> modes() {
        Collection<Object[]> result = new ArrayList<>();
        for (String tls : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean oneSlot : new boolean[] { false, true })
                result.add(new Object[] { tls, oneSlot });
        }

        return result;
    }

    private final String  transport;
    private final boolean oneSlot;

    public CorsHttp1InteropTest(String transport, boolean oneSlot) {
        this.transport = transport;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void uppercasePreflightHasNoContentLengthAndSuccessorWorks() throws Exception {
        verify("OPTIONS", true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http10PreflightHasNoContentLengthAndSuccessorWorks() throws Exception {
        verify("OPTIONS", true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void lowercaseMethodIsDeliveredUnchanged() throws Exception {
        verify("options", false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void mixedCaseMethodIsDeliveredUnchanged() throws Exception {
        verify("Options", false, false);
    }

    private void verify(String method, boolean preflight, boolean http10) throws Exception {
        InteropTls tls = StringUtils.equals("TCP", this.transport) ? null : new InteropTls();
        NetManager manager = new NetManager();
        SslContextFactory.Client ssl = new SslContextFactory.Client();
        if (tls != null) {
            ssl.setSslContext(tls.clientContext);
            ssl.setIncludeProtocols(this.transport);
        }
        HttpClient peer = new HttpClient(ssl);
        okhttp3.OkHttpClient.Builder exactBuilder = new okhttp3.OkHttpClient.Builder().protocols(List.of(okhttp3.Protocol.HTTP_1_1)).callTimeout(5, TimeUnit.SECONDS);
        if (tls != null) {
            exactBuilder.sslSocketFactory(tls.clientContext.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new okhttp3.ConnectionSpec.Builder(okhttp3.ConnectionSpec.MODERN_TLS).tlsVersions(this.transport).build()));
        }
        okhttp3.OkHttpClient exactPeer = exactBuilder.build();
        AtomicInteger applicationRequests = new AtomicInteger();

        try {
            int port = manager.bind(new InetSocketAddress("127.0.0.1", 0), stack -> {
                if (tls != null) {
                    stack.addLast("tls", new SslDuplex(tls.netaConfig(true, "http/1.1")));
                }
                stack.addLast("http", new HttpServerDuplex());
                ProtoConfig limits = new ProtoConfig();
                if (this.oneSlot) {
                    limits.setRcvSlotSize(1);
                }
                stack.addLastDecoder("cors", limits, new CorsHandler(CorsConfig.builder().allowAnyOrigin().allowMethods("POST", "x-Custom", "x-custom").build()));
                stack.addLastDecoder("application", limits, new ProtoHandler<Object, Object>() {
                    private boolean     forwardingResponse;
                    private String      requestMethod;
                    private HttpVersion version;

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            HttpObject object = (HttpObject) src.takeMessage();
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
                                        this.version = ((HttpRequest) object).protocolVersion();
                                    }
                                    if (object instanceof LastHttpContent) {
                                        applicationRequests.incrementAndGet();
                                        ByteBuf body = ByteBuf.wrap(this.requestMethod.getBytes(StandardCharsets.US_ASCII));
                                        DefaultFullHttpResponse response = new DefaultFullHttpResponse(this.version, HttpStatus.OK, body);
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
            }, TcpProvider.newConfig()).getListenPort();
            peer.start();
            String url = (tls == null ? "http" : "https") + "://localhost:" + port + "/cors";
            if (!preflight) {
                try (okhttp3.Response response = exactPeer.newCall(new okhttp3.Request.Builder().url(url).method(method, null).header("Origin", "https://example.test").header("Access-Control-Request-Method", "POST").build()).execute()) {
                    assertEquals(200, response.code());
                    assertEquals(method, response.body().string());
                }
            } else {
                ContentResponse response = peer.newRequest(url).method(method).version(http10 ? org.eclipse.jetty.http.HttpVersion.HTTP_1_0 : org.eclipse.jetty.http.HttpVersion.HTTP_1_1).header("Origin", "https://example.test").header("Access-Control-Request-Method", "POST").timeout(5, TimeUnit.SECONDS).send();
                assertEquals(204, response.getStatus());
                assertNull(response.getHeaders().get("Content-Length"));
                assertNull(response.getHeaders().get("Transfer-Encoding"));
                assertEquals("*", response.getHeaders().get("Access-Control-Allow-Origin"));
                assertEquals("POST, x-Custom, x-custom", response.getHeaders().get("Access-Control-Allow-Methods"));
                assertEquals(0, response.getContent().length);
            }
            ContentResponse successor = peer.newRequest(url).method("GET").timeout(5, TimeUnit.SECONDS).send();
            assertEquals(200, successor.getStatus());
            assertEquals("GET", successor.getContentAsString());
            assertEquals(preflight ? 1 : 2, applicationRequests.get());
        } finally {
            exactPeer.connectionPool().evictAll();
            exactPeer.dispatcher().executorService().shutdownNow();
            try {
                peer.stop();
            } finally {
                manager.shutdown();
            }
        }
    }
}
