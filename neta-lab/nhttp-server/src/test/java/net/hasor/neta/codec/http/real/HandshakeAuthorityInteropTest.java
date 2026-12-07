/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import okhttp3.*;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class HandshakeAuthorityInteropTest {
    private static ServletInteropTls tls;
    private final  String            transport;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "TCP" }, new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    public HandshakeAuthorityInteropTest(String transport) {
        this.transport = transport;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeOkHttpUpgradeExposesTheOriginalIpv6AuthorityToTheApplication() throws Exception {
        verify(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeOkHttpRejectsCertificateMismatchedUpgradeBeforeApplicationOpen() throws Exception {
        verify(true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeOkHttpUpgradeRoutesWithoutQueryAndRetainsHttpMetadata() throws Exception {
        verify(false, "?x=%2F");
    }

    private void verify(boolean mismatched) throws Exception {
        verify(mismatched, "");
    }

    private void verify(boolean mismatched, String query) throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        AtomicInteger opened = new AtomicInteger();
        NetaHttpServer server = new NetaHttpServer();
        server.addWebSocket("/authority", new WebSocketHandler() {
            @Override
            public void onOpen(WebSocketSession session) {
                opened.incrementAndGet();
                ServletRequest request = session.getUpgradeRequest();
                try {
                    session.sendText(request.getHost() + "\n" + request.getPort() + "\n" + request.getHeader("host") + "\n" + request.getMethod() + "\n" + request.getProtocol() + "\n" + request.getScheme() + "\n" + request.getRequestPath() + "\n" + request.getQueryString());
                } catch (IOException failure) {
                    throw new IllegalStateException(failure);
                }
            }
        });

        OkHttpClient.Builder builder = new OkHttpClient.Builder().protocols(List.of(Protocol.HTTP_1_1)).connectTimeout(5, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS).writeTimeout(5, TimeUnit.SECONDS);
        if (secure) {
            builder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager);
            builder.connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(TlsVersion.forJavaName(this.transport)).build()));
            SslConfig config = new SslConfig();
            config.setSslContext(tls.server);
            config.setProtocols(new String[] { this.transport });
            server.ssl(config);
        }
        OkHttpClient client = builder.build();
        try {
            NetListen listener = ServletTestTransport.start(server, secure);
            String[] hosts = !mismatched && secure ? new String[] { "localhost", "LOCALHOST", "127.0.0.1" } : new String[] { "example.test", "[::1]", "[2001:db8::1]", "[v1.a:b]" };

            for (String host : hosts) {
                for (boolean explicitPort : new boolean[] { false, true }) {
                    int before = opened.get();
                    String authority = host + (explicitPort ? ":8443" : "");
                    CompletableFuture<Integer> status = new CompletableFuture<>();
                    CompletableFuture<String> observed = new CompletableFuture<>();
                    CompletableFuture<Void> closed = new CompletableFuture<>();

                    Request request = new Request.Builder().url((secure ? "wss" : "ws") + "://localhost:" + listener.getListenPort() + "/authority" + query).header("Host", authority).build();
                    WebSocket websocket = client.newWebSocket(request, new WebSocketListener() {
                        @Override
                        public void onOpen(WebSocket webSocket, Response response) {
                            status.complete(response.code());
                            if (secure && !StringUtils.equals(transport, response.handshake().tlsVersion().javaName())) {
                                observed.completeExceptionally(new AssertionError("unexpected TLS version"));
                            }
                        }

                        @Override
                        public void onMessage(WebSocket webSocket, String text) {
                            observed.complete(text);
                        }

                        @Override
                        public void onClosed(WebSocket webSocket, int code, String reason) {
                            closed.complete(null);
                        }

                        @Override
                        public void onFailure(WebSocket webSocket, Throwable failure, Response response) {
                            if (response != null) {
                                status.complete(response.code());
                            } else {
                                status.completeExceptionally(failure);
                            }
                            observed.completeExceptionally(failure);
                            closed.completeExceptionally(failure);
                        }
                    });

                    try {
                        boolean rejected = mismatched && secure;
                        assertEquals(Integer.valueOf(rejected ? 421 : 101), status.get(5, TimeUnit.SECONDS), authority);
                        if (rejected) {
                            assertEquals(before, opened.get(), "unauthorized upgrade reached application");
                            continue;
                        }

                        assertEquals(host + "\n" + (explicitPort ? 8443 : secure ? 443 : 80) + "\n" + authority + "\nGET\nHTTP/1.1\n" + (secure ? "https" : "http") + "\n/authority\n" + (StringUtils.isEmpty(query) ? "null" : query.substring(1)), observed.get(5, TimeUnit.SECONDS));
                        assertTrue(websocket.close(1000, "verified"));
                        closed.get(5, TimeUnit.SECONDS);
                    } finally {
                        websocket.cancel();
                    }
                }
            }
        } finally {
            client.dispatcher().cancelAll();
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
            server.stop();
        }
    }
}
