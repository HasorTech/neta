/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.interop;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLParameters;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpServerDuplex;
import net.hasor.neta.codec.http.HttpStatus;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.http.websocket.WebSocketServerHandshakeDuplex;
import net.hasor.neta.codec.http.websocket.WebSocketVersion;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("transports")
public class WebSocketHandshakeRejectionInteropTest {
    private long activeAllocations;

    @BeforeEach
    public void captureAllocations() {
        this.activeAllocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
    }

    @AfterEach
    public void verifyReleasedAllocations() {
        assertEquals(this.activeAllocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "connection-owned buffers must be released after shutdown");
    }

    private static InteropTls tls;
    private final  String     transport;

    public static Collection<Object[]> transports() {
        return Arrays.asList(new Object[] { "TCP" }, new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    public WebSocketHandshakeRejectionInteropTest(String transport) {
        this.transport = transport;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = new InteropTls();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unrequestedSubprotocolRejectsBeforeUpgrade() throws Exception {
        verify(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unrequestedExtensionRejectsBeforeUpgrade() throws Exception {
        verify(true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void defaultAuthorizationDenialUsesForbidden() throws Exception {
        verify(false, HttpStatus.FORBIDDEN);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitMethodNotAllowedPreservesApplicationAllow() throws Exception {
        verify(false, HttpStatus.METHOD_NOT_ALLOWED);
    }

    private void verify(boolean extension) throws Exception {
        verify(extension, HttpStatus.BAD_REQUEST);
    }

    private void verify(boolean extension, HttpStatus expected) throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        NetManager manager = new NetManager();
        ExecutorService executor = Executors.newCachedThreadPool();
        HttpClient.Builder builder = HttpClient.newBuilder().executor(executor).connectTimeout(Duration.ofSeconds(5));
        if (secure) {
            SSLParameters parameters = new SSLParameters();
            parameters.setProtocols(new String[] { this.transport });
            builder.sslContext(tls.clientContext).sslParameters(parameters);
        }
        WebSocket accepted = null;
        try {
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (secure) {
                    SslConfig config = tls.netaConfig(true);
                    config.setProtocols(new String[] { transport });
                    ctx.addLast("tls", new SslDuplex(config));
                }

                ctx.addLast("http", new HttpServerDuplex());
                ctx.addLast("handshake", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13, (scope, request, callback) -> {
                    if (StringUtils.equals(request.requestPath(), "/accept")) {
                        callback.accept();
                    } else if (expected == HttpStatus.FORBIDDEN) {
                        callback.reject();
                    } else if (expected == HttpStatus.METHOD_NOT_ALLOWED) {
                        DefaultHttpHeaders allowed = new DefaultHttpHeaders();
                        allowed.setHeader(HttpHeaderNames.ALLOW, "");
                        try {
                            callback.reject(HttpStatus.METHOD_NOT_ALLOWED, allowed, null);
                        } finally {
                            allowed.release();
                        }
                    } else {
                        DefaultHttpHeaders selected = new DefaultHttpHeaders();
                        selected.setHeader(extension ? HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS : HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "unrequested");
                        try {
                            callback.accept(selected);
                        } finally {
                            selected.release();
                        }
                    }
                }));
            }, TcpProvider.newConfig());
            String base = (secure ? "wss" : "ws") + "://localhost:" + listener.getListenPort();
            HttpClient client = builder.build();
            ExecutionException failure = assertThrows(ExecutionException.class, () -> client.newWebSocketBuilder().subprotocols("chat").buildAsync(URI.create(base + "/reject"), new WebSocket.Listener() {
            }).get(5, TimeUnit.SECONDS));
            assertInstanceOf(WebSocketHandshakeException.class, failure.getCause(), failure.toString());
            var response = ((WebSocketHandshakeException) failure.getCause()).getResponse();
            assertEquals(expected.code(), response.statusCode(), () -> "Allow: " + response.headers().firstValue("Allow"));
            if (expected == HttpStatus.METHOD_NOT_ALLOWED) {
                assertEquals("", response.headers().firstValue("Allow").orElseThrow());
            } else {
                assertTrue(response.headers().firstValue("Allow").isEmpty());
            }
            accepted = client.newWebSocketBuilder().subprotocols("chat").buildAsync(URI.create(base + "/accept"), new WebSocket.Listener() {
            }).get(5, TimeUnit.SECONDS);
            assertFalse(accepted.isInputClosed());
        } finally {
            if (accepted != null) {
                accepted.abort();
            }
            manager.shutdown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
