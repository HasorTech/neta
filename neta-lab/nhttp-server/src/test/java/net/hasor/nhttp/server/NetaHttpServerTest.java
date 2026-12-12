/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.util.Locale;
import java.util.Queue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.virtual.*;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.Http3ConnectionHandler;
import net.hasor.neta.codec.http.h3.Http3Context;
import net.hasor.neta.codec.ssl.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for {@link NetaHttpServer} pipeline configurations.
 * <p>
 * Tests protocol routing (ALPN-based), HTTP/1.1 request/response, and servlet dispatch
 * using in-memory channels initialized by the running server.
 * </p>
 * <p>
 * SSL/TLS tests use VrtListen pattern for proper handshake support.
 * </p>
 * @author Test Suite for NetaHttpServer
 */
public class NetaHttpServerTest {
    private long activeAllocations;
    private long activeBytes;

    @BeforeEach
    public void captureAllocations() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        this.activeAllocations = metric.totalActiveAllocations();
        this.activeBytes = metric.totalActiveBytes();
    }

    @AfterEach
    public void verifyReleasedAllocations() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        assertEquals(this.activeAllocations, metric.totalActiveAllocations(), "test retained Neta allocations");
        assertEquals(this.activeBytes, metric.totalActiveBytes(), "test retained Neta bytes");
    }

    @Test
    public void http3DispatchesServletOverQuic() throws Exception {
        var serverTls = sslConfig();
        serverTls.setProtocols(new String[] { SslProtocol.TLS_v1_3 });
        serverTls.setAppProtocol(new String[] { "h3" });
        var server = new NetaHttpServer().ssl(serverTls).addServlet("/h3", echoServlet("servlet over HTTP/3"));

        var trust = KeyStore.getInstance(KeyStore.getDefaultType());
        trust.load(null, null);
        try (var cert = getClass().getClassLoader().getResourceAsStream("ssl/interop-localhost.crt")) {
            trust.setCertificateEntry("localhost", SslUtils.toX509Certificates(cert)[0]);
        }

        var clientTls = new SslConfig();
        clientTls.setKeyStore(trust);
        clientTls.setAppProtocol(new String[] { "h3" });
        var config = QuicProvider.newConfig();
        config.setSslConfig(clientTls);

        server.startHttp3(new InetSocketAddress("127.0.0.1", 0));
        try (var manager = new NetManager()) {
            var bodies = new LinkedBlockingQueue<String>();
            var peer = (QuicChannel) manager.connectSync(server.getLocalAddress(), Http3ConnectionHandler.withDefaults(null, stream -> {
                stream.addLast("aggregator", new HttpClientDuplexAggregator(4096));
                stream.addLastDecoder("response", (ProtoHandler<FullHttpResponse, Object>) (handler, src, dst) -> {
                    while (src.hasMore()) {
                        var response = src.takeMessage();
                        try {
                            bodies.add(new String(response.content().asByteArray(), StandardCharsets.UTF_8));
                        } finally {
                            response.release();
                        }
                    }
                    return ProtoStatus.Next;
                });
            }), config);
            var stream = peer.newBidiStreamSync();

            assertSame(peer.findProtoContext(Http3Context.class), stream.findProtoContext(Http3Context.class));
            assertTrue(stream.findProtoContext(Http3Context.class).isClient());

            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.GET, "/h3");
            request.scheme("https");
            request.addHeader("Host", "localhost");
            stream.sendData(request).get(5, TimeUnit.SECONDS);
            assertEquals("servlet over HTTP/3", bodies.poll(5, TimeUnit.SECONDS));
        } finally {
            server.stop();
        }
    }

    private static SslConfig sslConfig() {
        SslConfig sslConfig = new SslConfig();
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain("ssl/interop-localhost.crt");
        sslConfig.setPemPrivate("ssl/interop-localhost.key");
        sslConfig.setProtocols(new String[] { SslProtocol.TLS_v1_2 });
        return sslConfig;
    }

    private static ByteBuf toByteBuf(String raw) {
        byte[] bytes = raw.getBytes(StandardCharsets.US_ASCII);
        ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(bytes.length);
        buf.writeBytes(bytes, 0, bytes.length);
        buf.markWriter();
        return buf;
    }

    private static String collectStrings(Queue<String> queue) {
        StringBuilder sb = new StringBuilder();
        String msg;
        while ((msg = queue.poll()) != null) {
            sb.append(msg);
        }

        return sb.toString();
    }

    /** Converts owned inbound buffers to strings, then releases them. */
    private static Queue<String> subscribeAsString(VrtChannel channel) {
        Queue<String> queue = new java.util.concurrent.ConcurrentLinkedQueue<>();
        channel.subscribe(d -> d.isInbound() && d.isSuccess(), d -> {
            Object data = d.getData();
            if (data instanceof ByteBuf buf) {
                try {
                    if (buf.readableBytes() > 0) {
                        queue.offer(buf.readString(buf.readableBytes(), StandardCharsets.US_ASCII));
                    }
                } finally {
                    buf.release();
                }
            }
        });
        return queue;
    }

    private static SslContext findServerSslContext(VrtChannel server) {
        SslContext sslContext = SslUtils.getSslContextFromPath(server, "tls-detect", "tls");
        return sslContext != null ? sslContext : SslUtils.getSslContextFromRoot(server);
    }

    private static HttpServlet echoServlet(String responseBody) {
        return new HttpServlet() {
            @Override
            protected void doGet(ServletRequest req, ServletResponse resp) throws IOException {
                resp.setContentType("text/plain");
                resp.write(responseBody);
            }

            @Override
            protected void doPost(ServletRequest req, ServletResponse resp) throws IOException {
                resp.setContentType("text/plain");
                String reqBody = req.getBodyAsString();
                resp.write("echo:" + reqBody);
            }
        };
    }

    @Test
    public void test_plainHttp_getRequest() throws Throwable {
        NetaHttpServer httpServer = new NetaHttpServer();
        httpServer.addServlet("/test", echoServlet("Hello World"));
        NetManager neta = new NetManager();

        try {
            ProtoInitializer serverInit = ServletTestTransport.start(httpServer, false).getInitializer();
            VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), serverInit, VrtSoConfig.asServer());
            VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), ctx -> {
            }, VrtSoConfig.asClient());

            VrtTransfer transfer = new VrtTransfer(neta);
            transfer.linkTo(client, server, VrtTransfer.duplicate());
            transfer.linkTo(server, client, VrtTransfer.duplicate());

            Queue<String> clientRcv = subscribeAsString(client);

            String request = "GET /test HTTP/1.1\r\nHost: localhost\r\n\r\n";
            client.sendData(toByteBuf(request)).get();
            Thread.sleep(500);

            String response = collectStrings(clientRcv);
            assertTrue(response.contains("200 OK"), "Response should contain 200 OK: " + response);
            assertTrue(response.contains("Hello World"), "Response should contain body: " + response);
        } finally {
            try {
                neta.shutdown();
            } finally {
                httpServer.stop();
            }
        }
    }

    @Test
    public void test_plainHttp_postWithBody() throws Throwable {
        NetaHttpServer httpServer = new NetaHttpServer();
        httpServer.addServlet("/echo", echoServlet(""));
        NetManager neta = new NetManager();

        try {
            ProtoInitializer serverInit = ServletTestTransport.start(httpServer, false).getInitializer();
            VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), serverInit, VrtSoConfig.asServer());
            VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), ctx -> {
            }, VrtSoConfig.asClient());

            VrtTransfer transfer = new VrtTransfer(neta);
            transfer.linkTo(client, server, VrtTransfer.duplicate());
            transfer.linkTo(server, client, VrtTransfer.duplicate());

            Queue<String> clientRcv = subscribeAsString(client);

            String body = "test-data-123";
            String request = "POST /echo HTTP/1.1\r\n" + "Host: localhost\r\n" + "Content-Type: text/plain\r\n" + "Content-Length: " + body.length() + "\r\n" + "\r\n" + body;
            client.sendData(toByteBuf(request)).get();
            Thread.sleep(500);

            String response = collectStrings(clientRcv);
            assertTrue(response.contains("200 OK"), "Response should contain 200 OK: " + response);
            assertTrue(response.contains("echo:test-data-123"), "Response should contain echoed body: " + response);
        } finally {
            try {
                neta.shutdown();
            } finally {
                httpServer.stop();
            }
        }
    }

    @Test
    public void test_httpsAlpn_http11_fullRequestResponse() throws Throwable {
        SslConfig serverConf = sslConfig();

        NetaHttpServer httpServer = new NetaHttpServer();
        httpServer.ssl(serverConf);
        httpServer.http2(false);   // disable h2, only http/1.1 available
        httpServer.addServlet("/secure", echoServlet("Secure Hello"));
        // Client SSL config
        SslConfig clientConf = sslConfig();
        clientConf.setAppProtocol(new String[] { "http/1.1" });

        ProtoInitializer clientInit = ctx -> {
            ctx.addLast("SSL", new SslDuplex(clientConf));
        };

        NetManager neta = new NetManager();

        try {
            ProtoInitializer serverInit = ServletTestTransport.start(httpServer, true).getInitializer();
            VrtSoConfig config = VrtSoConfig.asDefault();
            config.setAsynchronous(false);

            VrtSocketAddress vrtAddr = new VrtSocketAddress(0, true);
            VrtListen listen = (VrtListen) neta.bind(vrtAddr, serverInit, config);
            VrtChannel client = (VrtChannel) neta.connectSync(vrtAddr, clientInit, config);
            VrtChannel server = (VrtChannel) neta.findChannel(3);
            listen.waitAnyAccept();

            Thread.sleep(1000); // wait for SSL handshake

            // Verify ALPN negotiation result
            SslContext serverSSL = findServerSslContext(server);
            assertNotNull(serverSSL, "Server SSL context should exist");
            assertTrue(serverSSL.isReady(), "Server SSL should be ready");
            assertEquals("http/1.1", serverSSL.getApplicationProtocol(), "ALPN should be http/1.1");

            // Send HTTP/1.1 request through SSL
            Queue<String> clientRcv = subscribeAsString(client);

            String request = "GET /secure HTTP/1.1\r\nHost: localhost\r\n\r\n";
            client.sendData(toByteBuf(request));
            Thread.sleep(1000);

            // Collect response (decrypted by client SSL layer → raw HTTP text)
            String response = collectStrings(clientRcv);
            assertTrue(response.contains("200 OK"), "Response should contain 200 OK: " + response);
            assertTrue(response.contains("Secure Hello"), "Response should contain body: " + response);
        } finally {
            try {
                neta.shutdown();
            } finally {
                httpServer.stop();
            }
        }
    }

    @Test
    public void test_httpsAlpn_h2_routeSelection() throws Throwable {
        SslConfig serverConf = sslConfig();

        NetaHttpServer httpServer = new NetaHttpServer();
        httpServer.ssl(serverConf);
        httpServer.http2(true);
        httpServer.addServlet("/test", echoServlet("H2 test"));
        // Client offers h2 + http/1.1
        SslConfig clientConf = sslConfig();
        clientConf.setAppProtocol(new String[] { "h2", "http/1.1" });

        ProtoInitializer clientInit = ctx -> {
            ctx.addLast("SSL", new SslDuplex(clientConf));
        };

        NetManager neta = new NetManager();

        try {
            ProtoInitializer serverInit = ServletTestTransport.start(httpServer, true).getInitializer();
            VrtSoConfig config = VrtSoConfig.asDefault();
            config.setAsynchronous(false);

            VrtSocketAddress vrtAddr = new VrtSocketAddress(0, true);
            VrtListen listen = (VrtListen) neta.bind(vrtAddr, serverInit, config);
            VrtChannel client = (VrtChannel) neta.connectSync(vrtAddr, clientInit, config);
            VrtChannel server = (VrtChannel) neta.findChannel(3);
            listen.waitAnyAccept();
            Thread.sleep(1000);

            // Verify ALPN selected h2
            SslContext serverSSL = findServerSslContext(server);
            assertNotNull(serverSSL, "Server SSL context should exist");
            assertEquals("h2", serverSSL.getApplicationProtocol(), "ALPN should select h2");

            SslContext clientSSL = client.findProtoContext(SslContext.class);
            assertNotNull(clientSSL, "Client SSL context should exist");
            assertEquals("h2", clientSSL.getApplicationProtocol(), "Client ALPN should be h2");
        } finally {
            try {
                neta.shutdown();
            } finally {
                httpServer.stop();
            }
        }
    }

    @Test
    public void test_httpsAlpn_fallbackToHttp11() throws Throwable {
        SslConfig serverConf = sslConfig();

        NetaHttpServer httpServer = new NetaHttpServer();
        httpServer.ssl(serverConf);
        httpServer.http2(true);
        httpServer.addServlet("/test", echoServlet("Fallback"));
        // Client only offers http/1.1
        SslConfig clientConf = sslConfig();
        clientConf.setAppProtocol(new String[] { "http/1.1" });

        ProtoInitializer clientInit = ctx -> {
            ctx.addLast("SSL", new SslDuplex(clientConf));
        };

        NetManager neta = new NetManager();

        try {
            ProtoInitializer serverInit = ServletTestTransport.start(httpServer, true).getInitializer();
            VrtSoConfig config = VrtSoConfig.asDefault();
            config.setAsynchronous(false);

            VrtSocketAddress vrtAddr = new VrtSocketAddress(0, true);
            VrtListen listen = (VrtListen) neta.bind(vrtAddr, serverInit, config);
            VrtChannel client = (VrtChannel) neta.connectSync(vrtAddr, clientInit, config);
            VrtChannel server = (VrtChannel) neta.findChannel(3);
            listen.waitAnyAccept();
            Thread.sleep(1000);

            // Verify ALPN falls back to http/1.1
            SslContext serverSSL = findServerSslContext(server);
            assertNotNull(serverSSL, "Server SSL context should exist");
            assertEquals("http/1.1", serverSSL.getApplicationProtocol(), "ALPN should fallback to http/1.1");

            // Also verify full request/response works through fallback
            Queue<String> clientRcv = subscribeAsString(client);

            String request = "GET /test HTTP/1.1\r\nHost: localhost\r\n\r\n";
            client.sendData(toByteBuf(request));
            Thread.sleep(1000);

            String response = collectStrings(clientRcv);
            assertTrue(response.contains("200 OK"), "Response should contain 200 OK: " + response);
            assertTrue(response.contains("Fallback"), "Response should contain body: " + response);
        } finally {
            try {
                neta.shutdown();
            } finally {
                httpServer.stop();
            }
        }
    }

    @Test
    public void test_multipleServlets_routing() throws Throwable {
        NetaHttpServer httpServer = new NetaHttpServer();
        httpServer.addServlet("/api/users", echoServlet("users-data"));
        httpServer.addServlet("/api/items", echoServlet("items-data"));
        httpServer.addServlet("/home", echoServlet("home-page"));
        NetManager neta = new NetManager();

        try {
            ProtoInitializer serverInit = ServletTestTransport.start(httpServer, false).getInitializer();
            VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), serverInit, VrtSoConfig.asServer());
            VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), ctx -> {
            }, VrtSoConfig.asClient());

            VrtTransfer transfer = new VrtTransfer(neta);
            transfer.linkTo(client, server, VrtTransfer.duplicate());
            transfer.linkTo(server, client, VrtTransfer.duplicate());

            Queue<String> clientRcv = subscribeAsString(client);

            // Request 1: /api/users
            client.sendData(toByteBuf("GET /api/users HTTP/1.1\r\nHost: localhost\r\n\r\n")).get();
            Thread.sleep(300);
            String resp1 = collectStrings(clientRcv);
            assertTrue(resp1.contains("users-data"), "users response: " + resp1);

            // Request 2: /home
            client.sendData(toByteBuf("GET /home HTTP/1.1\r\nHost: localhost\r\n\r\n")).get();
            Thread.sleep(300);
            String resp2 = collectStrings(clientRcv);
            assertTrue(resp2.contains("home-page"), "home response: " + resp2);

            // Request 3: /api/items
            client.sendData(toByteBuf("GET /api/items HTTP/1.1\r\nHost: localhost\r\n\r\n")).get();
            Thread.sleep(300);
            String resp3 = collectStrings(clientRcv);
            assertTrue(resp3.contains("items-data"), "items response: " + resp3);
        } finally {
            try {
                neta.shutdown();
            } finally {
                httpServer.stop();
            }
        }
    }

    @Test
    public void test_404_noServlet() throws Throwable {
        NetaHttpServer httpServer = new NetaHttpServer();
        httpServer.addServlet("/exists", echoServlet("found"));
        NetManager neta = new NetManager();

        try {
            ProtoInitializer serverInit = ServletTestTransport.start(httpServer, false).getInitializer();
            VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), serverInit, VrtSoConfig.asServer());
            VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), ctx -> {
            }, VrtSoConfig.asClient());

            VrtTransfer transfer = new VrtTransfer(neta);
            transfer.linkTo(client, server, VrtTransfer.duplicate());
            transfer.linkTo(server, client, VrtTransfer.duplicate());

            Queue<String> clientRcv = subscribeAsString(client);

            client.sendData(toByteBuf("GET /notfound HTTP/1.1\r\nHost: localhost\r\n\r\n")).get();
            Thread.sleep(500);

            String response = collectStrings(clientRcv);
            assertTrue(response.contains("404"), "Should contain 404: " + response);
        } finally {
            try {
                neta.shutdown();
            } finally {
                httpServer.stop();
            }
        }
    }

    @Test
    public void test_httpsAlpn_preferenceOrder() throws Throwable {
        SslConfig serverConf = sslConfig();

        NetaHttpServer httpServer = new NetaHttpServer();
        httpServer.ssl(serverConf);
        httpServer.http2(true);
        httpServer.addServlet("/test", echoServlet("test"));
        // Client offers all protocols — server should select h2 (highest priority)
        SslConfig clientConf = sslConfig();
        clientConf.setAppProtocol(new String[] { "http/1.1", "h2" });

        ProtoInitializer clientInit = ctx -> {
            ctx.addLast("SSL", new SslDuplex(clientConf));
        };

        NetManager neta = new NetManager();

        try {
            ProtoInitializer serverInit = ServletTestTransport.start(httpServer, true).getInitializer();
            VrtSoConfig config = VrtSoConfig.asDefault();
            config.setAsynchronous(false);

            VrtSocketAddress vrtAddr = new VrtSocketAddress(0, true);
            VrtListen listen = (VrtListen) neta.bind(vrtAddr, serverInit, config);
            VrtChannel client = (VrtChannel) neta.connectSync(vrtAddr, clientInit, config);
            VrtChannel server = (VrtChannel) neta.findChannel(3);
            listen.waitAnyAccept();
            Thread.sleep(1000);

            // h2 should be selected (highest priority in server preferences)
            SslContext serverSSL = findServerSslContext(server);
            assertNotNull(serverSSL, "Server SSL context should exist");
            assertEquals("h2", serverSSL.getApplicationProtocol(), "Server should prefer h2 over http/1.1");
        } finally {
            try {
                neta.shutdown();
            } finally {
                httpServer.stop();
            }
        }
    }

    @Test
    public void test_httpsAlpn_http11_responseHeaders() throws Throwable {
        SslConfig serverConf = sslConfig();

        NetaHttpServer httpServer = new NetaHttpServer();
        httpServer.ssl(serverConf);
        httpServer.http2(false);
        httpServer.serverName("Test-Server");
        httpServer.addServlet("/headers", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest req, ServletResponse resp) throws IOException {
                resp.setContentType("application/json");
                resp.write("{\"status\":\"ok\"}");
            }
        });
        SslConfig clientConf = sslConfig();
        clientConf.setAppProtocol(new String[] { "http/1.1" });

        ProtoInitializer clientInit = ctx -> {
            ctx.addLast("SSL", new SslDuplex(clientConf));
        };

        NetManager neta = new NetManager();

        try {
            ProtoInitializer serverInit = ServletTestTransport.start(httpServer, true).getInitializer();
            VrtSoConfig config = VrtSoConfig.asDefault();
            config.setAsynchronous(false);

            VrtSocketAddress vrtAddr = new VrtSocketAddress(0, true);
            VrtListen listen = (VrtListen) neta.bind(vrtAddr, serverInit, config);
            VrtChannel client = (VrtChannel) neta.connectSync(vrtAddr, clientInit, config);
            VrtChannel server = (VrtChannel) neta.findChannel(3);
            listen.waitAnyAccept();
            Thread.sleep(1000);

            Queue<String> clientRcv = subscribeAsString(client);

            client.sendData(toByteBuf("GET /headers HTTP/1.1\r\nHost: localhost\r\n\r\n"));
            Thread.sleep(1000);

            String response = collectStrings(clientRcv);
            assertTrue(response.contains("200 OK"), "Should contain 200 OK: " + response);
            assertTrue(StringUtils.lowerCase(response, Locale.ROOT).contains("content-type: application/json"), "Should contain content-type: " + response);
            assertTrue(response.contains("{\"status\":\"ok\"}"), "Should contain JSON body: " + response);
        } finally {
            try {
                neta.shutdown();
            } finally {
                httpServer.stop();
            }
        }
    }
}
