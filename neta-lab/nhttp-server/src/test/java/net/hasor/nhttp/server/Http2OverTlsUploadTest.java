/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server;
import java.io.IOException;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslProtocol;
import okhttp3.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests HTTP/2 over TLS (ALPN-negotiated h2) with large request bodies
 * that exceed the initial flow control window (65535 bytes).
 * <p>
 * Verifies that WINDOW_UPDATE frames are correctly generated and delivered
 * through the nested branch pipeline: h2 branch → ALPN router → SSL → TLS branch → network.
 * </p>
 */
public class Http2OverTlsUploadTest {

    private NetaHttpServer server;
    private int            port;
    private OkHttpClient   h2TlsClient;

    private static SslConfig serverSslConfig() {
        SslConfig sslConfig = new SslConfig();
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain("ssl/interop-localhost.crt");
        sslConfig.setPemPrivate("ssl/interop-localhost.key");
        sslConfig.setProtocols(new String[] { SslProtocol.TLS_v1_2 });
        return sslConfig;
    }

    private static OkHttpClient createH2TlsClient() throws Exception {
        // Trust-all TrustManager for self-signed test certificate
        X509TrustManager trustAll = new X509TrustManager() {
            public X509Certificate[] getAcceptedIssuers() {
                return new X509Certificate[0];
            }

            public void checkClientTrusted(X509Certificate[] c, String a) {
            }

            public void checkServerTrusted(X509Certificate[] c, String a) {
            }
        };
        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(null, new TrustManager[] { trustAll }, new SecureRandom());

        return new OkHttpClient.Builder()//
                .sslSocketFactory(sslContext.getSocketFactory(), trustAll)//
                .protocols(Arrays.asList(Protocol.HTTP_2, Protocol.HTTP_1_1))//
                .connectTimeout(5, TimeUnit.SECONDS)//
                .readTimeout(60, TimeUnit.SECONDS)//
                .writeTimeout(60, TimeUnit.SECONDS)//
                .callTimeout(120, TimeUnit.SECONDS)//
                .build();
    }

    @BeforeEach
    public void setUp() throws Exception {
        Thread.sleep(50);
        server = new NetaHttpServer();
        h2TlsClient = createH2TlsClient();
    }

    @AfterEach
    public void tearDown() {
        if (h2TlsClient != null) {
            h2TlsClient.dispatcher().executorService().shutdown();
            h2TlsClient.connectionPool().evictAll();
        }
        if (server != null) {
            server.stop();
        }
    }

    /**
     * Starts an HTTPS server with full ALPN-based h2 pipeline via NetaHttpServer.
     * Pipeline: tls-detect → [tls branch: ssl → alpn-router → [h2 branch: h2-codec → h2-aggregator → h2-handler]]
     */
    private void startHttpsServer(HttpServlet... servlets) throws Exception {
        startHttpsServer(1024 * 1024, servlets);
    }

    private void startHttpsServer(int maxContentLength, HttpServlet... servlets) throws Exception {
        server.ssl(serverSslConfig());
        server.http2(true);
        server.maxContentLength(maxContentLength);

        for (HttpServlet servlet : servlets) {
            server.addServlet("/upload", servlet);
        }

        port = ServletTestTransport.start(server, true).getListenPort();
    }

    private HttpServlet echoLengthServlet() {
        return new HttpServlet() {
            @Override
            protected void doPost(ServletRequest req, ServletResponse resp) throws IOException {
                int bodyLen = (int) req.getContentLength();
                resp.setContentType("text/plain");
                resp.write("received:" + bodyLen);
            }
        };
    }

    // ========================= Test: Small POST (fits in initial window) =========================

    @Test
    public void testH2Tls_PostSmallBody_1KB() throws Exception {
        startHttpsServer(echoLengthServlet());

        byte[] body = new byte[1024];
        Arrays.fill(body, (byte) 'A');

        Request request = new Request.Builder()//
                .url("https://127.0.0.1:" + port + "/upload")//
                .post(RequestBody.create(body, MediaType.parse("application/octet-stream")))//
                .build();

        Response response = h2TlsClient.newCall(request).execute();
        assertEquals(200, response.code());
        String responseBody = response.body().string();
        assertEquals("received:1024", responseBody);
        assertEquals(Protocol.HTTP_2, response.protocol());
    }

    // ========================= Test: POST that exceeds initial window (65535 bytes) =========================

    @Test
    public void testH2Tls_PostExceedsInitialWindow_100KB() throws Exception {
        startHttpsServer(echoLengthServlet());

        // 100KB body — exceeds the default 65535-byte window
        byte[] body = new byte[102400];
        Arrays.fill(body, (byte) 'B');

        Request request = new Request.Builder()//
                .url("https://127.0.0.1:" + port + "/upload")//
                .post(RequestBody.create(body, MediaType.parse("application/octet-stream")))//
                .build();

        Response response = h2TlsClient.newCall(request).execute();
        assertEquals(200, response.code());
        String responseBody = response.body().string();
        assertEquals("received:102400", responseBody);
        assertEquals(Protocol.HTTP_2, response.protocol());
    }

    // ========================= Test: Large POST (200KB) =========================

    @Test
    public void testH2Tls_PostExceedsInitialWindow_200KB() throws Exception {
        startHttpsServer(echoLengthServlet());

        // 200KB body — well over the initial 65535-byte window
        byte[] body = new byte[204800];
        Arrays.fill(body, (byte) 'C');

        Request request = new Request.Builder()//
                .url("https://127.0.0.1:" + port + "/upload")//
                .post(RequestBody.create(body, MediaType.parse("application/octet-stream")))//
                .build();

        Response response = h2TlsClient.newCall(request).execute();
        assertEquals(200, response.code());
        String responseBody = response.body().string();
        assertEquals("received:204800", responseBody);
        assertEquals(Protocol.HTTP_2, response.protocol());
    }

    @Test
    public void testH2Tls_OversizedUpload_Returns413() throws Exception {
        startHttpsServer(64 * 1024, new HttpServlet() {
            @Override
            protected void doPost(ServletRequest req, ServletResponse resp) throws IOException {
                try {
                    Thread.sleep(200L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                req.getBody();
                resp.setContentType("text/plain");
                resp.write("unexpected");
            }
        });

        byte[] body = new byte[256 * 1024];
        Arrays.fill(body, (byte) 'D');

        Request request = new Request.Builder()//
                .url("https://127.0.0.1:" + port + "/upload")//
                .post(RequestBody.create(body, MediaType.parse("application/octet-stream")))//
                .build();

        Response response = h2TlsClient.newCall(request).execute();
        assertEquals(413, response.code());
        assertEquals(Protocol.HTTP_2, response.protocol());
        assertNotNull(response.body());
        String responseBody = response.body().string();
        assertTrue(responseBody.contains("413 Payload Too Large"));
    }

    // ========================= Test: GET over h2-TLS (sanity check) =========================

    @Test
    public void testH2Tls_GetRequest() throws Exception {
        server.ssl(serverSslConfig());
        server.http2(true);

        server.addServlet("/hello", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest req, ServletResponse resp) throws IOException {
                resp.setContentType("text/plain");
                resp.write("Hello from h2-TLS");
            }
        });

        port = ServletTestTransport.start(server, true).getListenPort();

        Request request = new Request.Builder()//
                .url("https://127.0.0.1:" + port + "/hello")//
                .get()//
                .build();

        Response response = h2TlsClient.newCall(request).execute();
        assertEquals(200, response.code());
        assertNotNull(response.body());
        assertEquals("Hello from h2-TLS", response.body().string());
        assertEquals(Protocol.HTTP_2, response.protocol());
    }
}
