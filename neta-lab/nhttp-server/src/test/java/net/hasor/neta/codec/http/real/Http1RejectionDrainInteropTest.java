/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.*;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpRequest;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeEvent;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import net.hasor.nhttp.server.ServerConfig;
import net.hasor.nhttp.server.connector.*;
import org.eclipse.jetty.http.BadMessageException;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpParser;
import org.eclipse.jetty.http.HttpVersion;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}, protocolRouting={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class Http1RejectionDrainInteropTest {
    private static SSLContext serverTls;
    private static SSLContext clientTls;

    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            cases.add(new Object[] { transport, false });
            cases.add(new Object[] { transport, true });
        }

        return cases;
    }

    private final String  transport;
    private final boolean protocolRouting;

    public Http1RejectionDrainInteropTest(String transport, boolean protocolRouting) {
        this.transport = transport;
        this.protocolRouting = protocolRouting;
    }

    @BeforeAll
    public static void pinLoopbackCertificate() throws Exception {
        X509Certificate[] chain;
        PrivateKey key;
        try (InputStream cert = Http1RejectionDrainInteropTest.class.getResourceAsStream("/ssl/interop-localhost.crt"); InputStream pem = Http1RejectionDrainInteropTest.class.getResourceAsStream("/ssl/interop-localhost.key")) {
            chain = SslUtils.toX509Certificates(cert);
            key = SslUtils.toPrivateKey(pem, null);
        }
        char[] password = "test-only".toCharArray();
        KeyStore keys = KeyStore.getInstance("PKCS12");
        keys.load(null, password);
        keys.setKeyEntry("localhost", key, password, chain);
        KeyManagerFactory keyFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyFactory.init(keys, password);
        KeyStore trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("localhost", chain[0]);
        TrustManagerFactory trustFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trustFactory.init(trust);
        serverTls = SSLContext.getInstance("TLS");
        serverTls.init(keyFactory.getKeyManagers(), trustFactory.getTrustManagers(), null);
        clientTls = SSLContext.getInstance("TLS");
        clientTls.init(null, trustFactory.getTrustManagers(), null);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void oversizedContentLengthHasOneCompleteResponseBeforeEof() throws Exception {
        exchange("Content-Length: 131072\r\n", "", 413, "Payload Too Large", 0);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unsupportedExpectationHasOneCompleteResponseBeforeEof() throws Exception {
        exchange("Content-Length: 1\r\nExpect: unsupported\r\n", "", 417, "Expectation Failed", 0);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void chunkedBodyLimitHasOneCompleteResponseBeforeEof() throws Exception {
        exchange("Transfer-Encoding: chunked\r\n", "3\r\nabc\r\n0\r\n\r\n", 413, "Payload Too Large", 1);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void oversizedCumulativeChunkExtensionsSendOne431BeforeEof() throws Exception {
        String extension = ";trace=" + "x".repeat(3000);
        String body = "1" + extension + "\r\na\r\n1" + extension + "\r\nb\r\n0" + extension + "\r\n\r\n";
        exchange("Transfer-Encoding: chunked\r\n", body, 431, "Request Header Fields Too Large", 1);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unsupportedTransferCodingNeverReachesTheApplication() throws Exception {
        for (String coding : new String[] { "gzip", "x-gzip", "deflate", "compress", "x-compress", "custom; note=\"a,chunked\"" }) {
            exchange("Transfer-Encoding: " + coding + "\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\n", "", 501, "Not Implemented", 0);
            exchange("Transfer-Encoding: " + coding + ", chunked\r\n", "0\r\n\r\n", 501, "Not Implemented", 0);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unsupportedTransferCodingRejectsH2cBeforeBodyUpload() throws Exception {
        for (String connection : new String[] { "Upgrade, HTTP2-Settings", "Upgrade, HTTP2-Settings, Transfer-Encoding" }) {
            String upgrade = "Connection: " + connection + "\r\nUpgrade: h2c\r\nHTTP2-Settings: AAMAAABk\r\n";
            exchange(upgrade + "Transfer-Encoding: gzip, chunked\r\nExpect: 100-continue\r\n", "", 501, "Not Implemented", 0);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void registeredCompressionParametersAreInvalidFraming() throws Exception {
        for (String coding : new String[] { "gzip", "x-gzip", "deflate", "compress", "x-compress", "GzIp" }) {
            exchange("Transfer-Encoding: " + coding + "; level=1, chunked\r\n", "0\r\n\r\n", 400, "Bad Request", 0);
        }
    }

    private void exchange(String headers, String requestBody, int status, String reason, int dispatched) throws Exception {
        NetManager manager = new NetManager();
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        Connector connector = secure ? new HttpsConnector(null) : new HttpConnector(null);
        Requests requests = new Requests();
        ServerConfig.Builder config = ServerConfig.builder().maxContentLength(2).bodyQueueCapacity(1).http2(this.protocolRouting);
        if (secure) {
            SslConfig ssl = new SslConfig();
            ssl.setSslContext(serverTls);
            ssl.setProtocols(new String[] { this.transport });
            config.ssl(ssl);
        }
        try {
            connector.start(manager, new InetSocketAddress("127.0.0.1", 0), config.build(), requests);

            try (Socket socket = connect(connector.getLocalAddress().getPort(), secure)) {
                String request = "POST /upload HTTP/1.1\r\nHost: localhost\r\n" + headers + "\r\n" + requestBody;
                socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
                socket.getOutputStream().flush();

                Response response = new Response();
                HttpParser parser = new HttpParser(response);
                InputStream input = socket.getInputStream();
                byte[] bytes = new byte[7];
                int count;
                while ((count = input.read(bytes)) != -1) {
                    assertEquals(0, response.completed, "bytes after the final rejection");
                    ByteBuffer data = ByteBuffer.wrap(bytes, 0, count);
                    while (data.hasRemaining()) {
                        int before = data.position();
                        parser.parseNext(data);

                        assertTrue(before < data.position(), "Jetty parser made no progress");
                        assertFalse(parser.isComplete() && data.hasRemaining(), "bytes after the final rejection");
                    }
                }

                parser.atEOF();
                parser.parseNext(ByteBuffer.allocate(0));
                String body = "<html><body><h1>" + status + " " + reason + "</h1></body></html>";
                assertEquals(status, response.status);
                assertEquals(1, response.completed);
                assertEquals("close", response.connection);
                assertEquals(body.length(), response.contentLength);
                assertEquals(body, response.body.toString());
                assertEquals(dispatched, requests.dispatched.get());
            }
        } finally {
            connector.stop();
            manager.shutdown();
            if (requests.body != null) {
                requests.body.close();
            }
        }
    }

    private Socket connect(int port, boolean secure) throws Exception {
        Socket socket = secure ? clientTls.getSocketFactory().createSocket() : new Socket();
        try {
            socket.setSoTimeout(5000);
            socket.connect(new InetSocketAddress("localhost", port), 5000);
            if (socket instanceof SSLSocket ssl) {
                ssl.setEnabledProtocols(new String[] { this.transport });
                SSLParameters parameters = ssl.getSSLParameters();
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                parameters.setApplicationProtocols(new String[] { "http/1.1" });
                ssl.setSSLParameters(parameters);
                ssl.startHandshake();
                assertEquals(this.transport, ssl.getSession().getProtocol());
            }
            return socket;
        } catch (Throwable e) {
            socket.close();
            throw e;
        }
    }

    private static final class Requests implements RequestDispatchCallback {
        private final    AtomicInteger dispatched = new AtomicInteger();
        private volatile BodyChannel   body;

        @Override
        public void onHttpRequest(ProtoContext context, HttpRequest request, HttpHeaders headers, BodyChannel body, ResponseSink response, NetChannel channel, boolean secure) {
            this.body = body;
            this.dispatched.incrementAndGet();
            headers.release();
            request.release();
        }

        @Override
        public void onWebSocketOpen(ProtoContext context, WebSocketHandshakeEvent event, NetChannel channel, boolean secure) {
            this.dispatched.incrementAndGet();
        }

        @Override
        public void onConnectionOpen(NetChannel channel) {
        }

        @Override
        public void onConnectionClose(NetChannel channel) {
        }
    }

    private static final class Response implements HttpParser.ResponseHandler {
        private final StringBuilder body          = new StringBuilder();
        private       int           status;
        private       int           completed;
        private       long          contentLength = -1;
        private       String        connection;

        @Override
        public boolean startResponse(HttpVersion version, int status, String reason) {
            assertEquals(HttpVersion.HTTP_1_1, version);
            assertTrue(status >= 200, "unexpected informational response " + status);
            this.status = status;
            return false;
        }

        @Override
        public void parsedHeader(HttpField field) {
            if (StringUtils.equalsIgnoreCase(field.getName(), "content-length")) {
                this.contentLength = field.getLongValue();
            } else if (StringUtils.equalsIgnoreCase(field.getName(), "connection")) {
                this.connection = field.getValue();
            }
        }

        @Override
        public boolean content(ByteBuffer content) {
            this.body.append(StandardCharsets.US_ASCII.decode(content));
            return false;
        }

        @Override
        public boolean headerComplete() {
            return false;
        }

        @Override
        public boolean contentComplete() {
            return false;
        }

        @Override
        public boolean messageComplete() {
            this.completed++;
            return true;
        }

        @Override
        public void earlyEOF() {
            fail("Jetty reported a truncated response");
        }

        @Override
        public void badMessage(BadMessageException failure) {
            throw new AssertionError(failure);
        }

        @Override
        public int getHeaderCacheSize() {
            return 0;
        }
    }
}
