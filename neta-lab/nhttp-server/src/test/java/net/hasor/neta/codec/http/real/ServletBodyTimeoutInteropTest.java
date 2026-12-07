/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.http.HttpProtocolException;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import org.eclipse.jetty.http.BadMessageException;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpParser;
import org.eclipse.jetty.http.HttpVersion;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, quoteTextArguments = false)
public abstract class ServletBodyTimeoutInteropTest {
    private static ServletInteropTls tls;
    private final  String            transport;
    private final  String            version;

    protected static Collection<Object[]> parameters(String version) {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            result.add(new Object[] { transport, version });
        }

        return result;
    }

    protected ServletBodyTimeoutInteropTest(String transport, String version) {
        this.transport = transport;
        this.version = version;
    }

    @BeforeAll
    public static void prepareTrust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void stalledRawFormAndMultipartBodiesReceiveOne408BeforeClose() throws Exception {
        CountDownLatch reading = new CountDownLatch(3);
        ConcurrentHashMap<String, CompletableFuture<Throwable>> failures = new ConcurrentHashMap<>();

        for (String path : new String[] { "/raw", "/form", "/multipart" }) {
            failures.put(path, new CompletableFuture<>());
        }
        NetaHttpServer server = new NetaHttpServer().bodyQueueCapacity(2);
        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                reading.countDown();
                try {
                    if (StringUtils.equals(request.getRequestURI(), "/form")) {
                        request.getParameter("field");
                    } else if (StringUtils.equals(request.getRequestURI(), "/multipart")) {
                        request.getFileUploads();
                    } else {
                        request.getBody();
                    }
                    failures.get(request.getRequestURI()).complete(null);
                    response.write("unexpected-success");
                } catch (RuntimeException failure) {
                    failures.get(request.getRequestURI()).complete(failure);
                    throw failure;
                }
            }
        });
        List<Socket> sockets = new ArrayList<>();
        try {
            boolean secure = !StringUtils.equals(this.transport, "TCP");
            if (secure) {
                SslConfig ssl = new SslConfig();
                ssl.setSslContext(tls.server);
                ssl.setProtocols(new String[] { this.transport });
                server.ssl(ssl);
            }
            NetListen listener = ServletTestTransport.start(server, secure);
            String[] paths = { "/raw", "/form", "/multipart" };
            String[] types = { "application/octet-stream", "application/x-www-form-urlencoded", "multipart/form-data; boundary=test" };
            String[] prefixes = { "partial", "field=partial", "--test\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\npartial\r\n--test--\r\n" };

            // Keep the real container's 30-second timeout; the independent uploads wait concurrently.
            for (int i = 0; i < paths.length; i++) {
                Socket socket = connect(listener.getListenPort(), secure);
                sockets.add(socket);
                String request = "POST " + paths[i] + " " + this.version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n" + "Content-Type: " + types[i] + "\r\nContent-Length: " + (prefixes[i].length() + 10) + "\r\n\r\n" + prefixes[i];
                socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
                socket.getOutputStream().flush();
            }

            assertTrue(reading.await(5, TimeUnit.SECONDS), "all servlet readers must be active before timeout");
            for (int i = 0; i < paths.length; i++) {
                ParsedResponse response = readToEof(sockets.get(i));
                assertEquals(408, response.status);
                assertEquals(1, response.completed);
                assertEquals(this.version, response.version);
                assertEquals("close", response.connection);
                assertTrue(response.body.toString().contains("408 Request Timeout"), response.body.toString());
                assertEquals(response.body.length(), response.contentLength);
                Throwable failure = failures.get(paths[i]).get(3, TimeUnit.SECONDS);
                assertInstanceOf(HttpProtocolException.class, failure, String.valueOf(failure));
                assertEquals(408, ((HttpProtocolException) failure).status().code());
                assertInstanceOf(SocketTimeoutException.class, failure.getCause(), String.valueOf(failure.getCause()));
            }
        } finally {
            for (Socket socket : sockets) {
                socket.close();
            }
            server.stop();
        }
    }

    private Socket connect(int port, boolean secure) throws Exception {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress("localhost", port), 5000);
            socket.setSoTimeout(5000);
            if (secure) {
                SSLSocket encrypted = (SSLSocket) tls.client.getSocketFactory().createSocket(socket, "localhost", port, true);
                socket = encrypted;
                SSLParameters parameters = encrypted.getSSLParameters();
                parameters.setProtocols(new String[] { this.transport });
                parameters.setApplicationProtocols(new String[] { "http/1.1" });
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                encrypted.setSSLParameters(parameters);
                encrypted.startHandshake();

                assertEquals(this.transport, encrypted.getSession().getProtocol());
                assertEquals("http/1.1", encrypted.getApplicationProtocol());
            }
            socket.setSoTimeout(45000);
            return socket;
        } catch (Throwable failure) {
            socket.close();
            throw failure;
        }
    }

    private static ParsedResponse readToEof(Socket socket) throws IOException {
        ParsedResponse response = new ParsedResponse();
        HttpParser parser = new HttpParser(response);
        byte[] bytes = new byte[7];
        int count;
        while ((count = socket.getInputStream().read(bytes)) != -1) {
            assertEquals(0, response.completed, "unexpected bytes after the complete response");
            ByteBuffer data = ByteBuffer.wrap(bytes, 0, count);
            while (data.hasRemaining()) {
                int before = data.position();
                parser.parseNext(data);

                assertTrue(data.position() > before, "Jetty parser made no progress");
                assertFalse(parser.isComplete() && data.hasRemaining(), "extra response bytes");
            }
        }

        parser.atEOF();
        parser.parseNext(ByteBuffer.allocate(0));
        return response;
    }

    private static final class ParsedResponse implements HttpParser.ResponseHandler {
        private final StringBuilder body          = new StringBuilder();
        private       int           status;
        private       int           completed;
        private       String        version;
        private       String        connection;
        private       long          contentLength = -1;

        @Override
        public boolean startResponse(HttpVersion version, int status, String reason) {
            this.version = version.asString();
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
            this.body.append(StandardCharsets.UTF_8.decode(content));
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
            fail("Jetty reported a truncated timeout response");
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
