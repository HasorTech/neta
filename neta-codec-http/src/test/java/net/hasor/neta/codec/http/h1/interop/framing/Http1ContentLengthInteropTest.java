/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h1.interop.framing;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.*;
import okhttp3.*;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Http1ContentLengthInteropTest extends AbstractHttpTest {
    @Test
    public void fixedLengthRequestsAgreeWithJettyOverTcp() throws Exception {
        try (Servers servers = new Servers()) {
            for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
                for (String value : new String[] { "0", "000", "3", "\t003 \t" }) {
                    String body = value.indexOf('3') >= 0 ? "abc" : "";
                    String wire = "POST /echo " + version + "\r\nHost: localhost\r\nContent-Length: " + value + "\r\n\r\n" + body;

                    for (int port : servers.ports()) {
                        WireResponse response = exchange(port, wire);
                        assertEquals(200, response.status, version + " port=" + port);
                        assertEquals(body, response.body);
                    }
                }
            }
            assertEquals(8, servers.netaRequests.get());
            assertEquals(8, servers.jettyRequests.get());
        }
    }

    @Test
    public void conflictingLengthsNeverReachEitherApplication() throws Exception {
        assertRejected("Content-Length: 0\r\nContent-Length: 1\r\n");
        assertRejected("Content-Length: 1\r\ncontent-length: 0\r\n");
    }

    @Test
    public void signedLengthsNeverReachEitherApplication() throws Exception {
        assertRejected("Content-Length: +0\r\n");
        assertRejected("Content-Length: -1\r\n");
    }

    @Test
    public void chunkedRequestsAndExtensionsAgreeWithJetty() throws Exception {
        try (Servers servers = new Servers()) {
            for (int port : servers.ports()) {
                for (String encoding : new String[] { "chunked", "ChUnKeD" }) {
                    String wire = "POST /echo HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: " + encoding + "\r\n\r\n3;tag=\"a;b\"\r\nabc\r\n0\r\n\r\n";
                    WireResponse response = exchange(port, wire);
                    assertEquals(200, response.status);
                    assertEquals("abc", response.body);
                }
            }
            assertEquals(2, servers.netaRequests.get());
            assertEquals(2, servers.jettyRequests.get());
        }
    }

    @Test
    public void conflictingFramingUsesNetaStrictPolicyAndAcceptableJettyBodyBoundaries() throws Exception {
        try (Servers servers = new Servers()) {
            int jettyAccepted = 0;
            for (String fields : new String[] { "Content-Length: 0\r\nTransfer-Encoding: chunked\r\n", "Transfer-Encoding: chunked\r\nContent-Length: 0\r\n" }) {
                String wire = "POST /echo HTTP/1.1\r\nHost: localhost\r\n" + fields + "\r\n3\r\nabc\r\n0\r\n\r\n";
                assertEquals(400, exchange(servers.netaListener.getListenPort(), wire).status);
                // RFC 9112 permits rejection or TE precedence, never Content-Length precedence.
                WireResponse jetty = exchange(servers.jettyConnector.getLocalPort(), wire);
                assertTrue(jetty.status == 200 || jetty.status == 400, "Jetty status=" + jetty.status);
                if (jetty.status == 200) {
                    assertEquals("abc", jetty.body);
                    jettyAccepted++;
                }
            }

            assertEquals(0, servers.netaRequests.get());
            assertEquals(jettyAccepted, servers.jettyRequests.get());
        }
    }

    @Test
    public void repeatedChunkedCodingIsRejectedByBothServers() throws Exception {
        assertBadChunkedRequest("Transfer-Encoding: chunked, chunked\r\n", "0\r\n\r\n");
    }

    @Test
    public void malformedChunksCannotBecomeRequestsOrEnablePipelining() throws Exception {
        for (String body : new String[] { "Z\r\n", "3\r\nabcX\r\n", "3\r\nabc\rX" }) {
            assertBadChunkedRequest("Transfer-Encoding: chunked\r\n", body);
        }
    }

    private void assertBadChunkedRequest(String fields, String body) throws Exception {
        try (Servers servers = new Servers()) {
            for (int port : servers.ports()) {
                String wire = "POST /echo HTTP/1.1\r\nHost: localhost\r\n" + fields + "\r\n" + body;
                wire += "GET /sentinel HTTP/1.1\r\nHost: localhost\r\n\r\n";
                assertEquals(400, exchange(port, wire).status, "port=" + port + " fields=" + fields);
            }
            assertEquals(0, servers.netaRequests.get());
            assertEquals(0, servers.jettyRequests.get());
        }
    }

    @Test
    public void okHttpReusesNetaConnectionAcrossDifferentBodyLengths() throws Exception {
        try (Servers servers = new Servers()) {
            OkHttpClient client = new OkHttpClient.Builder().connectTimeout(3, TimeUnit.SECONDS).readTimeout(3, TimeUnit.SECONDS).build();
            try {
                for (String body : new String[] { "", "abc", "a longer second message" }) {
                    Request request = new Request.Builder().url("http://127.0.0.1:" + servers.netaListener.getListenPort() + "/echo").post(RequestBody.create(body, MediaType.get("text/plain"))).build();
                    try (Response response = client.newCall(request).execute()) {
                        assertEquals(200, response.code());
                        assertEquals(body, response.body().string());
                    }
                }
                assertEquals(3, servers.netaRequests.get());
                assertEquals(1, servers.netaListener.getChannelCount());
            } finally {
                client.connectionPool().evictAll();
                client.dispatcher().executorService().shutdownNow();
            }
        }
    }

    private void assertRejected(String fields) throws Exception {
        try (Servers servers = new Servers()) {
            for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
                String wire = "POST /echo " + version + "\r\nHost: localhost\r\n" + fields + "\r\nx";
                for (int port : servers.ports()) {
                    assertEquals(400, exchange(port, wire).status, version + " port=" + port + " fields=" + fields);
                }
            }
            assertEquals(0, servers.netaRequests.get());
            assertEquals(0, servers.jettyRequests.get());
        }
    }

    private static WireResponse exchange(int port, String wire) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", port), 3000);
            socket.setSoTimeout(3000);
            byte[] bytes = wire.getBytes(StandardCharsets.US_ASCII);
            int split = bytes.length / 2;
            socket.getOutputStream().write(bytes, 0, split);
            socket.getOutputStream().flush();
            socket.getOutputStream().write(bytes, split, bytes.length - split);
            socket.getOutputStream().flush();
            InputStream input = socket.getInputStream();
            String statusLine = readLine(input);
            int status = Integer.parseInt(statusLine.split(" ")[1]);
            int length = -1;

            for (String field = readLine(input); StringUtils.isNotEmpty(field); field = readLine(input)) {
                if (field.regionMatches(true, 0, "Content-Length:", 0, 15)) {
                    length = Integer.parseInt(field.substring(15).trim());
                }
            }
            if (status != 200) {
                int remaining = 65536;
                while (input.read() != -1) {
                    assertTrue(--remaining > 0, "error response must terminate the connection");
                }

                return new WireResponse(status, "");
            }

            assertTrue(length >= 0 && length <= 65536, "echo response requires an explicit length");
            byte[] body = input.readNBytes(length);
            assertEquals(length, body.length);
            return new WireResponse(status, new String(body, StandardCharsets.UTF_8));
        }
    }

    private static String readLine(InputStream input) throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        while (line.size() < 8192) {
            int next = input.read();
            if (next < 0) {
                throw new IOException("peer closed before completing response headers");
            }
            if (next == '\n') {
                return line.toString(StandardCharsets.US_ASCII).replace("\r", "");
            }

            line.write(next);
        }
        throw new IOException("response header line exceeds test limit");
    }

    private static final class WireResponse {
        private final int status;
        private final String body;

        private WireResponse(int status, String body) {
            this.status = status;
            this.body = body;
        }

        public int getStatus() {
            return this.status;
        }

        public String getBody() {
            return this.body;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof WireResponse other
                && this.status == other.status
                && java.util.Objects.equals(this.body, other.body);
        }

        @Override
        public int hashCode() {
            int hash = Integer.hashCode(this.status);
            hash = 31 * hash + java.util.Objects.hashCode(this.body);
            return hash;
        }

        @Override
        public String toString() {
            return "WireResponse[status=" + this.status + ", body=" + this.body + "]";
        }
    }

    private static final class Servers implements AutoCloseable {
        private final NetManager      neta          = new NetManager();
        private final Server          jetty         = new Server();
        private final AtomicInteger   netaRequests  = new AtomicInteger();
        private final AtomicInteger   jettyRequests = new AtomicInteger();
        private final NetListen       netaListener;
        private final ServerConnector jettyConnector;

        private Servers() throws Exception {
            this.jettyConnector = new ServerConnector(this.jetty);
            this.jettyConnector.setHost("127.0.0.1");
            this.jettyConnector.setPort(0);
            this.jetty.addConnector(this.jettyConnector);
            this.jetty.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                    byte[] body;
                    try {
                        body = request.getInputStream().readAllBytes();
                    } catch (IOException | org.eclipse.jetty.http.BadMessageException e) {
                        response.setStatus(400);
                        response.setHeader("Connection", "close");
                        response.setContentLength(0);
                        base.setHandled(true);
                        return;
                    }
                    jettyRequests.incrementAndGet();
                    response.setStatus(200);
                    response.setContentLength(body.length);
                    response.getOutputStream().write(body);
                    base.setHandled(true);
                }
            });

            try {
                this.jetty.start();
                this.netaListener = this.neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    ctx.addLast("http", new HttpServerDuplex());
                    ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
                    ctx.addLastDecoder("echo", new ProtoHandler<FullHttpRequest, Object>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) throws Throwable {
                            while (src.hasMore()) {
                                FullHttpRequest request = src.takeMessage();
                                try {
                                    netaRequests.incrementAndGet();
                                    ByteBuf body = request.content().copy();
                                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, body);
                                    response.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.readableBytes()));
                                    context.sendData(response).onFailed(failed -> context.getChannel().closeNow());
                                } finally {
                                    request.release();
                                }
                            }
                            return ProtoStatus.Next;
                        }
                    });
                }, SoConfig.TCP());
            } catch (Exception e) {
                close();
                throw e;
            }
        }

        private int[] ports() {
            return new int[] { this.jettyConnector.getLocalPort(), this.netaListener.getListenPort() };
        }

        @Override
        public void close() throws Exception {
            try {
                this.neta.shutdown();
            } finally {
                this.jetty.stop();
                this.jetty.join();
            }
        }
    }
}
