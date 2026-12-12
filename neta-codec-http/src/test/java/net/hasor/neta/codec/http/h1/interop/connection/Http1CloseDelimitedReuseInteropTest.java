/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.connection;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class Http1CloseDelimitedReuseInteropTest {
    @ParameterizedTest
    @CsvSource({ "false,false", "true,false", "false,true", "true,true" })
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeDelimitedHeadersRejectLaterRequestsWhileReadingTheCurrentResponse(boolean alreadyPipelined, boolean staged) throws Exception {
        try (Peer peer = new Peer(staged ? 16 : 1)) {
            peer.request(HttpMethod.GET, "/first");
            if (alreadyPipelined) {
                peer.request(HttpMethod.GET, "/already-pipelined");
            }

            peer.write("HTTP/1.1 200 OK\r\n\r\npart-");
            peer.awaitHeaders();
            ExecutionException rejection;
            if (staged) {
                DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                fields.addHeader(HttpHeaderNames.HOST, "localhost");
                fields.addHeader(HttpHeaderNames.CONTENT_LENGTH, "4");
                ByteBuf content = ByteBuf.wrap("late".getBytes(StandardCharsets.US_ASCII));
                Object[] batch = { new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/too-late"), fields, new DefaultLastHttpContent(content) };
                rejection = assertThrows(ExecutionException.class, () -> peer.client.sendData(batch).get(5, TimeUnit.SECONDS));
                assertTrue(content.isFree(), "rejected batch retained its body");
            } else {
                rejection = assertThrows(ExecutionException.class, () -> peer.client.sendData(request(HttpMethod.GET, "/too-late")).get(5, TimeUnit.SECONDS));
            }
            assertInstanceOf(HttpProtocolStateException.class, rejection.getCause());
            assertFalse(peer.client.isClose(), "the current response has not received EOF");
            assertFalse(peer.client.isOutputClosed(), "no transport shutdown before the response ends");
            assertTrue(peer.responses.isEmpty());

            peer.write("rest");
            peer.socket.shutdownOutput();
            peer.assertResponse(200, "part-rest");
            assertEquals(-1, peer.input.read(), "late request leaked to the wire or output failed to close");
            assertTrue(peer.responses.isEmpty());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cleanEofCompletesTheResponseAndClosesTheOtherDirection() throws Exception {
        try (Peer peer = new Peer()) {
            peer.request(HttpMethod.GET, "/first");
            peer.write("HTTP/1.1 200 OK\r\n\r\nbody");
            peer.awaitHeaders();
            assertTrue(peer.responses.isEmpty());

            peer.socket.shutdownOutput();
            peer.assertResponse(200, "body");
            assertEquals(-1, peer.input.read());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "HEAD", "304", "FIXED", "CHUNKED" })
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void selfDelimitedResponsesKeepTheConnectionReusable(String form) throws Exception {
        try (Peer peer = new Peer()) {
            peer.request(StringUtils.equals("HEAD", form) ? HttpMethod.HEAD : HttpMethod.GET, "/first");
            switch (form) {
                case "HEAD":
                    peer.write("HTTP/1.1 200 OK\r\n\r\n");
                    peer.assertResponse(200, "");
                    break;
                case "304":
                    peer.write("HTTP/1.1 304 Not Modified\r\n\r\n");
                    peer.assertResponse(304, "");
                    break;
                case "FIXED":
                    peer.write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
                    peer.assertResponse(200, "ok");
                    break;
                case "CHUNKED":
                    peer.write("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n");
                    peer.assertResponse(200, "ok");
                    break;
                default:
                    throw new AssertionError(form);
            }

            peer.request(HttpMethod.GET, "/reused");
            peer.write("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nnext");
            peer.assertResponse(200, "next");
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitCloseOnAnInformationalResponseStillWaitsForTheFinalResponse() throws Exception {
        try (Peer peer = new Peer()) {
            peer.request(HttpMethod.GET, "/first");
            peer.write("HTTP/1.1 103 Early Hints\r\nConnection: close\r\n\r\n");
            peer.assertResponse(103, "");
            assertFalse(peer.client.isClose());
            assertFalse(peer.client.isOutputClosed());

            peer.write("HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nend");
            peer.assertResponse(200, "end");
            assertEquals(-1, peer.input.read());
        }
    }

    private static FullHttpRequest request(HttpMethod method, String path) {
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, method, path);
        request.addHeader(HttpHeaderNames.HOST, "localhost");
        return request;
    }

    private static final class Peer implements AutoCloseable {
        private final NetManager                      manager   = new NetManager();
        private final BlockingQueue<Boolean>          headers   = new LinkedBlockingQueue<>();
        private final BlockingQueue<FullHttpResponse> responses = new LinkedBlockingQueue<>();
        private final NetChannel                      client;
        private final Socket                          socket;
        private final BufferedReader                  input;

        private Peer() throws Exception {
            this(1);
        }

        private Peer(int sendSlots) throws Exception {
            try (ServerSocket listen = new ServerSocket()) {
                listen.bind(new InetSocketAddress("127.0.0.1", 0));
                listen.setSoTimeout(5000);
                this.client = this.manager.connectSync(new InetSocketAddress("127.0.0.1", listen.getLocalPort()), ctx -> {
                    ProtoConfig limits = new ProtoConfig();
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(sendSlots);
                    ctx.addLast("http", limits, new HttpClientDuplex());
                    ctx.addLastDecoder("headers", limits, (context, src, dst) -> {
                        while (src.hasMore() && dst.hasSlot()) {
                            HttpObject part = (HttpObject) src.takeMessage();
                            if (part instanceof LastHttpHeaders) {
                                this.headers.add(Boolean.TRUE);
                            }
                            dst.offerMessage(part);
                        }
                        return ProtoStatus.Next;
                    });
                    ctx.addLastDecoder("aggregate", limits, new HttpResponseAggregator());
                    ctx.addLastDecoder("capture", limits, (context, src, dst) -> {
                        while (src.hasMore()) {
                            this.responses.add((FullHttpResponse) src.takeMessage());
                        }
                        return ProtoStatus.Next;
                    });
                }, TcpProvider.newConfig());
                this.socket = listen.accept();
                this.socket.setSoTimeout(5000);
                this.input = new BufferedReader(new InputStreamReader(this.socket.getInputStream(), StandardCharsets.US_ASCII));
            } catch (Exception | Error failure) {
                this.manager.shutdown();
                throw failure;
            }
        }

        private void request(HttpMethod method, String path) throws Exception {
            this.client.sendData(Http1CloseDelimitedReuseInteropTest.request(method, path)).get(5, TimeUnit.SECONDS);
            assertEquals(method.name() + " " + path + " HTTP/1.1", this.input.readLine());

            for (int count = 0; count < 32; count++) {
                String field = this.input.readLine();
                assertNotNull(field);
                if (field.isEmpty()) {
                    return;
                }
            }
            fail("missing request header terminator");
        }

        private void write(String wire) throws IOException {
            this.socket.getOutputStream().write(wire.getBytes(StandardCharsets.US_ASCII));
            this.socket.getOutputStream().flush();
        }

        private void awaitHeaders() throws InterruptedException {
            assertNotNull(this.headers.poll(5, TimeUnit.SECONDS));
        }

        private void assertResponse(int status, String content) throws InterruptedException {
            FullHttpResponse response = this.responses.poll(5, TimeUnit.SECONDS);
            assertNotNull(response, "response did not complete");
            try {
                assertFalse(response.isBad());
                assertEquals(status, response.status().code());
                assertEquals(content, response.content().getString(0, response.content().readableBytes(), StandardCharsets.US_ASCII));
            } finally {
                response.release();
            }
        }

        @Override
        public void close() throws Exception {
            try {
                this.socket.close();
            } finally {
                try {
                    this.manager.shutdown();
                } finally {
                    FullHttpResponse response;
                    while ((response = this.responses.poll()) != null) {
                        response.release();
                    }
                }
            }
        }
    }
}
