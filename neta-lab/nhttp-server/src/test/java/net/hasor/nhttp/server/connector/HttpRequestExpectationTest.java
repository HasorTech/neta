/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeEvent;
import net.hasor.nhttp.server.ServerConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "routed={0}, oneSlot={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class HttpRequestExpectationTest {

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { false, false }, { false, true }, { true, false }, { true, true } });
    }

    private final boolean routed;
    private final boolean oneSlot;

    public HttpRequestExpectationTest(boolean routed, boolean oneSlot) {
        this.routed = routed;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http10IgnoresContinueWithoutLosingTheRequestBody() throws Throwable {
        exchange(HttpVersion.HTTP_1_0);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11SendsContinueBeforeTheBodyAndKeepsTheFinalResponseAssociated() throws Throwable {
        exchange(HttpVersion.HTTP_1_1);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void supportedChunkedListsStillReachTheServlet() throws Throwable {
        for (String encoding : new String[] { "chunked", "ChUnKeD", ", , chunked, ,", "\r\nTransfer-Encoding: , chunked,\r\nTransfer-Encoding: ," }) {
            exchange(HttpVersion.HTTP_1_1, "Transfer-Encoding: " + encoding + "\r\n", "2\r\nab\r\n0\r\n\r\n");
        }
    }

    private void exchange(HttpVersion version) throws Throwable {
        exchange(version, "Content-Length: 2\r\n", "ab");
    }

    private void exchange(HttpVersion version, String framing, String wireContent) throws Throwable {
        NetManager manager = new NetManager();
        Requests requests = new Requests();
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        CountDownLatch finalSent = new CountDownLatch(1);
        VrtSoConfig limits = VrtSoConfig.asServer();
        if (this.oneSlot) {
            limits.setRcvSlotSize(1);
            limits.setSndSlotSize(1);
        }
        ProtoInitializer initializer = PipelineFactory.createHttpPipeline(ServerConfig.builder().http2(this.routed).build(), requests, false, null);
        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), initializer, limits);
            channel.subscribe(p -> p.isOutbound() && p.isSuccess(), SubscribeMode.SYNC, p -> {
                if (p.getData() instanceof ByteBuf data) {
                    wire.writeBytes(data.asByteArray());
                    if (wire.toString(StandardCharsets.US_ASCII).endsWith("\r\n\r\nok")) {
                        finalSent.countDown();
                    }
                }
            });

            channel.receiveData(ascii("POST /upload " + version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n" + "Expect: 100-continue\r\n" + framing + "\r\n"));

            assertFalse(channel.isClose(), "a supported expectation closed the connection");
            assertEquals(1, requests.dispatched);
            String interim = version.equals(HttpVersion.HTTP_1_0) ? "" : "HTTP/1.1 100 Continue\r\n\r\n";
            assertEquals(interim, wire.toString(StandardCharsets.US_ASCII));

            channel.receiveData(ascii(wireContent));
            StringBuilder body = new StringBuilder();
            while (!requests.body.isComplete()) {
                HttpContent content = requests.body.read(1, TimeUnit.SECONDS);
                assertNotNull(content, "body was lost after expectation handling");
                try {
                    body.append(content.content().getString(0, content.content().readableBytes(), StandardCharsets.US_ASCII));
                } finally {
                    content.release();
                }
            }
            assertEquals("ab", body.toString());
            requests.body.close();

            DefaultHttpHeaders headers = new DefaultHttpHeaders();
            headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, "2");
            headers.addHeader(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
            try {
                requests.response.sendHeaders(200, headers, false);
            } finally {
                headers.release();
            }
            requests.response.sendContent(ascii("ok"), true);

            assertTrue(finalSent.await(3, TimeUnit.SECONDS), "final response was not sent");
            assertTrue(wire.toString(StandardCharsets.US_ASCII).endsWith("\r\n\r\nok"), wire.toString(StandardCharsets.US_ASCII));
            assertFalse(channel.isClose());

            channel.receiveData(ascii("GET /next " + version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n"));
            assertEquals(2, requests.dispatched, "the final response must allow the next request");
        } finally {
            manager.shutdown();
            if (requests.body != null) {
                requests.body.close();
            }
        }
    }

    private static ByteBuf ascii(String text) {
        return ByteBuf.wrap(text.getBytes(StandardCharsets.US_ASCII));
    }

    private static final class Requests implements RequestDispatchCallback {
        private int          dispatched;
        private BodyChannel  body;
        private ResponseSink response;

        @Override
        public void onHttpRequest(ProtoContext context, HttpRequest request, HttpHeaders headers, BodyChannel body, ResponseSink response, NetChannel channel, boolean secure) {
            this.dispatched++;
            this.body = body;
            this.response = response;
            request.release();
            headers.release();
        }

        @Override
        public void onWebSocketOpen(ProtoContext context, WebSocketHandshakeEvent event, NetChannel channel, boolean secure) {
            fail("unexpected protocol switch");
        }

        @Override
        public void onConnectionOpen(NetChannel channel) {
        }

        @Override
        public void onConnectionClose(NetChannel channel) {
        }
    }
}
