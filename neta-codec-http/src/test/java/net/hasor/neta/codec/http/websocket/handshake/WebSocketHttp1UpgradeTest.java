/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.handshake;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.websocket.AbstractWebSocketTest;
import net.hasor.neta.codec.http.websocket.WebSocketClientHandshakeDuplex;
import net.hasor.neta.codec.http.websocket.WebSocketRegistry;
import net.hasor.neta.codec.http.websocket.WebSocketVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0}, aggregate={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class WebSocketHttp1UpgradeTest extends AbstractWebSocketTest {
    private static final String  HEAD = "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n";
    private static final String  KEY  = "dGhlIHNhbXBsZSBub25jZQ==";
    private final        boolean oneSlot;
    private final        boolean aggregate;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { true, false }, new Object[] { false, true }, new Object[] { true, true });
    }

    public WebSocketHttp1UpgradeTest(boolean oneSlot, boolean aggregate) {
        this.oneSlot = oneSlot;
        this.aggregate = aggregate;
    }

    @Test
    public void rfc6455ValidatesBeforeForwardingCoalescedFirstFrame() throws Throwable {
        byte[] frame = buildRfc6455Frame(1, true, false, null, "hello".getBytes(StandardCharsets.US_ASCII));
        checkEverySplit(WebSocketVersion.V13, concat((HEAD + "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n").getBytes(StandardCharsets.US_ASCII), frame), frame);
    }

    @Test
    public void hixieValidatesSixteenOpaqueChallengeBytesBeforeForwardingFirstFrame() throws Throwable {
        byte[] frame = buildHixieTextFrame("hello");
        checkEverySplit(WebSocketVersion.V0, concat((HEAD + "\r\n").getBytes(StandardCharsets.US_ASCII), challenge(), frame), frame);
    }

    @Test
    public void invalidAcceptCannotPublishAnUpgradedContextOrCoalescedPayload() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = client(neta, WebSocketVersion.V13);
            try {
                free(sendAndOutBound(pipe, request(WebSocketVersion.V13)));
                List<HttpObject> received = receiveAndIntBound(pipe, ascii(HEAD + "Sec-WebSocket-Accept: incorrect\r\n\r\nopaque"));
                try {
                    assertTrue(received.isEmpty(), received.toString());
                    assertNull(WebSocketRegistry.resolve(pipe.channel()));
                    assertTrue(pipe.channel().isClose());
                } finally {
                    free(received);
                }
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void hixieDoesNotPublishAContextForAPartialOrInvalidChallenge() throws Throwable {
        autoCloseNeta(neta -> {
            for (int length : new int[] { 0, 7, 15, 16 }) {
                VirtualPipe pipe = client(neta, WebSocketVersion.V0);
                try {
                    free(sendAndOutBound(pipe, request(WebSocketVersion.V0)));
                    byte[] invalid = Arrays.copyOf(challenge(), length);
                    if (length == 16) {
                        invalid[15] ^= 1;
                    }
                    List<HttpObject> received = receiveAndIntBound(pipe, ByteBuf.wrap(concat((HEAD + "\r\n").getBytes(StandardCharsets.US_ASCII), invalid)));
                    try {
                        assertTrue(received.isEmpty(), received.toString());
                        assertNull(WebSocketRegistry.resolve(pipe.channel()));
                        assertEquals(length == 16, pipe.channel().isClose());
                    } finally {
                        free(received);
                    }
                } finally {
                    pipe.channel().closeNow();
                }
            }
        });
    }

    private void checkEverySplit(WebSocketVersion version, byte[] wire, byte[] frame) throws Throwable {
        autoCloseNeta(neta -> {
            for (int split = 0; split <= wire.length; split++) {
                VirtualPipe pipe = client(neta, version);
                List<HttpObject> received = new ArrayList<>();

                try {
                    free(sendAndOutBound(pipe, request(version)));
                    received.addAll(receiveAndIntBound(pipe, ByteBuf.wrap(Arrays.copyOfRange(wire, 0, split))));
                    received.addAll(receiveAndIntBound(pipe, ByteBuf.wrap(Arrays.copyOfRange(wire, split, wire.length))));

                    assertTrue(pipe.channelInboundErrors().isEmpty(), "split=" + split + " " + pipe.channelInboundErrors());
                    assertNotNull(WebSocketRegistry.resolve(pipe.channel()), "split=" + split);

                    List<ByteBuf> contents = new ArrayList<>();
                    for (HttpObject object : received) {
                        assertInstanceOf(HttpByteBuf.class, object, object.getClass().getName());
                        contents.add(((HttpByteBuf) object).content().retain());
                    }
                    assertArrayEquals(frame, bytes(contents.toArray(new ByteBuf[0])), "split=" + split);
                } finally {
                    free(received);
                    pipe.channel().closeNow();
                }
            }
        });
    }

    private VirtualPipe client(NetManager neta, WebSocketVersion version) throws Throwable {
        return openVirtualPipe(neta, ctx -> {
            ProtoConfig limits = new ProtoConfig();
            if (this.oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }

            ctx.addLast("http", limits, new HttpClientDuplex());
            if (this.aggregate) {
                ctx.addLastDecoder("aggregate", limits, new HttpResponseAggregator());
            }
            ctx.addLast("ws", limits, new WebSocketClientHandshakeDuplex(version));
        }, VrtSoConfig.asClient());
    }

    private static FullHttpRequest request(WebSocketVersion version) {
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/chat", version == WebSocketVersion.V0 ? ascii("abcdefgh") : ByteBuf.EMPTY);
        request.addHeader(HttpHeaderNames.HOST, "localhost");
        request.addHeader(HttpHeaderNames.UPGRADE, "websocket");
        request.addHeader(HttpHeaderNames.CONNECTION, "Upgrade");
        request.addHeader(HttpHeaderNames.ORIGIN, "http://localhost");
        if (version == WebSocketVersion.V0) {
            request.addHeader(HttpHeaderNames.SEC_WEBSOCKET_KEY1, "1 2");
            request.addHeader(HttpHeaderNames.SEC_WEBSOCKET_KEY2, "3 4");
            request.addHeader(HttpHeaderNames.CONTENT_LENGTH, "8");
        } else {
            request.addHeader(HttpHeaderNames.SEC_WEBSOCKET_VERSION, "13");
            request.addHeader(HttpHeaderNames.SEC_WEBSOCKET_KEY, KEY);
        }
        return request;
    }

    private static byte[] challenge() throws Exception {
        ByteBuffer input = ByteBuffer.allocate(16).putInt(12).putInt(34).put("abcdefgh".getBytes(StandardCharsets.US_ASCII));
        return MessageDigest.getInstance("MD5").digest(input.array());
    }
}
