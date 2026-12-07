/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.upgrade;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0},separate={1},staged={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1ConnectClientAdmissionTest extends AbstractHttpTest {
    private static final String PAYLOAD = "GET /untrusted HTTP/1.1\r\nHost: target.example\r\n\r\n";

    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean oneSlot : new boolean[] { false, true }) {
            for (boolean separate : new boolean[] { false, true }) {
                for (boolean staged : new boolean[] { false, true })
                    result.add(new Object[] { oneSlot, separate, staged });
            }
        }

        return result;
    }

    private final boolean oneSlot;
    private final boolean separate;
    private final boolean staged;

    public Http1ConnectClientAdmissionTest(boolean oneSlot, boolean separate, boolean staged) {
        this.oneSlot = oneSlot;
        this.separate = separate;
        this.staged = staged;
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unconfirmedPayloadCannotEscapeAsRawBytesOrExtraHttpContent() throws Throwable {
        autoCloseNeta(manager -> {
            for (String prefix : new String[] { "", "HTTP/1.1 100 Continue\r\n\r\n", "HTTP/1.1 200 Connection Established\r\nX-Held: value\r\n", "HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\nContent-Length: 6\r\n\r\ndenied" }) {
                for (int kind = 0; kind < 4; kind++) {
                    VirtualPipe pipe = open(manager);
                    ByteBuf payload = ascii(PAYLOAD);

                    try {
                        connect(pipe, false);
                        if (StringUtils.isNotEmpty(prefix)) {
                            free(receiveAndIntBound(pipe, ascii(prefix)));
                        }
                        Object message = kind == 0 ? DefaultHttpByteBuf.newInstance(payload, 0) : kind == 1 ? new DefaultHttpContent(payload) : kind == 2 ? new DefaultLastHttpContent(payload) : payload;
                        try {
                            pipe.channel().sendData(message).get(5, TimeUnit.SECONDS);
                            fail("unconfirmed payload admitted: kind=" + kind + ", prefix=" + prefix);
                        } catch (ExecutionException failure) {
                            assertInstanceOf(HttpProtocolStateException.class, failure.getCause(), failure.toString());
                        }

                        assertTrue(pipe.channelOutbound().isEmpty(), "payload escaped the encoder");

                        pipe.channel().close().get(5, TimeUnit.SECONDS);
                        assertTrue(waitUntil(() -> payload.refCnt() == 0, 1000), "failed send retained the payload: kind=" + kind + ", prefix=" + prefix + ", refs=" + payload.refCnt());
                    } finally {
                        close(pipe);
                    }
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void onlyCompletedSuccessfulHeadersEnableOpaqueOutput() throws Throwable {
        autoCloseNeta(manager -> {
            for (int status : new int[] { 200, 204, 299 }) {
                for (boolean close : new boolean[] { false, true }) {
                    VirtualPipe pipe = open(manager);
                    ByteBuf body = ByteBuf.wrap((PAYLOAD + "\u0000\u00ff").getBytes(StandardCharsets.ISO_8859_1));

                    try {
                        connect(pipe, close);
                        free(receiveAndIntBound(pipe, ascii("HTTP/1.1 100 Continue\r\n\r\n")));
                        free(receiveAndIntBound(pipe, ascii("HTTP/1.1 " + status + " Connected\r\nX-Held: value\r\n")));
                        assertTrue(pipe.channelOutbound().isEmpty());

                        free(receiveAndIntBound(pipe, ascii("\r\n")));
                        List<ByteBuf> output = sendAndOutBound(pipe, DefaultHttpByteBuf.newInstance(body, 0));
                        StringBuilder actual = new StringBuilder();

                        try {
                            for (ByteBuf bytes : output)
                                actual.append(bytes.getString(0, bytes.readableBytes(), StandardCharsets.ISO_8859_1));
                        } finally {
                            free(output);
                        }

                        assertEquals(PAYLOAD + "\u0000\u00ff", actual.toString());
                        assertFalse(pipe.channel().isClose());
                        assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                        assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                    } finally {
                        close(pipe);
                    }

                    assertEquals(0, body.refCnt());
                }
            }
        });
    }

    private void connect(VirtualPipe pipe, boolean close) throws Throwable {
        if (this.staged) {
            DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
            fields.addHeader("host", "target.example:443");
            if (close) {
                fields.addHeader("connection", "close");
            }
            free(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.CONNECT, "target.example:443"), fields, new DefaultLastHttpContent(ByteBuf.EMPTY)));
        } else {
            FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.CONNECT, "target.example:443", ByteBuf.EMPTY);
            request.addHeader("host", "target.example:443");
            if (close) {
                request.addHeader("connection", "close");
            }
            free(sendAndOutBound(pipe, request));
        }
    }

    private VirtualPipe open(NetManager manager) throws Throwable {
        return openVirtualPipe(manager, context -> {
            ProtoConfig limits = new ProtoConfig();
            if (this.oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            if (this.separate) {
                context.addLastEncoder("request", limits, new HttpRequestEncoder());
                context.addLastDecoder("response", limits, new HttpResponseDecoder());
            } else {
                context.addLast("http", limits, new HttpClientDuplex());
            }
            context.addLastDecoder("aggregate", limits, new HttpResponseAggregator());
        }, VrtSoConfig.asClient());
    }

    private void close(VirtualPipe pipe) throws Throwable {
        pipe.channel().closeNow();
        free(drainQueue(pipe.channelInbound()));
        free(drainQueue(pipe.channelOutbound()));
    }
}
