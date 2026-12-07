/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.aggregation;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpAggregatorRejectedEofTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean oneSlot;

    public HttpAggregatorRejectedEofTest(boolean oneSlot) {
        this.oneSlot = oneSlot;
    }

    @Test
    public void rejectedOversizeBodyMayEndWithoutAnotherTerminalObject() throws Throwable {
        check(413);
    }

    @Test
    public void rejectedExpectationMayEndWithoutAnotherTerminalObject() throws Throwable {
        check(417);
    }

    @Test
    public void acceptedIncompleteBodyStillFailsAtEndOfInput() throws Throwable {
        check(0);
    }

    private void check(int rejection) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (this.oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                ctx.addLastEncoder("response", limits, new HttpResponseEncoder());
                ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator(rejection == 413 ? 2 : 8));
            }, VrtSoConfig.asServer());

            ByteBuf body = ascii("a");

            try {
                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                headers.addHeader(HttpHeaderNames.HOST, "localhost");
                headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, "3");
                if (rejection == 417) {
                    headers.addHeader(HttpHeaderNames.EXPECT, "unsupported");
                }
                // Predecoded objects isolate aggregation EOF from the wire decoder's truncation checks.
                pipe.channel().receiveData(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/"));
                pipe.channel().receiveData(headers);
                pipe.channel().receiveData(new DefaultHttpContent(body));
                String wire = text(receiveAndOutBound(pipe));
                if (rejection == 0) {
                    assertEquals("", wire);
                } else {
                    assertTrue(wire.startsWith("HTTP/1.1 " + rejection + " "), wire);
                    assertEquals(0, body.refCnt());
                }

                assertFalse(pipe.channel().isClose());
                assertTrue(pipe.channelInbound().isEmpty());
                assertTrue(pipe.channelInboundErrors().isEmpty());
                pipe.channel().notifyInputClosed();
                if (rejection == 0) {
                    assertInstanceOf(HttpProtocolException.class, pipe.channelInboundErrors().peek(), pipe.channelInboundErrors().toString());
                } else {
                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                    assertTrue(waitUntil(() -> pipe.channel().isHalfClosed(), 1000));

                    pipe.channel().close().get(3, TimeUnit.SECONDS);
                }

                assertTrue(pipe.channelInbound().isEmpty());
                assertTrue(pipe.channelOutbound().isEmpty());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
                assertEquals(0, body.refCnt());
            }
        });
    }
}
