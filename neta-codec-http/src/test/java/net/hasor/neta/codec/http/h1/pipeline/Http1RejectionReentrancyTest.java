/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.pipeline;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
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
public class Http1RejectionReentrancyTest extends AbstractHttpTest {
    private final boolean oneSlot;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    public Http1RejectionReentrancyTest(boolean oneSlot) {
        this.oneSlot = oneSlot;
    }

    @Test
    public void streamedOversizeBodyDoesNotDiscardTheNextRequest() throws Throwable {
        check("Transfer-Encoding: chunked\r\n", "1\r\na\r\n2\r\nbc\r\n0\r\n\r\n", 2, 413);
    }

    @Test
    public void unsupportedExpectationDoesNotDiscardTheNextRequest() throws Throwable {
        check("Expect: unsupported\r\nContent-Length: 3\r\n", "abc", 8, 417);
    }

    private void check(String fields, String body, int limit, int status) throws Throwable {
        autoCloseNeta(neta -> {
            String next = "GET /next HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n\r\nab";
            for (int nextPrefix : new int[] { 0, next.indexOf("localhost") + 3, next.length() - 1, next.length() }) {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                    ProtoConfig config = new ProtoConfig();
                    if (this.oneSlot) {
                        config.setRcvSlotSize(1);
                        config.setSndSlotSize(1);
                    }
                    ctx.addLast("http", config, new HttpServerDuplex());
                    ctx.addLastDecoder("aggregate", config, new HttpRequestAggregator(limit));
                }, VrtSoConfig.asServer());
                try {
                    String post = "POST /reject HTTP/1.1\r\nHost: localhost\r\n" + fields + "\r\n" + body;
                    List<ByteBuf> response = receiveAndOutBound(pipe, ascii(post + next.substring(0, nextPrefix)));
                    String wire = text(response);
                    String prefix = "HTTP/1.1 " + status + " ";
                    assertTrue(wire.startsWith(prefix), wire);
                    assertEquals(0, wire.lastIndexOf(prefix), "duplicate rejection: " + wire);
                    assertFalse(pipe.channel().isClose());

                    List<HttpObject> requests = receiveAndIntBound(pipe, ascii(next.substring(nextPrefix)));
                    try {
                        assertEquals(1, requests.size(), "nextPrefix=" + nextPrefix);
                        FullHttpRequest request = (FullHttpRequest) requests.get(0);
                        assertEquals("/next", request.uri());
                        assertEquals(2, request.content().readableBytes());
                        assertEquals("ab", request.content().getString(0, 2, StandardCharsets.US_ASCII));
                    } finally {
                        free(requests);
                    }

                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                    assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                } finally {
                    pipe.channel().closeNow();
                    free(drainQueue(pipe.channelInbound()));
                    free(drainQueue(pipe.channelOutbound()));
                }
            }
        });
    }
}
