/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import static org.junit.jupiter.api.Assertions.assertTrue;

abstract class Http1RequestSemanticsTestSupport extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { HttpVersion.HTTP_1_0, false }, new Object[] { HttpVersion.HTTP_1_0, true }, new Object[] { HttpVersion.HTTP_1_1, false }, new Object[] { HttpVersion.HTTP_1_1, true });
    }

    final HttpVersion version;

    private final boolean oneSlot;

    Http1RequestSemanticsTestSupport(HttpVersion version, boolean oneSlot) {
        this.version = version;
        this.oneSlot = oneSlot;
    }

    DefaultFullHttpRequest request(HttpMethod method, ByteBuf body) {
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(this.version, method, "/", body);
        request.addHeader("Host", "example.test");
        if (this.version == HttpVersion.HTTP_1_0) {
            request.addHeader("Connection", "keep-alive");
        }
        return request;
    }

    VirtualPipe open(NetManager neta) throws Throwable {
        ProtoConfig config = new ProtoConfig();
        if (this.oneSlot) {
            config.setRcvSlotSize(1);
            config.setSndSlotSize(1);
        }
        return openVirtualPipe(neta, ctx -> ctx.addLastEncoder("request", config, new HttpRequestEncoder()), VrtSoConfig.asClient());
    }

    String accepted(VirtualPipe pipe, HttpObject message) throws Throwable {
        List<ByteBuf> output = sendAndOutBound(pipe, message);
        try {
            assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());

            StringBuilder text = new StringBuilder();
            for (ByteBuf part : output) {
                text.append(part.getString(0, part.readableBytes(), StandardCharsets.ISO_8859_1));
            }

            return text.toString();
        } finally {
            free(output);
        }
    }

    void rejected(VirtualPipe pipe, HttpObject message) throws Throwable {
        Throwable failure = null;
        try {
            pipe.channel().sendData(message).get(3, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            failure = e.getCause();
        }

        List<ByteBuf> output = drainQueue(pipe.channelOutbound());
        try {
            assertTrue(output.isEmpty(), "invalid object reached the wire");
            if (!(failure instanceof HttpProtocolException)) {
                assertTrue(waitUntil(() -> pipe.channelOutboundErrors().stream().anyMatch(HttpProtocolException.class::isInstance), 3000), "missing protocol error: " + failure + "; events=" + pipe.channelOutboundErrors());
            }
            assertTrue(waitUntil(() -> pipe.channel().isClose(), 3000), "invalid request left a reusable connection");
        } finally {
            free(output);
            pipe.channel().closeNow();
        }
    }
}
