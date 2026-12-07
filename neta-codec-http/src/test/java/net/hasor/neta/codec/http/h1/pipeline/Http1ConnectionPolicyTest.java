/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.pipeline;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "version={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1ConnectionPolicyTest extends AbstractHttpTest {
    private final HttpVersion version;
    private final boolean     oneSlot;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { HttpVersion.HTTP_1_0, false }, new Object[] { HttpVersion.HTTP_1_1, false }, new Object[] { HttpVersion.HTTP_1_0, true }, new Object[] { HttpVersion.HTTP_1_1, true });
    }

    public Http1ConnectionPolicyTest(HttpVersion version, boolean oneSlot) {
        this.version = version;
        this.oneSlot = oneSlot;
    }

    @Test
    public void closeExtensionIsNotTheCloseOption() throws Throwable {
        check("Connection: x-close\r\n", this.version == HttpVersion.HTTP_1_1);
    }

    @Test
    public void keepAliveExtensionIsNotTheKeepAliveOption() throws Throwable {
        check("Connection: x-keep-alive\r\n", this.version == HttpVersion.HTTP_1_1);
    }

    @Test
    public void closeWinsAcrossSeparateConnectionFields() throws Throwable {
        check("Connection: keep-alive\r\nConnection: CLOSE\r\n", false);
        check("Connection: CLOSE\r\nConnection: keep-alive\r\n", false);
    }

    @Test
    public void exactCloseTokenWinsInsideAList() throws Throwable {
        check("Connection: keep-alive, \tClOsE\t , x-option\r\n", false);
    }

    @Test
    public void http10ExplicitPersistenceIsAdvertisedInTheResponse() throws Throwable {
        check("Connection: x-option, \tKeEp-AlIvE\t\r\n", true);
    }

    private void check(String fields, boolean persistent) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (this.oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                ctx.addLast("http", limits, new HttpServerDuplex());
                ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator(2));
            }, VrtSoConfig.asServer());
            try {
                pipe.channel().receiveData(ascii("POST / " + this.version.text() + "\r\nHost: localhost\r\n" + fields + "Content-Length: 3\r\n\r\nabc"));
                if (!persistent) {
                    assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000), "automatic response did not initiate close");

                    pipe.channel().close().get(3, TimeUnit.SECONDS);
                }
                List<ByteBuf> response = receiveAndOutBound(pipe);
                String wire = text(response);
                assertTrue(wire.startsWith(this.version.text() + " 413 "), wire);
                assertEquals(0, wire.lastIndexOf(this.version.text() + " 413 "), "duplicate automatic response: " + wire);
                assertEquals(!persistent, wire.contains("connection: close\r\n"), wire);
                if (persistent && this.version == HttpVersion.HTTP_1_0) {
                    assertTrue(wire.contains("connection: keep-alive\r\n"), wire);
                }
                if (persistent) {
                    assertFalse(pipe.channel().isClose());

                    List<HttpObject> next = receiveAndIntBound(pipe, ascii("GET /next " + this.version.text() + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n"));
                    try {
                        assertEquals(1, next.size());
                        assertEquals("/next", ((FullHttpRequest) next.get(0)).uri());
                    } finally {
                        free(next);
                    }
                }
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }
}
