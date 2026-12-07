/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "scheme={0},proxy={1},aggregate={2},oneSlot={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2SchemeForwardingTest extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String scheme : new String[] { "http", "https", "web+demo", "HtTpS", "WEB+Demo" }) {
            for (String proxy : new String[] { null, "", "http", "https, http" }) {
                for (boolean aggregate : new boolean[] { false, true }) {
                    for (boolean oneSlot : new boolean[] { false, true })
                        result.add(new Object[] { scheme, proxy, aggregate, oneSlot });
                }
            }
        }

        return result;
    }

    private final String  scheme;
    private final String  proxy;
    private final boolean aggregate;
    private final boolean oneSlot;

    public Http2SchemeForwardingTest(String scheme, String proxy, boolean aggregate, boolean oneSlot) {
        this.scheme = scheme;
        this.proxy = proxy;
        this.aggregate = aggregate;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void schemeAndProxyFieldsSurviveCopyAndForwardingIndependently() throws Throwable {
        autoCloseNeta(manager -> {
            ProtoConfig limits = new ProtoConfig();
            if (this.oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            VirtualPipe front = openVirtualPipe(manager, ctx -> {
                ctx.addLast("h2", limits, new Http2ObjectDuplex(true));
                if (this.aggregate) {
                    ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                }
            }, VrtSoConfig.asServer());
            VirtualPipe back = openVirtualPipe(manager, ctx -> ctx.addLast("h2", limits, new Http2ObjectDuplex(false)), VrtSoConfig.asClient());
            HttpHeaders source = headers(":method", "GET", ":path", "/forward", ":authority", "example.test");
            List<HttpObject> decoded = new ArrayList<>();
            List<HttpObject> copies = new ArrayList<>();
            List<Http2Frame> encoded = new ArrayList<>();

            try {
                source.addHeader(":scheme", this.scheme, true);
                if (this.proxy != null) {
                    source.addHeader("x-forwarded-proto", this.proxy);
                }
                decoded.addAll(receiveAndIntBound(front, Http2Frame.headers(1, 5, new HpackEncoder(4096).encode(source))));
                assertFalse(decoded.isEmpty());
                for (HttpObject object : decoded) {
                    assertFalse(object.isBad(), object.badReason());
                    if (object instanceof HttpRequest) {
                        assertEquals(this.scheme, ((HttpRequest) object).scheme());
                        assertTrue(((HttpRequest) object).isSchemeSensitive());
                    }
                    if (object instanceof FullHttpRequest) {
                        copies.add(new DefaultFullHttpRequest(new DefaultHttpRequest((HttpRequest) object), new HttpHeaders[] { (HttpHeaders) object }, ByteBuf.EMPTY));
                    } else if (object instanceof HttpRequest) {
                        copies.add(new DefaultHttpRequest((HttpRequest) object));
                    } else if (object instanceof LastHttpHeaders) {
                        copies.add(new DefaultLastHttpHeaders().appendHeaders((HttpHeaders) object).streamId(1));
                    } else if (object instanceof LastHttpContent) {
                        copies.add(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1));
                    } else {
                        fail("unexpected decoded object: " + object);
                    }
                }
                free(decoded);
                decoded.clear();
                for (int i = 0; i < copies.size(); i++)
                    encoded.addAll(sendAndOutBound(back, copies.set(i, null)));
                assertTrue(back.channelOutboundErrors().isEmpty(), back.channelOutboundErrors().toString());
                Http2Frame frame = findFrame(encoded, Http2FrameType.HEADERS);
                assertNotNull(frame, encoded.toString());
                HttpHeaders forwarded = decodeHeaderBlock(frame);
                try {
                    assertEquals(StringUtils.lowerCase(this.scheme, Locale.ROOT), forwarded.getString(":scheme"));
                    assertEquals(this.proxy == null ? List.of() : List.of(this.proxy), forwarded.getValues("x-forwarded-proto"));
                    List<Boolean> sensitivity = new ArrayList<>();
                    forwarded.forEachHeader((name, value, sensitive) -> {
                        if (StringUtils.equals(name, ":scheme")) {
                            sensitivity.add(sensitive);
                        }
                    });
                    assertEquals(List.of(true), sensitivity);
                } finally {
                    forwarded.release();
                }
                assertTrue(front.channelInboundErrors().isEmpty(), front.channelInboundErrors().toString());
            } finally {
                source.release();
                free(decoded);
                free(copies);
                free(encoded);
                front.channel().closeNow();
                back.channel().closeNow();
            }
        });
    }
}
