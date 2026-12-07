/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "version={0},aggregate={1},oneSlot={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1RequestSchemeTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
            for (boolean aggregate : new boolean[] { false, true }) {
                for (boolean oneSlot : new boolean[] { false, true })
                    result.add(new Object[] { version, aggregate, oneSlot });
            }
        }

        return result;
    }

    private final HttpVersion version;
    private final boolean     aggregate;
    private final boolean     oneSlot;

    public Http1RequestSchemeTest(HttpVersion version, boolean aggregate, boolean oneSlot) {
        this.version = version;
        this.aggregate = aggregate;
        this.oneSlot = oneSlot;
    }

    @Test
    public void reconstructedSchemeSurvivesFragmentationCopyAndSourceRelease() throws Throwable {
        autoCloseNeta(manager -> {
            for (String[] sample : new String[][] { { "GET", "/path?next=https://ignored.test", "http" }, { "GET", "//not-an-authority/path", "http" }, { "GET", "https://[2001:db8::1]:8443/path", "https" }, { "GET", "HtTp://[v1.a:b]/path?", "HtTp" }, { "GET", "web+demo:/opaque?query", "web+demo" }, { "OPTIONS", "*", "http" }, { "CONNECT", "[::1]:443", null } }) {
                for (int chunk : new int[] { 1, 7, 1024 }) {
                    ProtoConfig limits = new ProtoConfig();
                    if (this.oneSlot) {
                        limits.setRcvSlotSize(1);
                        limits.setSndSlotSize(1);
                    }
                    VirtualPipe pipe = openVirtualPipe(manager, ctx -> {
                        ctx.addLast("http", limits, new HttpServerDuplex());
                        if (this.aggregate) {
                            ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                        }
                    }, VrtSoConfig.asServer());
                    String wire = sample[0] + " " + sample[1] + " " + this.version.text() + "\r\nHost: ignored.test\r\nX-Forwarded-Proto: https, http\r\nConnection: keep-alive\r\n\r\n";
                    List<HttpObject> objects = new ArrayList<>();
                    DefaultHttpRequest copy = null;

                    try {
                        for (int offset = 0; offset < wire.length(); offset += chunk) {
                            objects.addAll(receiveAndIntBound(pipe, ascii(wire.substring(offset, Math.min(wire.length(), offset + chunk)))));
                        }
                        HttpRequest request = (HttpRequest) objects.stream().filter(value -> value instanceof HttpRequest).findFirst().orElseThrow();
                        assertEquals(sample[2], request.scheme(), sample[1]);
                        assertFalse(request.isSchemeSensitive());

                        List<String> proxyValues = new ArrayList<>();
                        for (HttpObject object : objects) {
                            if (object instanceof HttpHeaders) {
                                proxyValues.addAll(((HttpHeaders) object).getValues("x-forwarded-proto"));
                            }
                        }

                        assertEquals(List.of("https, http"), proxyValues);

                        copy = new DefaultHttpRequest(request);
                        free(objects);
                        objects.clear();

                        assertEquals(sample[2], copy.scheme());
                        assertEquals(sample[1], copy.uri());
                        assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                    } finally {
                        if (copy != null) {
                            copy.release();
                        }
                        free(objects);
                        free(receiveAndOutBound(pipe));
                        pipe.channel().closeNow();
                    }
                }
            }
        });
    }
}
