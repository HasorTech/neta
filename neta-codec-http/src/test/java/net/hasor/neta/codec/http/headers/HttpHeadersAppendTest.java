/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.headers;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class HttpHeadersAppendTest extends AbstractHttpTest {
    private       long              activeAllocations;
    private final List<HttpHeaders> receivedHeaders = new ArrayList<>();

    @BeforeEach
    public void captureAllocations() {
        this.activeAllocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
    }

    @AfterEach
    public void verifyReleasedAllocations() {
        for (HttpHeaders headers : this.receivedHeaders) {
            assertEquals(0, headers.headerSize(), "consumer must release the complete received message");
        }

        assertEquals(this.activeAllocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "test-owned HTTP objects must be released");
    }

    private FullHttpRequest roundTripRequestOnSingleEndedPipes(NetManager neta, FullHttpRequest request) throws Throwable {
        VirtualPipe encoderPipe = openVirtualPipe(neta, ctx -> {
            ctx.addLastEncoder("req-encoder", new HttpRequestEncoder());
        }, VrtSoConfig.asClient());
        String encoded = text(sendAndOutBound(encoderPipe, request));

        VirtualPipe decoderPipe = openVirtualPipe(neta, ctx -> {
            ctx.addLastDecoder("req-decoder", new HttpRequestDecoder());
            ctx.addLastDecoder("req-agg", new HttpRequestAggregator());
        }, VrtSoConfig.asServer());
        FullHttpRequest result = (FullHttpRequest) receiveAndIntBound(decoderPipe, ascii(encoded)).get(0);
        this.receivedHeaders.add(result);
        return result;
    }

    @Test
    public void testAppendDefaultHttpHeadersSurvivesSourceRelease() throws Throwable {
        autoCloseNeta(neta -> {
            DefaultHttpHeaders source = new DefaultHttpHeaders();
            source.addHeader("X-Test", "value-1");
            FullHttpRequest request = emptyFullRequestGet(HttpMethod.GET, "/append/default");
            request.addHeader("Host", "example.test");
            request.appendHeaders(source);
            source.release();

            FullHttpRequest target = roundTripRequestOnSingleEndedPipes(neta, request);
            try {
                assertEquals("value-1", target.getString("X-Test"));
                assertTrue(target.containsHeader("x-test"));
            } finally {
                target.release();
            }
        });
    }

    @Test
    public void testAppendDefaultHttpHeadersPreservesRepeatedValues() throws Throwable {
        autoCloseNeta(neta -> {
            FullHttpRequest request = emptyFullRequestGet(HttpMethod.GET, "/append/generic");
            request.addHeader("Host", "example.test");
            DefaultHttpHeaders source = new DefaultHttpHeaders();
            source.addHeader("X-Test", "value-1");
            source.addHeader("X-Test", "value-2");
            source.addHeader("Content-Type", "text/plain");
            request.appendHeaders(source);
            source.release();

            FullHttpRequest target = roundTripRequestOnSingleEndedPipes(neta, request);
            try {
                assertEquals("value-1", target.getString("X-Test"));
                assertEquals(2, target.getValues("X-Test").size());
                assertEquals("text/plain", target.getString("Content-Type"));
            } finally {
                target.release();
            }
        });
    }

    @Test
    public void testAppendHeadersPreservesDistinctHeaderNames() throws Throwable {
        autoCloseNeta(neta -> {
            FullHttpRequest request = emptyFullRequestGet(HttpMethod.GET, "/append/names");
            request.addHeader("Host", "example.com");
            request.addHeader("X-Route", "first");
            DefaultHttpHeaders source = new DefaultHttpHeaders();
            source.addHeader("X-Route", "second");
            source.addHeader("Accept", "text/plain");
            request.appendHeaders(source);
            source.release();

            FullHttpRequest target = roundTripRequestOnSingleEndedPipes(neta, request);
            try {
                Set<String> names = target.headerNames();
                assertTrue(names.contains("Host"));
                assertTrue(names.contains("X-Route"));
                assertTrue(names.contains("Accept"));

                List<String> routeValues = target.getValues("X-Route");
                assertEquals(2, routeValues.size());
                assertEquals("first", routeValues.get(0));
                assertEquals("second", routeValues.get(1));
            } finally {
                target.release();
            }
        });
    }

    @Test
    public void testAppendFullMessageHeadersUsesIndependentCopies() {
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/append/full");
        request.addHeader("X-Test", "value-1");
        request.addHeader("X-Test", "value-2");

        DefaultHttpHeaders target = new DefaultHttpHeaders();
        target.appendHeaders(request);
        request.release();

        assertEquals(2, target.getValues("X-Test").size());
        assertEquals("value-1", target.getValues("X-Test").get(0));
        assertEquals("value-2", target.getValues("X-Test").get(1));

        target.release();
    }
}
