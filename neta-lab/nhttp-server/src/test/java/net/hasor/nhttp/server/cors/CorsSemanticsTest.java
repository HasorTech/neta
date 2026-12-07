/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.cors;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class CorsSemanticsTest extends AbstractHttpTest {
    @Test
    public void configuredMethodsRetainDistinctCaseSensitiveTokens() {
        CorsConfig config = CorsConfig.builder().allowMethods("POST", "x-Custom", "x-custom").build();
        assertEquals(List.of("POST", "x-Custom", "x-custom"), List.copyOf(config.allowedMethods()));
    }

    @Test
    public void preflightMethodMatchingIsCaseSensitive() {
        DefaultLastHttpHeaders headers = headers();
        try {
            assertTrue(CorsUtil.isPreflightRequest(HttpMethod.OPTIONS, headers));
            assertFalse(CorsUtil.isPreflightRequest(HttpMethod.valueOf("options"), headers));
            assertFalse(CorsUtil.isPreflightRequest(HttpMethod.valueOf("Options"), headers));
        } finally {
            headers.release();
        }
    }

    @Test
    public void noContentPreflightOmitsFramingFields() throws Throwable {
        autoCloseNeta(manager -> {
            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
                VirtualPipe pipe = openVirtualPipe(manager, stack -> stack.addLastDecoder("cors", new CorsHandler(CorsConfig.builder().allowAnyOrigin().allowMethods("POST").build())), VrtSoConfig.asServer());
                List<HttpObject> output = receiveAndIntBound(pipe, new DefaultHttpRequest(version, HttpMethod.OPTIONS, "/"), headers(), new DefaultLastHttpContent(ByteBuf.EMPTY));

                try {
                    assertEquals(3, output.size());
                    assertEquals(204, ((HttpResponse) output.get(0)).status().code());
                    HttpHeaders fields = (HttpHeaders) output.get(1);
                    assertFalse(fields.containsHeader(HttpHeaderNames.CONTENT_LENGTH), "204 cannot contain Content-Length");
                    assertFalse(fields.containsHeader(HttpHeaderNames.TRANSFER_ENCODING));
                    assertEquals("*", fields.getString(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN));
                } finally {
                    free(output);
                    pipe.channel().closeNow();
                }
            }
        });
    }

    private static DefaultLastHttpHeaders headers() {
        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
        headers.setHeader(HttpHeaderNames.ORIGIN, "https://example.test");
        headers.setHeader(HttpHeaderNames.ACCESS_CONTROL_REQUEST_METHOD, "POST");
        return headers;
    }
}
