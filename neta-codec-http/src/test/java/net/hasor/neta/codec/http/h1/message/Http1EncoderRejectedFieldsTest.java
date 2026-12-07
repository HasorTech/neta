/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class Http1EncoderRejectedFieldsTest extends Http1EncoderSyntaxTestSupport {
    @Test
    public void rejectedStagedHeadersReleaseBuffersWithoutPublishingThatBlock() throws Throwable {
        for (boolean request : new boolean[] { true, false }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", request ? new HttpRequestEncoder() : new HttpResponseEncoder()), request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
                HttpObject line = request ? new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/") : new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
                free(sendAndOutBound(pipe, line));
                long active = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
                HttpHeaders headers = new DefaultLastHttpHeaders().addHeader("X-Grow", "x".repeat(4096)).addHeader("X-Bad", "a\r\nInjected: yes");
                expectRejection(pipe, headers);
                assertEquals(active, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
            });
        }
    }
}
