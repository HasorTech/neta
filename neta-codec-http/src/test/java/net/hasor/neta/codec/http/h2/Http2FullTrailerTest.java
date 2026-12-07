/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "request={0}, body={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2FullTrailerTest extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { true, true }, new Object[] { true, false }, new Object[] { false, true }, new Object[] { false, false });
    }

    private final boolean request;
    private final boolean body;

    public Http2FullTrailerTest(boolean request, boolean body) {
        this.request = request;
        this.body = body;
    }

    @Test
    public void fullMessageEndsOnlyWithTrailingHeaders() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(!this.request)), this.request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
            if (!this.request) {
                prepareHttp2ResponseEncoder(pipe, 1);
            }
            ByteBuf content = this.body ? ascii("abc") : ByteBuf.EMPTY;
            HttpObject full = this.request ? new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/trailers", content).scheme("https") : new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, content);
            full.streamId(1);
            ((HttpHeaders) full).addHeader("x-shared", "initial");
            TrailerHttpHeaders trailers = this.request ? ((FullHttpRequest) full).trailingHeaders() : ((FullHttpResponse) full).trailingHeaders();
            trailers.addHeader("x-shared", "trailing");
            trailers.addHeader("x-end", "yes");
            List<Http2Frame> output = sendAndOutBound(pipe, full);
            try {
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                List<Http2Frame> frames = output.stream().filter(frame -> frame.streamId() == 1).collect(Collectors.toList());
                assertEquals(this.body ? 3 : 2, frames.size());

                Http2Frame initial = frames.get(0);
                Http2Frame trailing = frames.get(frames.size() - 1);
                assertEquals(Http2FrameType.HEADERS, initial.type());
                assertFalse(Http2Flags.endStream(initial.flags()));
                assertTrue(Http2Flags.endHeaders(initial.flags()));
                assertEquals(Http2FrameType.HEADERS, trailing.type());
                assertTrue(Http2Flags.endStream(trailing.flags()));
                assertTrue(Http2Flags.endHeaders(trailing.flags()));
                if (this.body) {
                    Http2Frame data = frames.get(1);
                    assertEquals(Http2FrameType.DATA, data.type());
                    assertFalse(Http2Flags.endStream(data.flags()));
                    assertEquals("abc", new String(data.payload(), data.payloadOffset(), data.payloadLength(), StandardCharsets.US_ASCII));
                    assertEquals(0, content.refCnt());
                }

                // The initial fields and trailers are separate blocks in the same compression context.
                HpackDecoder decoder = new HpackDecoder(4096, 65536);
                HttpHeaders fields = decoder.decode(initial.payload(), initial.payloadOffset(), initial.payloadLength());

                try {
                    assertEquals("initial", fields.getString("x-shared"));
                    assertNull(fields.getString("x-end"));
                } finally {
                    fields.release();
                }

                fields = decoder.decode(trailing.payload(), trailing.payloadOffset(), trailing.payloadLength());
                try {
                    assertEquals("trailing", fields.getString("x-shared"));
                    assertEquals("yes", fields.getString("x-end"));
                    for (String name : fields.headerNames()) {
                        assertFalse(name.startsWith(":"));
                    }
                } finally {
                    fields.release();
                }
            } finally {
                free(output);
                pipe.channel().closeNow();
            }
        });
    }
}
