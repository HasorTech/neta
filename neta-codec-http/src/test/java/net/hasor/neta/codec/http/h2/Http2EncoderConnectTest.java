/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.List;
import net.hasor.neta.codec.http.DefaultFullHttpRequest;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2EncoderConnectTest extends Http2EncoderSemanticsTestSupport {
    public Http2EncoderConnectTest(boolean server, boolean oneSlot) {
        super(server, oneSlot);
    }

    @Test
    public void extendedConnectRequiresActualPeerNegotiation() throws Throwable {
        if (this.server) {
            return;
        }
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "CONNECT");
            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.CONNECT, "/chat");
            request.scheme("https");
            request.streamId(1);
            request.addHeader("host", "example.test");
            request.addHeader(":protocol", "websocket");
            try {
                reject(pipe, false, request);
                assertHealthyNextStream(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void classicConnectUsesAuthorityTargetAndLeavesStreamOpen() throws Throwable {
        if (this.server) {
            return;
        }
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "CONNECT");
            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.CONNECT, "example.test:443");
            request.streamId(1);
            try {
                List<Http2Frame> frames = sendAndOutBound(pipe, request);
                try {
                    Http2Frame frame = streamFrames(frames, 1).get(0);
                    assertFalse(Http2Flags.endStream(frame.flags()));
                    HttpHeaders fields = decodeHeaderBlock(frame);
                    try {
                        assertEquals("CONNECT", fields.getString(":method"));
                        assertEquals("example.test:443", fields.getString(":authority"));
                        assertNull(fields.getString(":scheme"));
                        assertNull(fields.getString(":path"));
                    } finally {
                        fields.release();
                    }
                } finally {
                    free(frames);
                }
            } finally {
                close(pipe);
            }
        });
    }
}
