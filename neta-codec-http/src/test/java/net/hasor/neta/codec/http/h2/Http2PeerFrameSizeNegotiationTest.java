/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.Arrays;
import java.util.List;
import net.hasor.neta.codec.http.HttpHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2PeerFrameSizeNegotiationTest extends Http2SettingsConformanceTestSupport {
    public Http2PeerFrameSizeNegotiationTest(boolean server) {
        super(server);
    }

    @Test
    public void outgoingHeaderAndDataFramesUseThePeerLimit() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, new Http2Settings().maxFrameSize(65535));
            long stream = 1;

            for (int limit : new int[] { 16384, 32768, 16384 }) {
                if (this.server) {
                    prepareHttp2ResponseEncoder(pipe, stream);
                }
                free(receiveAndOutBound(pipe, settings(Http2Settings.SETTINGS_MAX_FRAME_SIZE, limit)));

                List<Http2Frame> out = sendAndOutBound(pipe, message(stream, "v".repeat(40000), ascii("b".repeat(40000))));
                stream += 2;
                try {
                    assertTrue(pipe.channelOutboundErrors().isEmpty());
                    for (Http2Frame frame : out) {
                        assertTrue(frame.payloadLength() <= limit, "type=" + frame.type() + " size=" + frame.payloadLength() + " peer=" + limit);
                    }
                    assertTrue(out.stream().anyMatch(frame -> frame.type() == Http2FrameType.CONTINUATION));
                    HttpHeaders fields = decodeMessage(new HpackDecoder(4096, 65536), out);
                    try {
                        assertEquals("v".repeat(40000), fields.getString("x-repeat"));
                    } finally {
                        fields.release();
                    }
                } finally {
                    free(out);
                }
            }
            pipe.channel().closeNow();
        });
    }

    @Test
    public void goawayKeepsItsMandatoryFieldsAndBoundsDebugDataByPeerFrameSize() throws Throwable {
        autoCloseNeta(neta -> {
            for (int limit : new int[] { 16384, 32768 }) {
                for (int debugSize : new int[] { 0, limit - 8, limit }) {
                    VirtualPipe pipe = open(neta, new Http2Settings());
                    free(receiveAndOutBound(pipe, limit == 16384 ? settings() : settings(Http2Settings.SETTINGS_MAX_FRAME_SIZE, limit)));
                    byte[] debugData = new byte[debugSize];
                    for (int i = 0; i < debugSize; i++) {
                        debugData[i] = (byte) i;
                    }

                    long lastStreamId = this.server ? 3 : 2;
                    pipe.channel().fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, lastStreamId, Http2ErrorCode.INTERNAL_ERROR, debugData));
                    assertTrue(waitUntil(() -> pipe.channelOutbound().stream().anyMatch(item -> item instanceof Http2Frame frame && frame.type() == Http2FrameType.GOAWAY), 1000L));
                    List<Http2Frame> outbound = receiveAndOutBound(pipe);
                    try {
                        assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                        Http2Frame frame = findFrame(outbound, Http2FrameType.GOAWAY);
                        assertNotNull(frame);
                        int offset = frame.payloadOffset();
                        int expectedDebugLength = Math.min(debugSize, limit - 8);
                        assertEquals(8 + expectedDebugLength, frame.payloadLength());
                        assertEquals(lastStreamId, readHttp2UnsignedInt(frame.payload(), offset));
                        assertEquals(Http2ErrorCode.INTERNAL_ERROR, readHttp2UnsignedInt(frame.payload(), offset + 4));
                        assertArrayEquals(Arrays.copyOf(debugData, expectedDebugLength), Arrays.copyOfRange(frame.payload(), offset + 8, offset + frame.payloadLength()));
                    } finally {
                        free(outbound);
                        pipe.channel().closeNow();
                    }
                }
            }
        });
    }
}
