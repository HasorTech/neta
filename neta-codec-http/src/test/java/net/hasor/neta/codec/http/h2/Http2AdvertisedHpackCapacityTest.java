/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2AdvertisedHpackCapacityTest extends Http2SettingsConformanceTestSupport {
    public Http2AdvertisedHpackCapacityTest(boolean server) {
        super(server);
    }

    @Test
    public void localAdvertisementMatchesSupportedHpackCapacityAndAcceptsUnsignedPeerLimit() throws Throwable {
        for (long configured : new long[] { Integer.MAX_VALUE, 0x80000000L, 0xffffffffL }) {
            autoCloseNeta(neta -> {
                Http2Settings local = new Http2Settings().headerTableSize(configured);
                VirtualPipe pipe = open(neta, local);
                List<Http2Frame> output = receiveAndOutBound(pipe, settings(Http2Settings.SETTINGS_HEADER_TABLE_SIZE, 0xffffffffL));
                try {
                    assertEquals(Integer.MAX_VALUE, advertisedTableSize(output), "configured=" + configured);
                    assertEquals(configured, local.headerTableSize(), "the caller's settings are a separate snapshot");
                    assertEquals(1, output.stream().filter(frame -> frame.type() == Http2FrameType.SETTINGS && Http2Flags.ack(frame.flags())).count());
                    assertFalse(output.stream().anyMatch(frame -> frame.type() == Http2FrameType.GOAWAY));
                } finally {
                    free(output);
                    pipe.channel().closeNow();
                }
            });
        }
    }

    @Test
    public void acknowledgedMaximumHpackCapacityAcceptsExactlyTheAdvertisedBound() throws Throwable {
        for (long update : new long[] { Integer.MAX_VALUE, 0x80000000L }) {
            assertAcknowledgedTableCapacity(0xffffffffL, update, update == Integer.MAX_VALUE, false);
        }
    }

    @Test
    public void acknowledgedTableCapacityFollowsTheCodecThatSentSettings() throws Throwable {
        assertAcknowledgedTableCapacity(8192, 8192, true, true);
    }

    @Test
    public void peerTableShrinkAndGrowAreSignalledAtTheNextHeaderBlock() throws Throwable {
        for (boolean oneFrame : new boolean[] { true, false }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, new Http2Settings().headerTableSize(32768));
                HpackDecoder peer = new HpackDecoder(4096, 65536);
                if (this.server) {
                    prepareHttp2ResponseEncoder(pipe, 1);
                    prepareHttp2ResponseEncoder(pipe, 3);
                }

                List<Http2Frame> first = sendAndOutBound(pipe, message(1, "same", ByteBuf.EMPTY));
                decodeMessage(peer, first).release();
                free(first);
                List<Http2Frame> control = oneFrame ? receiveAndOutBound(pipe, settings(Http2Settings.SETTINGS_HEADER_TABLE_SIZE, 0, Http2Settings.SETTINGS_HEADER_TABLE_SIZE, 128)) : receiveAndOutBound(pipe, settings(Http2Settings.SETTINGS_HEADER_TABLE_SIZE, 0), settings(Http2Settings.SETTINGS_HEADER_TABLE_SIZE, 128));
                free(control);

                List<Http2Frame> out = sendAndOutBound(pipe, message(3, "same", ByteBuf.EMPTY));
                try {
                    Http2Frame header = out.stream().filter(frame -> frame.type() == Http2FrameType.HEADERS).findFirst().orElseThrow();
                    byte[] payload = header.payload();
                    int offset = header.payloadOffset();
                    assertEquals(0x20, payload[offset] & 0xff, "minimum table capacity must be signalled");
                    assertEquals(0x3f, payload[offset + 1] & 0xff);
                    assertEquals(97, payload[offset + 2] & 0xff);
                    HttpHeaders fields = decodeMessage(peer, out);
                    try {
                        assertEquals("same", fields.getString("x-repeat"));
                    } finally {
                        fields.release();
                    }
                } finally {
                    free(out);
                    pipe.channel().closeNow();
                }
            });
        }
    }

    @Test
    public void localTableReductionAllowsInFlightBlocksBeforeItsAck() throws Throwable {
        assertInFlightTableReduction(128);
    }

    @Test
    public void zeroLocalTableAllowsInFlightBlocksBeforeItsAck() throws Throwable {
        assertInFlightTableReduction(0);
    }

    @Test
    public void localTableIncreaseAllowsTheOriginalLimitBeforeItsAck() throws Throwable {
        assertLocalTableIncrease(4096, false, true);
    }

    @Test
    public void localTableIncreaseRejectsTheNewLimitBeforeItsAck() throws Throwable {
        assertLocalTableIncrease(8192, false, false);
    }

    @Test
    public void localTableIncreaseAllowsTheNewLimitAfterItsAck() throws Throwable {
        assertLocalTableIncrease(8192, true, true);
    }

    private void assertLocalTableIncrease(int capacity, boolean acknowledge, boolean accepted) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, new Http2Settings().headerTableSize(8192));
            free(receiveAndOutBound(pipe, settings()));
            if (!this.server) {
                prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
            }

            Http2Frame headers = incomingHeaders(1, hpackTableSizeUpdate(capacity));
            List<HttpObject> input = acknowledge ? receiveAndIntBound(pipe, Http2Frame.settingsAck(), headers) : receiveAndIntBound(pipe, headers);
            List<Http2Frame> output = receiveAndOutBound(pipe);

            try {
                Http2Frame goaway = output.stream().filter(frame -> frame.type() == Http2FrameType.GOAWAY).findFirst().orElse(null);
                if (accepted) {
                    assertEquals(3, input.size());
                    assertNull(goaway);
                } else {
                    assertTrue(input.isEmpty());
                    assertNotNull(goaway, "the higher limit is unavailable before acknowledgment");
                    assertEquals(Http2ErrorCode.COMPRESSION_ERROR, readHttp2UnsignedInt(goaway.payload(), goaway.payloadOffset() + 4));
                }
            } finally {
                free(input);
                free(output);
                pipe.channel().closeNow();
            }
        });
    }

    private void assertInFlightTableReduction(int tableSize) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, new Http2Settings().headerTableSize(tableSize));
            free(receiveAndOutBound(pipe, settings()));
            if (!this.server) {
                prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
            }
            List<HttpObject> input = receiveAndIntBound(pipe, incomingHeaders(1, new byte[] { 0x3f, (byte) 0xe1, 0x1f }));
            try {
                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertEquals(3, input.size());

                List<Http2Frame> control = receiveAndOutBound(pipe);
                try {
                    assertFalse(control.stream().anyMatch(frame -> frame.type() == Http2FrameType.GOAWAY));
                } finally {
                    free(control);
                }
            } finally {
                free(input);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void acknowledgedLocalTableReductionRequiresPeerSizeUpdate() throws Throwable {
        assertAcknowledgedTableReduction(128);
    }

    @Test
    public void acknowledgedZeroLocalTableRequiresPeerSizeUpdate() throws Throwable {
        assertAcknowledgedTableReduction(0);
    }

    private void assertAcknowledgedTableReduction(int tableSize) throws Throwable {
        for (boolean updated : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, new Http2Settings().headerTableSize(tableSize));
                free(receiveAndOutBound(pipe, settings()));
                if (!this.server) {
                    prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                }
                byte[] prefix = !updated ? new byte[0] : tableSize == 0 ? new byte[] { 0x20 } : new byte[] { 0x3f, 97 };
                List<HttpObject> input = receiveAndIntBound(pipe, Http2Frame.settingsAck(), incomingHeaders(1, prefix));
                List<Http2Frame> output = receiveAndOutBound(pipe);

                try {
                    if (updated) {
                        assertEquals(3, input.size());
                        assertFalse(output.stream().anyMatch(frame -> frame.type() == Http2FrameType.GOAWAY));
                    } else {
                        assertTrue(input.isEmpty());
                        Http2Frame goaway = output.stream().filter(frame -> frame.type() == Http2FrameType.GOAWAY).findFirst().orElse(null);
                        assertNotNull(goaway, "missing required HPACK table-size update must fail");
                        assertEquals(Http2ErrorCode.COMPRESSION_ERROR, readHttp2UnsignedInt(goaway.payload(), goaway.payloadOffset() + 4));
                    }
                } finally {
                    free(input);
                    free(output);
                    pipe.channel().closeNow();
                }
            });
        }
    }

    private void assertAcknowledgedTableCapacity(long configured, long update, boolean accepted, boolean preinitialized) throws Throwable {
        autoCloseNeta(neta -> {
            Http2Settings local = new Http2Settings().headerTableSize(configured);
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                if (preinitialized) {
                    new Http2ContextImpl(this.server, new Http2Settings()).attach(ctx);
                }

                ctx.addLast("h2", new Http2ObjectDuplex(this.server, local));
            }, this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            free(receiveAndOutBound(pipe, settings()));
            if (!this.server) {
                prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
            }

            Http2Frame headers = incomingHeaders(1, hpackTableSizeUpdate(update));
            List<HttpObject> input = receiveAndIntBound(pipe, Http2Frame.settingsAck(), headers);
            List<Http2Frame> output = receiveAndOutBound(pipe);
            try {
                Http2Frame goaway = findFrame(output, Http2FrameType.GOAWAY);
                if (accepted) {
                    assertNull(goaway, pipe.channelInboundErrors().toString());
                    assertEquals(3, input.size());
                } else {
                    assertTrue(input.isEmpty());
                    assertNotNull(goaway);
                    assertEquals(Http2ErrorCode.COMPRESSION_ERROR, readHttp2UnsignedInt(goaway.payload(), goaway.payloadOffset() + 4));
                }
            } finally {
                free(input);
                free(output);
                pipe.channel().closeNow();
            }
        });
    }

    private static long advertisedTableSize(List<Http2Frame> frames) {
        Http2Frame advertised = frames.stream().filter(frame -> frame.type() == Http2FrameType.SETTINGS && !Http2Flags.ack(frame.flags())).findFirst().orElseThrow();
        ByteBuffer values = ByteBuffer.wrap(advertised.payload(), advertised.payloadOffset(), advertised.payloadLength());
        while (values.hasRemaining()) {
            int key = Short.toUnsignedInt(values.getShort());
            long value = Integer.toUnsignedLong(values.getInt());
            if (key == Http2Settings.SETTINGS_HEADER_TABLE_SIZE) {
                return value;
            }
        }

        throw new AssertionError("SETTINGS_HEADER_TABLE_SIZE was missing");
    }

    private static byte[] hpackTableSizeUpdate(long value) {
        ByteBuffer encoded = ByteBuffer.allocate(6);
        encoded.put((byte) 0x3f);
        value -= 31;
        while (value >= 128) {
            encoded.put((byte) (0x80 | (value & 0x7f)));
            value >>>= 7;
        }
        encoded.put((byte) value);
        return Arrays.copyOf(encoded.array(), encoded.position());
    }

    private Http2Frame incomingHeaders(long stream, byte[] prefix) {
        HttpHeaders fields = this.server ? headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/") : headers(":status", "200");
        try {
            return Http2Frame.headers(stream, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, concat(prefix, encodeHeaders(fields)));
        } finally {
            fields.release();
        }
    }
}
