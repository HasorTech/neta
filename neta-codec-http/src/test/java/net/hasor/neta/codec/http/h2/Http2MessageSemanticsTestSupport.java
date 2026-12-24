/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.LastHttpContent;
import static org.junit.jupiter.api.Assertions.*;

abstract class Http2MessageSemanticsTestSupport extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { true, false }, new Object[] { true, true }, new Object[] { false, false }, new Object[] { false, true });
    }

    final boolean server;

    final boolean fragmented;

    Http2MessageSemanticsTestSupport(boolean server, boolean fragmented) {
        this.server = server;
        this.fragmented = fragmented;
    }

    void rejectInitial(String[] fields) throws Throwable {
        this.rejectInitial(true, fields);
    }

    void rejectInitial(boolean endStream, String... fields) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            HpackEncoder encoder = new HpackEncoder(4096);

            try {
                var resetSent = observeReset(pipe);
                pipe.channel().receiveData(frames(encoder, 1, endStream, fields));
                resetSent.get(5, TimeUnit.SECONDS);
                List<Http2Frame> output = drainQueue(pipe.channelOutbound());
                try {
                    Http2Frame reset = findFrame(output, Http2FrameType.RST_STREAM);
                    assertNotNull(reset, Arrays.toString(fields) + " must reset only the malformed stream; errors=" + pipe.channelInboundErrors());
                    assertEquals(1, reset.streamId());
                    assertEquals(Http2ErrorCode.PROTOCOL_ERROR, readHttp2UnsignedInt(reset.payload(), 0));
                    assertNull(findFrame(output, Http2FrameType.GOAWAY));
                    assertTrue(pipe.channelInbound().isEmpty(), "invalid initial fields reached application");
                } finally {
                    free(output);
                }
                assertHealthyNextStream(pipe, encoder, 3);
            } finally {
                close(pipe);
            }
        });
    }

    void acceptInitial(String[] fields) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            try {
                List<HttpObject> received = receiveAndIntBound(pipe, frames(new HpackEncoder(4096), 1, true, fields));
                try {
                    assertEquals(3, received.size(), Arrays.toString(fields));
                    assertInstanceOf(LastHttpContent.class, received.get(2));
                    for (HttpObject item : received) {
                        assertFalse(item.isBad(), item.badReason());
                    }
                } finally {
                    free(received);
                }
            } finally {
                close(pipe);
            }
        });
    }

    void assertHealthyNextStream(VirtualPipe pipe, HpackEncoder encoder, int stream) throws Throwable {
        assertFalse(pipe.channel().isClose());
        if (!this.server) {
            prepareHttp2ResponseDecoder(pipe, stream, HttpMethod.GET, "/");
        }
        List<HttpObject> result = receiveAndIntBound(pipe, frames(encoder, stream, true, append(initial(), "x-after-error", "indexed-after-error")));
        try {
            assertEquals(3, result.size(), pipe.channelInboundErrors().toString());
            assertEquals("indexed-after-error", ((HttpHeaders) result.get(1)).getString("x-after-error"));
            assertEquals(stream, result.get(0).streamId());
            assertInstanceOf(LastHttpContent.class, result.get(2));
            assertFalse(result.get(2).isBad());
        } finally {
            free(result);
        }
    }

    void assertResetEvent(VirtualPipe pipe, int stream) {
        Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
        assertNotNull(reset, "missing stream error");
        assertEquals(stream, reset.streamId());
        assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
    }

    VirtualPipe open(NetManager neta) throws Throwable {
        return open(neta, true);
    }

    VirtualPipe open(NetManager neta, boolean sendRequest) throws Throwable {
        VirtualPipe pipe = openVirtualPipe(neta, context -> context.addLast("http2", new Http2ObjectDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
        free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0]), Http2Frame.settingsAck()));
        if (!this.server && sendRequest) {
            prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
        }
        return pipe;
    }

    void close(VirtualPipe pipe) {
        free(drainQueue(pipe.channelInbound()));
        free(drainQueue(pipe.channelOutbound()));
        pipe.channel().closeNow();
    }

    Object[] frames(HpackEncoder encoder, int stream, boolean endStream, String... fields) {
        encoder.beginEncode();
        for (int i = 0; i < fields.length; i += 2) {
            encoder.encodeHeaderDirect(fields[i], fields[i + 1]);
        }
        byte[] block = Arrays.copyOf(encoder.encodedBuffer(), encoder.encodedLength());
        int flags = endStream ? Http2Flags.END_STREAM : 0;
        if (!this.fragmented || block.length < 2) {
            return new Http2Frame[] { Http2Frame.headers(stream, flags | Http2Flags.END_HEADERS, block) };
        }

        int split = block.length / 2;
        return new Http2Frame[] { Http2Frame.headers(stream, flags, Arrays.copyOfRange(block, 0, split)), new Http2Frame(Http2FrameType.CONTINUATION, Http2Flags.END_HEADERS, stream, Arrays.copyOfRange(block, split, block.length)) };
    }

    String[] initial() {
        return this.server ? requestFields() : new String[] { ":status", "200" };
    }

    static String[] requestFields() {
        return new String[] { ":method", "GET", ":scheme", "http", ":authority", "example.test", ":path", "/" };
    }

    static String[] append(String[] first, String... rest) {
        String[] result = Arrays.copyOf(first, first.length + rest.length);
        System.arraycopy(rest, 0, result, first.length, rest.length);
        return result;
    }
}
