/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "fragmentedOrStaged={0},oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2TargetGrammarTest extends AbstractHttp2Test {
    private static final String[] INVALID_PATHS = { "/%GG", "/%", "/%1", "/a\\b", "/[x]", "/\u00e9", "/?x=[y]", "/a|b", "/a^b", "/a`b", "/a\"b", "/a<b", "/a>b", "/a{b}", "/#fragment" };
    private static final String[] VALID_PATHS   = { "/a%2Fb?x=%20", "/?", "//ordinary/path", "/!$&'()*+,;=:@-._~", "/?next=https://example.test/a?x=1", "/%5Bx%5D", "/%C3%A9" };
    private static final String[] INVALID_FORMS = { "opaque", "opaque:part?query", "https://other.test/path", "?query", "*" };

    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { false, true }, new Object[] { true, false }, new Object[] { true, true });
    }

    private final boolean staged;
    private final boolean oneSlot;

    public Http2TargetGrammarTest(boolean staged, boolean oneSlot) {
        this.staged = staged;
        this.oneSlot = oneSlot;
    }

    @Test
    public void malformedFallbackHostIsRejectedWithOrWithoutAuthority() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = open(manager, true);
            HpackEncoder encoder = new HpackEncoder(4096);
            int id = 1;

            try {
                for (boolean authority : new boolean[] { false, true }) {
                    for (String host : new String[] { "bad host", "[::1", "%GG", "example.test:abc", "user@host", "example/path", "[v.bad]", "h\u00e9" }) {
                        rejectedInput(pipe, encoder, id, "/", host, authority);
                        id += 4;
                    }
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void invalidPathAndQueryResetOnlyTheirStreamAfterTheWholeBlock() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = open(manager, true);
            HpackEncoder encoder = new HpackEncoder(4096);
            int id = 1;

            try {
                for (String path : INVALID_PATHS) {
                    rejectedInput(pipe, encoder, id, path, "example.test", true);
                    id += 4;
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void invalidOutgoingPathNeverEntersWireOrCompressionState() throws Throwable {
        autoCloseNeta(manager -> {
            for (String path : INVALID_PATHS) {
                VirtualPipe pipe = open(manager, false);
                try {
                    List<Http2Frame> output = send(pipe, 1, path);
                    try {
                        Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                        assertNotNull(reset, path);
                        assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
                        assertFalse(reset.isRemote());
                        assertTrue(output.stream().noneMatch(f -> f.streamId() == 1), path);
                    } finally {
                        free(output);
                    }
                    output = send(pipe, 3, "/a%2Fb?x=%20");
                    try {
                        Http2Frame frame = findFrame(output, Http2FrameType.HEADERS);
                        assertNotNull(frame);
                        HttpHeaders fields = decodeHeaderBlock(frame);
                        try {
                            assertEquals(3, frame.streamId());
                            assertEquals("/a%2Fb?x=%20", fields.getString(":path"));
                            assertEquals("dictionary-value", fields.getString("x-shared"));
                        } finally {
                            fields.release();
                        }
                    } finally {
                        free(output);
                    }
                } finally {
                    close(pipe);
                }
            }
        });
    }

    @Test
    public void validFallbackHostAndRawPathsSurviveBothDirections() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe input = open(manager, true);
            HpackEncoder encoder = new HpackEncoder(4096);
            int id = 1;

            try {
                for (String path : VALID_PATHS) {
                    acceptedInput(input, encoder, id, path, "[v1.a:b]:");
                    id += 2;
                    VirtualPipe output = open(manager, false);
                    List<Http2Frame> frames = send(output, 1, path);

                    try {
                        HttpHeaders fields = decodeHeaderBlock(findFrame(frames, Http2FrameType.HEADERS));
                        try {
                            assertEquals(path, fields.getString(":path"));
                        } finally {
                            fields.release();
                        }
                    } finally {
                        free(frames);
                        close(output);
                    }
                }
                acceptedInput(input, encoder, id, "/", "");
            } finally {
                close(input);
            }
        });
    }

    @Test
    public void nonHttpSchemesRejectNonemptyRootlessPathsWithoutLosingDictionary() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = open(manager, true);
            HpackEncoder encoder = new HpackEncoder(4096);
            int id = 1;

            try {
                for (String path : INVALID_FORMS) {
                    rejectedInput(pipe, encoder, id, path, "example.test", true, "web+demo");
                    id += 4;
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void outgoingCustomPathsAreRejectedBeforeCompression() throws Throwable {
        autoCloseNeta(manager -> {
            for (String path : INVALID_FORMS) {
                VirtualPipe pipe = open(manager, false);
                try {
                    List<Http2Frame> output = send(pipe, 1, path, "web+demo");
                    try {
                        Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                        assertNotNull(reset, path);
                        assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
                        assertFalse(reset.isRemote());
                        assertTrue(output.stream().noneMatch(f -> f.streamId() == 1), path);
                    } finally {
                        free(output);
                    }
                    output = send(pipe, 3, "/next%20request", "web+demo");
                    try {
                        HttpHeaders fields = decodeHeaderBlock(findFrame(output, Http2FrameType.HEADERS));
                        try {
                            assertEquals("web+demo", fields.getString(":scheme"));
                            assertEquals("/next%20request", fields.getString(":path"));
                            assertEquals("dictionary-value", fields.getString("x-shared"));
                        } finally {
                            fields.release();
                        }
                    } finally {
                        free(output);
                    }
                } finally {
                    close(pipe);
                }
            }
        });
    }

    @Test
    public void customPathsAndExtendedConnectSharePathGrammar() {
        for (String path : new String[] { "", "/opaque:part?query", "//ordinary/path", "/opaque%3Apart" }) {
            fields(path, false).finish();
        }
        for (String path : INVALID_FORMS) {
            assertThrows(HttpProtocolStreamException.class, () -> fields(path, false).finish(), path);
        }
        for (String path : INVALID_PATHS) {
            assertThrows(HttpProtocolStreamException.class, () -> fields(path, false).finish(), path);
            assertThrows(HttpProtocolStreamException.class, () -> fields(path, true).finish(), path);
        }
    }

    private static Http2MessageFields fields(String path, boolean extended) {
        Http2MessageFields fields = new Http2MessageFields(1, true, false, extended);
        fields.field(":method", extended ? "CONNECT" : "GET");
        fields.field(":scheme", extended ? "https" : "web+demo");
        fields.field(":authority", "example.test");
        fields.field(":path", path);
        if (extended) {
            fields.field(":protocol", "websocket");
        }
        return fields;
    }

    private void rejectedInput(VirtualPipe pipe, HpackEncoder encoder, int id, String path, String host, boolean authority) throws Throwable {
        rejectedInput(pipe, encoder, id, path, host, authority, "http");
    }

    private void rejectedInput(VirtualPipe pipe, HpackEncoder encoder, int id, String path, String host, boolean authority, String scheme) throws Throwable {
        List<HttpObject> input = receive(pipe, encoder, id, path, host, authority, scheme);
        try {
            assertTrue(input.stream().noneMatch(m -> m instanceof HttpRequest && !m.isBad()), path + " " + host);
        } finally {
            free(input);
        }
        // An existing virtual writer can deliver the queued reset after receive() returns.
        assertTrue(waitUntil(() -> pipe.channelOutbound().stream().anyMatch(message -> message instanceof Http2Frame frame && frame.type() == Http2FrameType.RST_STREAM && frame.streamId() == id), 3000), path + " " + host);
        List<Http2Frame> output = receiveAndOutBound(pipe);
        try {
            Http2Frame reset = findFrame(output, Http2FrameType.RST_STREAM);
            assertNotNull(reset, path + " " + host);
            assertEquals(id, reset.streamId());
            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, readHttp2UnsignedInt(reset.payload(), reset.payloadOffset()));
            assertNull(findFrame(output, Http2FrameType.GOAWAY));
        } finally {
            free(output);
        }
        acceptedInput(pipe, encoder, id + 2, "/next%20request?", "example.test");
    }

    private void acceptedInput(VirtualPipe pipe, HpackEncoder encoder, int id, String path, String host) throws Throwable {
        List<HttpObject> input = receive(pipe, encoder, id, path, host, false);
        try {
            assertEquals(3, input.size(), path + " " + host);
            assertEquals(path, ((HttpRequest) input.get(0)).uri());
            assertEquals(host, ((HttpHeaders) input.get(1)).getString("host"));
            assertEquals("dictionary-value", ((HttpHeaders) input.get(1)).getString("x-shared"));
            assertFalse(input.get(0).isBad());
            assertFalse(pipe.channel().isClose());
        } finally {
            free(input);
            free(receiveAndOutBound(pipe));
        }
    }

    private List<HttpObject> receive(VirtualPipe pipe, HpackEncoder encoder, int id, String path, String host, boolean authority) throws Throwable {
        return receive(pipe, encoder, id, path, host, authority, "http");
    }

    private List<HttpObject> receive(VirtualPipe pipe, HpackEncoder encoder, int id, String path, String host, boolean authority, String scheme) throws Throwable {
        HttpHeaders fields = headers(":method", "GET", ":scheme", scheme, ":path", path);
        if (authority) {
            fields.addHeader(":authority", "example.test");
        }
        fields.addHeader("host", host).addHeader("x-shared", "dictionary-value");
        byte[] block;
        try {
            block = encoder.encode(fields);
        } finally {
            fields.release();
        }
        if (!this.staged) {
            return receiveAndIntBound(pipe, Http2Frame.headers(id, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, block));
        }

        int split = Math.max(1, block.length / 2);
        List<HttpObject> first = receiveAndIntBound(pipe, Http2Frame.headers(id, Http2Flags.END_STREAM, Arrays.copyOf(block, split)));

        try {
            assertTrue(first.isEmpty(), "partial field block published");
        } finally {
            free(first);
        }
        return receiveAndIntBound(pipe, Http2Frame.continuation(id, Http2Flags.END_HEADERS, Arrays.copyOfRange(block, split, block.length)));
    }

    private List<Http2Frame> send(VirtualPipe pipe, int id, String path) throws Throwable {
        return send(pipe, id, path, "http");
    }

    private List<Http2Frame> send(VirtualPipe pipe, int id, String path, String scheme) throws Throwable {
        DefaultHttpRequest line = new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, path);
        line.scheme(scheme).streamId(id);
        DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
        fields.addHeader("host", "example.test").addHeader("x-shared", "dictionary-value").streamId(id);
        if (!this.staged) {
            FullHttpRequest request = new DefaultFullHttpRequest(line, new HttpHeaders[] { fields }, ByteBuf.EMPTY);
            fields.release();
            return sendAndOutBound(pipe, request);
        }

        List<Http2Frame> output = new ArrayList<>(sendAndOutBound(pipe, line));
        output.addAll(sendAndOutBound(pipe, fields));
        return output;
    }

    private VirtualPipe open(NetManager manager, boolean server) throws Throwable {
        ProtoConfig limits = new ProtoConfig();
        if (this.oneSlot) {
            limits.setRcvSlotSize(1);
            limits.setSndSlotSize(1);
        }
        return openVirtualPipe(manager, ctx -> ctx.addLast("h2", limits, new Http2ObjectDuplex(server)), server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
    }

    private void close(VirtualPipe pipe) throws Throwable {
        free(receiveAndOutBound(pipe));
        free(drainQueue(pipe.channelInbound()));
        pipe.channel().closeNow();

        assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
        assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
    }
}
