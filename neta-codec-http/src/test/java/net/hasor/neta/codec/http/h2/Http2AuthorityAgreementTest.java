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
public class Http2AuthorityAgreementTest extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { false, true }, new Object[] { true, false }, new Object[] { true, true });
    }

    private final boolean staged;
    private final boolean oneSlot;

    public Http2AuthorityAgreementTest(boolean staged, boolean oneSlot) {
        this.staged = staged;
        this.oneSlot = oneSlot;
    }

    @Test
    public void conflictingEntitiesResetOnlyTheirStreamAndPreserveDictionary() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = open(manager, true);
            HpackEncoder encoder = new HpackEncoder(4096);
            int id = 1;

            try {
                for (String[] sample : new String[][] { { "http", "example.test", "other.test" }, { "https", "example.test", "example.test:80" }, { "http", "example.test:81", "example.test" }, { "http", "example.test:0", "example.test" }, { "http", "example.test", "" }, { "http", "[::1]", "[::2]" }, { "http", "[v1.a:b]", "[v1.a:c]" }, { "http", "%21example.test", "!example.test" }, { "http", "example.test:99999999999999999999", "example.test:99999999999999999998" }, { "web+demo", "user@example.test:9", "other.test:9" }, { "web+demo", "user@example.test:9", "example.test:10" },
                        { null, "example.test:443", "example.test:80" } }) {
                    reject(pipe, encoder, id, sample[0], sample[1], sample[2], false);
                    id += 4;
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void duplicateHostIsRejectedEvenWithoutAuthority() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = open(manager, true);
            HpackEncoder encoder = new HpackEncoder(4096);

            try {
                reject(pipe, encoder, 1, "http", "example.test", "example.test", true);
                reject(pipe, encoder, 5, "http", null, "example.test", true);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void equivalentEntitiesKeepOriginalAuthorityAndUnknownSchemeDefaultsStayUnknown() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = open(manager, true);
            HpackEncoder encoder = new HpackEncoder(4096);
            int id = 1;

            try {
                for (String[] sample : new String[][] { { "http", "example.test", "EXAMPLE.test:080" }, { "HtTpS", "example.test:", "example.test:00443" }, { "http", "%65xample.test", "EXAMPLE.test" }, { "http", "%7eexample.test", "~example.test:80" }, { "http", "%2fexample.test", "%2Fexample.test" }, { "http", "example.test:0000", "example.test:0" }, { "http", "[2001:db8::1]:80", "[2001:0DB8:0:0:0:0:0:1]" }, { "http", "[::ffff:192.0.2.1]", "[0:0:0:0:0:ffff:c000:201]:80" }, { "http", "[vF.a:b]", "[vf.A:B]:80" },
                        { "http", "example.test:00099999999999999999999", "example.test:99999999999999999999" }, { "web+demo", "user:pass@example.test:09", "EXAMPLE.test:9" }, { "web+demo", "user@", "" }, { "web+demo", "example.test:9", "example.test" }, { "web+demo", "example.test", "example.test:9" }, { null, "example.test:443", "EXAMPLE.test:00443" } }) {
                    accept(pipe, encoder, id, sample[0], sample[1], sample[2]);
                    id += 2;
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void outgoingExplicitAuthorityReplacesUnrelatedModelHost() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = open(manager, false);
            try {
                DefaultHttpRequest line = new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/inspect");
                line.scheme("https").streamId(1);
                DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                fields.addHeader(":authority", "%65xample.test:00443").addHeader("host", "unrelated.test").streamId(1);
                List<Http2Frame> output;
                if (this.staged) {
                    output = new ArrayList<>(sendAndOutBound(pipe, line));
                    output.addAll(sendAndOutBound(pipe, fields));
                } else {
                    FullHttpRequest request = new DefaultFullHttpRequest(line, new HttpHeaders[] { fields }, ByteBuf.EMPTY);
                    fields.release();
                    output = sendAndOutBound(pipe, request);
                }
                try {
                    Http2Frame frame = findFrame(output, Http2FrameType.HEADERS);
                    assertNotNull(frame);
                    HttpHeaders encoded = decodeHeaderBlock(frame);
                    try {
                        assertEquals("%65xample.test:00443", encoded.getString(":authority"));
                        assertFalse(encoded.containsHeader("host"));
                    } finally {
                        encoded.release();
                    }
                } finally {
                    free(output);
                }
            } finally {
                close(pipe);
            }
        });
    }

    private void reject(VirtualPipe pipe, HpackEncoder encoder, int id, String scheme, String authority, String host, boolean duplicate) throws Throwable {
        List<HttpObject> input = receive(pipe, encoder, id, scheme, authority, host, duplicate);
        try {
            assertTrue(input.stream().noneMatch(m -> m instanceof HttpRequest && !m.isBad()), authority + " / " + host);
        } finally {
            free(input);
        }
        assertTrue(waitUntil(() -> pipe.channelOutbound().stream().anyMatch(m -> m instanceof Http2Frame && ((Http2Frame) m).type() == Http2FrameType.RST_STREAM), 1000), "missing stream reset");
        List<Http2Frame> output = receiveAndOutBound(pipe);
        try {
            Http2Frame reset = findFrame(output, Http2FrameType.RST_STREAM);
            assertNotNull(reset);
            assertEquals(id, reset.streamId());
            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, readHttp2UnsignedInt(reset.payload(), reset.payloadOffset()));
            assertNull(findFrame(output, Http2FrameType.GOAWAY));
        } finally {
            free(output);
        }

        // Reuse the HPACK encoder on the next stream to check that the connection dictionary survived.
        accept(pipe, encoder, id + 2, "http", "example.test", "EXAMPLE.test:80");
    }

    private void accept(VirtualPipe pipe, HpackEncoder encoder, int id, String scheme, String authority, String host) throws Throwable {
        List<HttpObject> input = receive(pipe, encoder, id, scheme, authority, host, false);
        try {
            assertEquals(3, input.size(), authority + " / " + host);
            assertFalse(input.get(0).isBad());
            HttpHeaders fields = (HttpHeaders) input.get(1);
            assertEquals(authority, fields.getString("host"));
            assertEquals("dictionary-value", fields.getString("x-shared"));
            assertFalse(pipe.channel().isClose());
        } finally {
            free(input);
            free(receiveAndOutBound(pipe));
        }
    }

    private List<HttpObject> receive(VirtualPipe pipe, HpackEncoder encoder, int id, String scheme, String authority, String host, boolean duplicate) throws Throwable {
        HttpHeaders fields = headers(":method", scheme == null ? "CONNECT" : "GET");
        if (scheme != null) {
            fields.addHeader(":scheme", scheme).addHeader(":path", "/inspect");
        }
        if (authority != null) {
            fields.addHeader(":authority", authority);
        }
        fields.addHeader("host", host);
        if (duplicate) {
            fields.addHeader("host", host);
        }
        fields.addHeader("x-shared", "dictionary-value");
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
