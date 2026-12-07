/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "fragmentedOrStaged={0},oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2AuthoritySyntaxTest extends AbstractHttp2Test {
    private static final String[] INVALID_HOSTS   = { "bad host", "[::1", "example.test:abc", "example.test/path", "%GG", "[v.a]", "[v1.]", "[::ffff:192.168.001.1]", "example?x", "example#x", "exa\\mple", "exa\u00e9mple", "[1:2:3:4:5:6:7]", "example:1:2", "user@host", "", ":80" };
    private static final String[] INVALID_CONNECT = { "example.test", "example.test:", "[::1]", "example.test:0", "example.test:65536", "example.test:999999999999999999999", ":443", "user@host:443", "[v.bad]:443" };

    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { false, true }, new Object[] { true, false }, new Object[] { true, true });
    }

    private final boolean staged;
    private final boolean oneSlot;

    public Http2AuthoritySyntaxTest(boolean staged, boolean oneSlot) {
        this.staged = staged;
        this.oneSlot = oneSlot;
    }

    @Test
    public void malformedAuthorityResetsOnlyItsStreamAndKeepsDictionary() throws Throwable {
        rejectedInput("GET", INVALID_HOSTS);
    }

    @Test
    public void classicConnectRequiresAValidExplicitPort() throws Throwable {
        rejectedInput("CONNECT", INVALID_CONNECT);
    }

    @Test
    public void validAuthoritiesAreNotNormalizedOrRestrictedToTransportPorts() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = open(manager, true);
            HpackEncoder encoder = new HpackEncoder(4096);
            int stream = 1;

            try {
                for (String authority : new String[] { "example.test", "example.test:", "example.test:0", "example.test:65536", "example.test:999999999999999999999", "%65xample.test", "[::1]", "[::ffff:192.168.1.1]", "[vF.a:b]", "_service.test", "sub!$&'()*+,;=~._-" }) {
                    acceptedInput(pipe, encoder, stream, "GET", authority);
                    stream += 2;
                }
                for (String authority : new String[] { "example.test:1", "example.test:65535", "example.test:000443", "[::1]:443", "[v1.a:b]:443" }) {
                    acceptedInput(pipe, encoder, stream, "CONNECT", authority);
                    stream += 2;
                }
                assertTrue(pipe.channelEvents().stream().noneMatch(e -> e.getData() instanceof Http2ResetEvent), pipe.channelEvents().toString());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void invalidOutgoingAuthorityIsRejectedBeforeWirePublication() throws Throwable {
        rejectedOutput("GET", INVALID_HOSTS);
    }

    @Test
    public void invalidOutgoingConnectIsRejectedBeforeWirePublication() throws Throwable {
        rejectedOutput("CONNECT", INVALID_CONNECT);
    }

    @Test
    public void outgoingAuthoritiesPreserveTheirWireSpelling() throws Throwable {
        autoCloseNeta(manager -> {
            for (String[] sample : new String[][] { { "GET", "%65xample.test:" }, { "GET", "example.test:65536" }, { "GET", "[::1]" }, { "GET", "[v1.a:b]" }, { "CONNECT", "example.test:000443" }, { "CONNECT", "[::1]:443" } }) {
                VirtualPipe pipe = open(manager, false);
                List<Http2Frame> frames = send(pipe, 1, sample[0], sample[1]);

                try {
                    Http2Frame frame = findFrame(frames, Http2FrameType.HEADERS);
                    assertNotNull(frame, sample[1]);
                    HttpHeaders fields = decodeHeaderBlock(frame);
                    try {
                        assertEquals(sample[1], fields.getString(":authority"));
                        assertEquals(sample[0], fields.getString(":method"));
                        assertEquals(StringUtils.equals(sample[0], "CONNECT") ? null : "http", fields.getString(":scheme"));
                        assertEquals(StringUtils.equals(sample[0], "CONNECT") ? null : "/", fields.getString(":path"));
                    } finally {
                        fields.release();
                    }
                    assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                } finally {
                    free(frames);
                    close(pipe);
                }
            }
        });
    }

    @Test
    public void customSchemesAndExtendedConnectUseUriAuthorityNotClassicTunnelPorts() {
        for (String authority : new String[] { "", "user:pass@host:123", "user%40name@host", "[v1.a:b]:", "host:0" }) {
            fields("GET", "web+demo", authority, false).finish();
        }
        for (String authority : new String[] { "user@@host", "user%GG@host", "user/name@host", "[v1.%20]" }) {
            assertThrows(HttpProtocolStreamException.class, () -> fields("GET", "web+demo", authority, false).finish(), authority);
        }
        Http2MessageFields extended = fields("CONNECT", "https", "example.test", true);
        extended.field(":protocol", "websocket");
        extended.finish();
        for (String authority : INVALID_HOSTS) {
            assertThrows(HttpProtocolStreamException.class, () -> fields("GET", "https", authority, false).finishPushPromise(), authority);
            Http2MessageFields invalidExtended = fields("CONNECT", "https", authority, true);
            invalidExtended.field(":protocol", "websocket");
            assertThrows(HttpProtocolStreamException.class, invalidExtended::finish, authority);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedAuthorityResetWaitsForAnAlreadyActiveWriter() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = open(manager, true);
            ExecutorService sender = Executors.newSingleThreadExecutor();
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            pipe.channel().subscribe(PlayLoad::isOutbound, SubscribeMode.SYNC, payload -> {
                if (payload.getData() instanceof Http2Frame frame && frame.type() == Http2FrameType.PING) {
                    entered.countDown();
                    try {
                        assertTrue(release.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(failure);
                    }
                }
            });
            try {
                java.util.concurrent.Future<?> writing = sender.submit(() -> pipe.channel().fireEvent(Http2PingEvent.class, new Http2PingEvent(0)));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                HpackEncoder encoder = new HpackEncoder(4096);
                List<HttpObject> input = receive(pipe, encoder, 1, "CONNECT", "example.test:0");

                try {
                    assertTrue(input.isEmpty());
                } finally {
                    free(input);
                }
                List<Http2Frame> immediate = receiveAndOutBound(pipe);
                try {
                    assertNull(findFrame(immediate, Http2FrameType.RST_STREAM));
                } finally {
                    free(immediate);
                }
                net.hasor.cobble.concurrent.future.Future<?> delivered = pipe.channel().flush();
                assertFalse(delivered.isDone());
                release.countDown();
                writing.get(5, TimeUnit.SECONDS);
                delivered.get(5, TimeUnit.SECONDS);
                List<Http2Frame> output = receiveAndOutBound(pipe);
                try {
                    Http2Frame reset = findFrame(output, Http2FrameType.RST_STREAM);
                    assertNotNull(reset);
                    assertEquals(1, reset.streamId());
                    assertEquals(Http2ErrorCode.PROTOCOL_ERROR, readHttp2UnsignedInt(reset.payload(), reset.payloadOffset()));
                    assertNull(findFrame(output, Http2FrameType.GOAWAY));
                } finally {
                    free(output);
                }
                acceptedInput(pipe, encoder, 3, "GET", "example.test");
            } finally {
                release.countDown();
                sender.shutdownNow();
                assertTrue(sender.awaitTermination(5, TimeUnit.SECONDS));
                close(pipe);
            }
        });
    }

    private static Http2MessageFields fields(String method, String scheme, String authority, boolean extended) {
        Http2MessageFields fields = new Http2MessageFields(1, true, false, extended);
        fields.field(":method", method);
        fields.field(":scheme", scheme);
        fields.field(":authority", authority);
        fields.field(":path", "/");
        return fields;
    }

    private void rejectedInput(String method, String[] authorities) throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = open(manager, true);
            HpackEncoder encoder = new HpackEncoder(4096);
            int stream = 1;

            try {
                for (String authority : authorities) {
                    List<HttpObject> result = receive(pipe, encoder, stream, method, authority);
                    try {
                        assertTrue(result.stream().noneMatch(m -> m instanceof HttpRequest && !m.isBad()), authority);
                    } finally {
                        free(result);
                    }
                    pipe.channel().flush().get(5, TimeUnit.SECONDS);
                    List<Http2Frame> output = receiveAndOutBound(pipe);
                    try {
                        Http2Frame reset = findFrame(output, Http2FrameType.RST_STREAM);
                        assertNotNull(reset, authority);
                        assertEquals(stream, reset.streamId());
                        assertEquals(Http2ErrorCode.PROTOCOL_ERROR, readHttp2UnsignedInt(reset.payload(), reset.payloadOffset()));
                        assertNull(findFrame(output, Http2FrameType.GOAWAY));
                    } finally {
                        free(output);
                    }
                    acceptedInput(pipe, encoder, stream + 2, "GET", "example.test");
                    assertFalse(pipe.channel().isClose());
                    stream += 4;
                }
            } finally {
                close(pipe);
            }
        });
    }

    private void acceptedInput(VirtualPipe pipe, HpackEncoder encoder, int stream, String method, String authority) throws Throwable {
        List<HttpObject> result = receive(pipe, encoder, stream, method, authority);
        try {
            assertEquals(3, result.size(), authority + ": " + pipe.channelInboundErrors());
            assertFalse(result.get(0).isBad(), result.get(0).badReason());
            assertEquals(method, ((HttpRequest) result.get(0)).method().name());
            assertEquals(StringUtils.equals(method, "CONNECT") ? authority : "/", ((HttpRequest) result.get(0)).uri());
            assertEquals(authority, ((HttpHeaders) result.get(1)).getString("host"));
            assertEquals("dictionary-value", ((HttpHeaders) result.get(1)).getString("x-after-authority"));
        } finally {
            free(result);
            free(receiveAndOutBound(pipe));
        }
    }

    private Object[] frames(HpackEncoder encoder, int stream, String method, String authority) {
        HttpHeaders headers = headers(":method", method, ":authority", authority);
        if (!StringUtils.equals(method, "CONNECT")) {
            headers.addHeader(":scheme", "http").addHeader(":path", "/");
        }
        headers.addHeader("x-after-authority", "dictionary-value");
        byte[] bytes;
        try {
            bytes = encoder.encode(headers);
        } finally {
            headers.release();
        }
        if (!this.staged) {
            return new Object[] { Http2Frame.headers(stream, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, bytes) };
        }

        int split = Math.max(1, bytes.length / 2);
        return new Object[] { Http2Frame.headers(stream, Http2Flags.END_STREAM, Arrays.copyOfRange(bytes, 0, split)), new Http2Frame(Http2FrameType.CONTINUATION, Http2Flags.END_HEADERS, stream, Arrays.copyOfRange(bytes, split, bytes.length)) };
    }

    private List<HttpObject> receive(VirtualPipe pipe, HpackEncoder encoder, int stream, String method, String authority) throws Throwable {
        Object[] frames = frames(encoder, stream, method, authority);
        List<HttpObject> result = new ArrayList<>();

        for (int i = 0; i < frames.length; i++) {
            result.addAll(receiveAndIntBound(pipe, frames[i]));
            if (i < frames.length - 1) {
                assertTrue(result.isEmpty(), "partial field block was published");
            }
        }

        return result;
    }

    private void rejectedOutput(String method, String[] authorities) throws Throwable {
        autoCloseNeta(manager -> {
            for (String authority : authorities) {
                VirtualPipe pipe = open(manager, false);
                List<Http2Frame> result = send(pipe, 1, method, authority);

                try {
                    Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                    assertNotNull(reset, authority);
                    assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
                    assertTrue(result.stream().noneMatch(f -> f.streamId() == 1), authority);
                } finally {
                    free(result);
                }
                result = send(pipe, 3, "GET", "example.test");
                try {
                    Http2Frame frame = findFrame(result, Http2FrameType.HEADERS);
                    assertNotNull(frame);
                    assertEquals(3, frame.streamId());
                    assertFalse(pipe.channel().isClose());
                } finally {
                    free(result);
                    close(pipe);
                }
            }
        });
    }

    private List<Http2Frame> send(VirtualPipe pipe, int stream, String method, String authority) throws Throwable {
        DefaultHttpRequest line = new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.valueOf(method), StringUtils.equals(method, "CONNECT") ? authority : "/");
        if (!StringUtils.equals(method, "CONNECT")) {
            line.scheme("http");
        }
        line.streamId(stream);
        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
        headers.addHeader(":authority", authority).addHeader("x-after-authority", "dictionary-value").streamId(stream);
        if (!this.staged) {
            FullHttpRequest request = new DefaultFullHttpRequest(line, new HttpHeaders[] { headers }, ByteBuf.EMPTY);
            headers.release();
            return sendAndOutBound(pipe, request);
        }

        List<Http2Frame> result = new ArrayList<>(sendAndOutBound(pipe, line));
        result.addAll(sendAndOutBound(pipe, headers));
        return result;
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
