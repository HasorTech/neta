/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.upgrade;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.ssl.SslHandler;
import io.netty.util.ReferenceCountUtil;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},oneSlot={1},staged={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1ConnectClientAdmissionInteropTest extends AbstractHttpTest {
    private static final byte[] PAYLOAD = "GET /untrusted HTTP/1.1\r\nHost: target.example\r\n\r\n\u0000\u00ff".getBytes(StandardCharsets.ISO_8859_1);

    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (boolean staged : new boolean[] { false, true })
                    result.add(new Object[] { transport, oneSlot, staged });
            }
        }

        return result;
    }

    private final String  transport;
    private final boolean oneSlot;
    private final boolean staged;

    public Http1ConnectClientAdmissionInteropTest(String transport, boolean oneSlot, boolean staged) {
        this.transport = transport;
        this.oneSlot = oneSlot;
        this.staged = staged;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidBareBufferMustNotPreventConnectionCleanup() throws Exception {
        reject(0, 3);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unconfirmedTunnelPayloadNeverReachesNativeHttpParser() throws Exception {
        for (int phase = 0; phase < 4; phase++) {
            for (int kind = 0; kind < 3; kind++)
                reject(phase, kind);
        }
    }

    private void reject(int phase, int kind) throws Exception {
        try (Peer peer = new Peer(false)) {
            byte[] initial = peer.wireBytes();
            peer.prefix(phase);
            ByteBuf payload = ByteBuf.wrap(PAYLOAD.clone());
            Object message = kind == 0 ? DefaultHttpByteBuf.newInstance(payload, 0) : kind == 1 ? new DefaultHttpContent(payload) : kind == 2 ? new DefaultLastHttpContent(payload) : payload;

            try {
                peer.client.sendData(message).get(5, TimeUnit.SECONDS);
                fail("unconfirmed payload accepted: phase=" + phase + ", kind=" + kind);
            } catch (ExecutionException expected) {
                assertInstanceOf(HttpProtocolStateException.class, expected.getCause(), expected.toString());
            }
            peer.client.close().get(5, TimeUnit.SECONDS);
            peer.server.closeFuture().get(5, TimeUnit.SECONDS);

            assertArrayEquals(initial, peer.wireBytes(), "untrusted bytes reached native peer");
            assertEquals(1, peer.requests.get());
            assertEquals(0, payload.refCnt(), "failed send retained its buffer");
            assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completeSuccessAloneEnablesOpaquePayload() throws Throwable {
        for (int status : new int[] { 200, 204, 299 }) {
            for (boolean close : new boolean[] { false, true }) {
                try (Peer peer = new Peer(close)) {
                    byte[] initial = peer.wireBytes();
                    peer.prefix(1);
                    peer.respond(status, true);
                    peer.reply(status);
                    peer.manual(true);
                    peer.client.sendData(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(PAYLOAD.clone()), 0)).get(5, TimeUnit.SECONDS);

                    assertArrayEquals(PAYLOAD, readRaw(peer.raw, PAYLOAD.length));
                    assertArrayEquals(concat(initial, PAYLOAD), peer.wireBytes());
                    assertEquals(1, peer.requests.get());
                    assertTrue(peer.server.isActive());
                    assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
                    assertTrue(peer.clientErrors.isEmpty(), peer.clientErrors.toString());
                }
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void manualResetCannotBypassUnconfirmedOrRejectedConnect() throws Throwable {
        for (int phase = 0; phase < 4; phase++) {
            try (Peer peer = new Peer(false)) {
                byte[] initial = peer.wireBytes();
                peer.prefix(phase);
                for (boolean enabled : new boolean[] { false, true }) {
                    assertThrows(HttpProtocolStateException.class, () -> peer.manual(enabled));
                }

                assertArrayEquals(initial, peer.wireBytes());
                assertEquals(1, peer.requests.get());
                assertTrue(peer.server.isActive());
                assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
                assertTrue(peer.clientErrors.isEmpty(), peer.clientErrors.toString());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitClosePermitsManualEarlyPayloadWithoutAResponse() throws Throwable {
        try (Peer peer = new Peer(true)) {
            byte[] initial = peer.wireBytes();
            peer.receiveOpaque();
            assertThrows(HttpProtocolStateException.class, () -> peer.manual(false));
            peer.manual(true);
            peer.client.sendData(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(PAYLOAD.clone()), 0)).get(5, TimeUnit.SECONDS);

            assertArrayEquals(PAYLOAD, readRaw(peer.raw, PAYLOAD.length));
            assertArrayEquals(concat(initial, PAYLOAD), peer.wireBytes());
            assertTrue(peer.responses.isEmpty());
            assertEquals(1, peer.requests.get());
            assertTrue(peer.server.isActive());
            assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
            assertTrue(peer.clientErrors.isEmpty(), peer.clientErrors.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidContentAfterManualTransitionStillCloses() throws Throwable {
        try (Peer peer = new Peer(true)) {
            byte[] initial = peer.wireBytes();
            peer.receiveOpaque();
            peer.manual(true);
            ByteBuf payload = ByteBuf.wrap(PAYLOAD.clone());
            ExecutionException failure = assertThrows(ExecutionException.class, () -> peer.client.sendData(new DefaultHttpContent(payload)).get(5, TimeUnit.SECONDS));
            assertInstanceOf(HttpProtocolStateException.class, failure.getCause(), failure.toString());
            peer.client.close().get(5, TimeUnit.SECONDS);
            peer.server.closeFuture().get(5, TimeUnit.SECONDS);

            assertEquals(0, payload.refCnt());
            assertArrayEquals(initial, peer.wireBytes());
            assertEquals(1, peer.requests.get());
            assertTrue(peer.raw.isEmpty());
            assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void incompleteConnectResponseCannotBecomeATunnelAtEof() throws Exception {
        String[] prefixes = { "", "H", "HTTP/1.1 200 Connected\r\nX-Held: value\r\n", "HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 6\r\n\r\nden" };
        for (boolean close : new boolean[] { false, true }) {
            for (int end = 0; end < (StringUtils.equals(transport, "TCP") ? 2 : 3); end++) {
                for (String prefix : prefixes) {
                    try (Peer peer = new Peer(close)) {
                        byte[] initial = peer.wireBytes();
                        if (StringUtils.isNotEmpty(prefix)) {
                            peer.partialResponse(prefix);
                        }
                        peer.endResponse(end);

                        assertTrue(peer.responses.isEmpty(), "incomplete response was published");
                        assertFalse(peer.clientErrors.isEmpty(), "missing incomplete response failure");
                        for (Throwable error : peer.clientErrors) {
                            Throwable cause = error;
                            while (cause.getCause() != null)
                                cause = cause.getCause();
                            assertTrue(cause instanceof HttpProtocolException || end == 2 && cause instanceof javax.net.ssl.SSLException, cause.toString());
                        }

                        assertArrayEquals(initial, peer.wireBytes());
                        assertEquals(1, peer.requests.get());
                        assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
                    }
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void successfulConnectPreservesTunnelBytesBeforeCleanEof() throws Exception {
        for (boolean close : new boolean[] { false, true }) {
            for (int end = 0; end < 2; end++) {
                try (Peer peer = new Peer(close)) {
                    peer.respond(200, true);
                    peer.reply(200);
                    peer.server.writeAndFlush(Unpooled.wrappedBuffer(PAYLOAD.clone())).get(5, TimeUnit.SECONDS);
                    peer.endResponse(end);
                    ByteArrayOutputStream received = new ByteArrayOutputStream();
                    HttpObject message;
                    while ((message = peer.responses.poll()) != null) {
                        try {
                            assertInstanceOf(HttpByteBuf.class, message, message.getClass().toString());
                            ByteBuf bytes = ((HttpByteBuf) message).content();
                            byte[] copy = new byte[bytes.readableBytes()];
                            bytes.getBytes(bytes.readerIndex(), copy);
                            received.write(copy);
                        } finally {
                            message.release();
                        }
                    }

                    assertArrayEquals(PAYLOAD, received.toByteArray());
                    assertTrue(peer.clientErrors.isEmpty(), peer.clientErrors.toString());
                    assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeDelimitedConnectDenialRequiresCleanEof() throws Exception {
        String basic = "Basic realm=\"first, second\"";
        String bearer = "Bearer realm=\"third\"";
        for (boolean close : new boolean[] { false, true }) {
            for (int end = 0; end < (StringUtils.equals(transport, "TCP") ? 2 : 3); end++) {
                try (Peer peer = new Peer(close)) {
                    peer.partialResponse("HTTP/1.1 407 Proxy Authentication Required\r\n" + "Proxy-Authenticate: " + basic + "\r\n" + "Proxy-Authenticate: " + bearer + "\r\nConnection: close\r\n\r\ndenied");
                    assertTrue(peer.responses.isEmpty(), "close-delimited body completed before EOF");
                    peer.endResponse(end);
                    if (end == 2) {
                        assertTrue(peer.responses.isEmpty(), "TLS truncation completed an unframed response");
                        assertFalse(peer.clientErrors.isEmpty(), "missing TLS truncation failure");
                        for (Throwable error : peer.clientErrors) {
                            Throwable cause = error;
                            while (cause.getCause() != null)
                                cause = cause.getCause();
                            assertInstanceOf(SSLException.class, cause, cause.toString());
                        }
                    } else {
                        peer.reply(407, List.of(basic, bearer));
                        assertTrue(peer.responses.isEmpty());
                        assertTrue(peer.clientErrors.isEmpty(), peer.clientErrors.toString());
                    }
                    assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
                }
            }
        }
    }

    private static byte[] readRaw(LinkedBlockingQueue<byte[]> queue, int length) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        while (bytes.size() < length) {
            byte[] part = queue.poll(5, TimeUnit.SECONDS);
            assertNotNull(part, "missing tunnel bytes");
            bytes.write(part);
        }
        assertEquals(length, bytes.size());
        return bytes.toByteArray();
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void publicRejectedTogglePreservesNativePartialResponses() throws Throwable {
        for (boolean denial : new boolean[] { false, true }) {
            for (boolean outbound : new boolean[] { false, true }) {
                try (Peer peer = new Peer(denial)) {
                    byte[] initial = peer.wireBytes();
                    peer.partialResponse(denial ? "HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 6\r\n\r\nden" : "HTTP/1.1 200 Connected\r\nX-Held: value\r\n");
                    peer.publicManual(!denial, outbound);
                    assertEquals(1, peer.clientErrors.size(), peer.clientErrors.toString());
                    Throwable reason = peer.clientErrors.remove();
                    while (reason.getCause() != null)
                        reason = reason.getCause();

                    assertInstanceOf(HttpProtocolStateException.class, reason, reason.toString());
                    assertTrue(peer.server.isActive(), "rejected control closed the peer");
                    assertArrayEquals(initial, peer.wireBytes());
                    peer.partialResponse(denial ? "ied" : "\r\n");
                    peer.reply(denial ? 407 : 200);
                    if (!denial) {
                        peer.receiveOpaque();
                        peer.publicManual(true, outbound);
                        peer.client.sendData(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(PAYLOAD.clone()), 7)).get(5, TimeUnit.SECONDS);

                        assertArrayEquals(PAYLOAD, readRaw(peer.raw, PAYLOAD.length));
                        assertArrayEquals(concat(initial, PAYLOAD), peer.wireBytes());
                    }

                    assertEquals(1, peer.requests.get());
                    assertTrue(peer.clientErrors.isEmpty(), peer.clientErrors.toString());
                    assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
                }
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void publicExplicitCloseControlStillPermitsEarlyPayload() throws Throwable {
        for (boolean outbound : new boolean[] { false, true }) {
            try (Peer peer = new Peer(true)) {
                byte[] initial = peer.wireBytes();
                peer.receiveOpaque();
                peer.publicManual(true, outbound);
                peer.client.sendData(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(PAYLOAD.clone()), 7)).get(5, TimeUnit.SECONDS);

                assertArrayEquals(PAYLOAD, readRaw(peer.raw, PAYLOAD.length));
                assertArrayEquals(concat(initial, PAYLOAD), peer.wireBytes());
                assertEquals(1, peer.requests.get());
                assertTrue(peer.responses.isEmpty());
                assertTrue(peer.clientErrors.isEmpty(), peer.clientErrors.toString());
                assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void publicRejectedToggleCannotAuthorizeOpaquePayload() throws Throwable {
        for (boolean outbound : new boolean[] { false, true }) {
            try (Peer peer = new Peer(false)) {
                byte[] initial = peer.wireBytes();
                peer.publicManual(true, outbound);
                assertEquals(1, peer.clientErrors.size(), peer.clientErrors.toString());
                Throwable reason = peer.clientErrors.remove();
                while (reason.getCause() != null)
                    reason = reason.getCause();
                assertInstanceOf(HttpProtocolStateException.class, reason, reason.toString());
                ByteBuf payload = ByteBuf.wrap(PAYLOAD.clone());
                ExecutionException failure = assertThrows(ExecutionException.class, () -> peer.client.sendData(DefaultHttpByteBuf.newInstance(payload, 7)).get(5, TimeUnit.SECONDS));
                assertInstanceOf(HttpProtocolStateException.class, failure.getCause(), failure.toString());
                peer.client.close().get(5, TimeUnit.SECONDS);
                peer.server.closeFuture().get(5, TimeUnit.SECONDS);

                assertArrayEquals(initial, peer.wireBytes());
                assertEquals(1, peer.requests.get());
                assertEquals(0, payload.refCnt());
                assertTrue(peer.raw.isEmpty());
                assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void permittedPublicSwitchAfterPartialResponsePreservesOpaqueTraffic() throws Throwable {
        for (boolean outbound : new boolean[] { false, true }) {
            for (String prefix : new String[] { "H", "HTTP/1.1 200 Connected\r\nX-Held: val", "HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 6\r\n\r\nden" }) {
                try (Peer peer = new Peer(true)) {
                    byte[] initial = peer.wireBytes();
                    peer.partialResponse(prefix);
                    peer.receiveOpaque();
                    peer.publicManual(true, outbound);
                    peer.server.writeAndFlush(Unpooled.wrappedBuffer(PAYLOAD.clone())).get(5, TimeUnit.SECONDS);
                    ByteArrayOutputStream actual = new ByteArrayOutputStream();
                    while (actual.size() < PAYLOAD.length) {
                        HttpObject part = peer.responses.poll(5, TimeUnit.SECONDS);
                        assertNotNull(part, "missing opaque input: " + peer.clientErrors);
                        try {
                            assertInstanceOf(HttpByteBuf.class, part, part.getClass().toString());
                            assertEquals(7, part.streamId());
                            ByteBuf bytes = ((HttpByteBuf) part).content();
                            byte[] copy = new byte[bytes.readableBytes()];
                            assertEquals(copy.length, bytes.getBytes(0, copy, 0, copy.length));
                            actual.write(copy);
                        } finally {
                            part.release();
                        }
                    }
                    assertArrayEquals(PAYLOAD, actual.toByteArray());
                    peer.client.sendData(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(PAYLOAD.clone()), 7)).get(5, TimeUnit.SECONDS);

                    assertArrayEquals(PAYLOAD, readRaw(peer.raw, PAYLOAD.length));
                    assertArrayEquals(concat(initial, PAYLOAD), peer.wireBytes());
                    assertEquals(1, peer.requests.get());
                    assertTrue(peer.responses.isEmpty());
                    assertTrue(peer.clientErrors.isEmpty(), peer.clientErrors.toString());
                    assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void permittedPublicSwitchBeforeCleanEofDoesNotReportAbandonedHttpState() throws Throwable {
        for (boolean outbound : new boolean[] { false, true }) {
            for (int end = 0; end < 2; end++) {
                try (Peer peer = new Peer(true)) {
                    peer.partialResponse("HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 6\r\n\r\nden");
                    peer.publicManual(true, outbound);
                    peer.endResponse(end);

                    assertTrue(peer.responses.isEmpty());
                    assertTrue(peer.clientErrors.isEmpty(), peer.clientErrors.toString());
                    assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void permittedSwitchWithQueuedDecodedPartsPreservesOpaqueTraffic() throws Throwable {
        this.verifyQueuedPartialSwitch(false);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void permittedSwitchWithQueuedDecodedPartsAcceptsCleanEof() throws Throwable {
        this.verifyQueuedPartialSwitch(true);
    }

    private void verifyQueuedPartialSwitch(boolean eof) throws Throwable {
        this.verifyQueuedPartialSwitch(eof, 0);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void queuedIncompleteHeadersAndBodyAreAbandonedOnManualSwitch() throws Throwable {
        this.verifyQueuedPartialSwitch(false, 1);
        this.verifyQueuedPartialSwitch(false, 2);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void queuedCompleteResponseSurvivesManualSwitchAndClose() throws Throwable {
        for (boolean outbound : new boolean[] { false, true }) {
            try (Peer peer = new Peer(true, 0, true)) {
                synchronized (peer.client) {
                    peer.decodedBlocked = true;
                    peer.passBeforeBlock = 2;
                }
                peer.partialResponse("HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 3\r\n\r\nold");
                synchronized (peer.client) {
                    assertTrue(peer.decodedObserved);
                    assertTrue(peer.responses.isEmpty());
                    peer.publicManual(true, outbound);
                    peer.publicManual(true, outbound);
                    peer.decodedBlocked = false;
                    TestReceiveEvent.publish(peer.decodedContext);
                }
                HttpObject message = peer.responses.poll(5, TimeUnit.SECONDS);
                assertNotNull(message, peer.clientErrors.toString());
                try {
                    assertInstanceOf(FullHttpResponse.class, message);
                    FullHttpResponse response = (FullHttpResponse) message;
                    assertEquals(407, response.status().code());
                    assertFalse(response.isBad());
                    assertEquals("old", response.content().getString(0, 3, StandardCharsets.US_ASCII));
                    peer.endResponse(0);

                    assertEquals("old", response.content().getString(0, 3, StandardCharsets.US_ASCII));
                    assertTrue(peer.responses.isEmpty());
                    assertTrue(peer.clientErrors.isEmpty(), peer.clientErrors.toString());
                    assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
                } finally {
                    message.release();
                }
            }
        }
    }

    private void verifyQueuedPartialSwitch(boolean eof, int stage) throws Throwable {
        for (boolean outbound : new boolean[] { false, true }) {
            try (Peer peer = new Peer(true, 0, true)) {
                synchronized (peer.client) {
                    peer.decodedBlocked = true;
                    peer.passBeforeBlock = stage;
                }
                peer.partialResponse("HTTP/1.1 407 Proxy Authentication Required\r\n" + (stage > 0 ? "Content-Length: 6\r\n\r\n" : "") + (stage > 1 ? "old" : ""));
                synchronized (peer.client) {
                    assertTrue(peer.decodedObserved);
                    assertTrue(peer.responses.isEmpty());
                    peer.publicManual(true, outbound);
                    peer.decodedBlocked = false;
                    TestReceiveEvent.publish(peer.httpContext);
                }
                if (eof) {
                    peer.endResponse(0);
                    assertTrue(peer.responses.isEmpty());
                } else {
                    peer.receiveOpaque();
                    peer.server.writeAndFlush(Unpooled.wrappedBuffer(PAYLOAD.clone())).get(5, TimeUnit.SECONDS);
                    ByteArrayOutputStream actual = new ByteArrayOutputStream();
                    while (actual.size() < PAYLOAD.length) {
                        HttpObject part = peer.responses.poll(5, TimeUnit.SECONDS);
                        assertNotNull(part, "queued HTTP parts lost opaque input: " + peer.clientErrors);
                        try {
                            assertInstanceOf(HttpByteBuf.class, part);
                            assertEquals(7, part.streamId());
                            ByteBuf bytes = ((HttpByteBuf) part).content();
                            byte[] copy = new byte[bytes.readableBytes()];
                            assertEquals(copy.length, bytes.getBytes(0, copy, 0, copy.length));
                            actual.write(copy);
                        } finally {
                            part.release();
                        }
                    }
                    assertArrayEquals(PAYLOAD, actual.toByteArray());
                    peer.client.sendData(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(PAYLOAD.clone()), 7)).get(5, TimeUnit.SECONDS);
                    assertArrayEquals(PAYLOAD, readRaw(peer.raw, PAYLOAD.length));
                }

                assertTrue(peer.clientErrors.isEmpty(), peer.clientErrors.toString());
                assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void routedManualControlPreservesConfirmedAndExplicitCloseTunnels() throws Throwable {
        this.verifyRoutedManual(true, false, null);
        this.verifyRoutedManual(false, false, null);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void routedPartialResponseManualSwitchPreservesOpaqueTraffic() throws Throwable {
        for (String prefix : new String[] { "H", "HTTP/1.1 200 Connected\r\nX-Held: val", "HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 6\r\n\r\nden" }) {
            this.verifyRoutedManual(false, false, prefix);
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void routedManualSwitchBeforeCleanEofDoesNotReportAbandonedHttpState() throws Throwable {
        this.verifyRoutedManual(false, true, "HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 6\r\n\r\nden");
    }

    private void verifyRoutedManual(boolean confirmed, boolean eof, String prefix) throws Throwable {
        for (int depth = 1; depth <= 2; depth++) {
            for (boolean outbound : new boolean[] { false, true }) {
                try (Peer peer = new Peer(!confirmed, depth, false)) {
                    byte[] initial = peer.wireBytes();
                    if (confirmed) {
                        peer.respond(200, true);
                        peer.reply(200);
                    } else {
                        if (prefix != null) {
                            peer.partialResponse(prefix);
                        }
                        peer.receiveOpaque();
                    }
                    peer.publicManual(true, outbound);
                    if (eof) {
                        peer.endResponse(0);
                    } else {
                        peer.server.writeAndFlush(Unpooled.wrappedBuffer(PAYLOAD.clone())).get(5, TimeUnit.SECONDS);
                        ByteArrayOutputStream actual = new ByteArrayOutputStream();
                        while (actual.size() < PAYLOAD.length) {
                            HttpObject part = peer.responses.poll(5, TimeUnit.SECONDS);
                            assertNotNull(part, "routed handoff lost opaque input: " + peer.clientErrors);
                            try {
                                assertInstanceOf(HttpByteBuf.class, part);
                                assertEquals(7, part.streamId());
                                ByteBuf bytes = ((HttpByteBuf) part).content();
                                byte[] copy = new byte[bytes.readableBytes()];
                                assertEquals(copy.length, bytes.getBytes(0, copy, 0, copy.length));
                                actual.write(copy);
                            } finally {
                                part.release();
                            }
                        }
                        assertArrayEquals(PAYLOAD, actual.toByteArray());
                        peer.client.sendData(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(PAYLOAD.clone()), 7)).get(5, TimeUnit.SECONDS);

                        assertArrayEquals(PAYLOAD, readRaw(peer.raw, PAYLOAD.length));
                        assertArrayEquals(concat(initial, PAYLOAD), peer.wireBytes());
                    }

                    assertEquals(1, peer.requests.get());
                    assertTrue(peer.responses.isEmpty());
                    assertTrue(peer.clientErrors.isEmpty(), peer.clientErrors.toString());
                    assertTrue(peer.serverErrors.isEmpty(), peer.serverErrors.toString());
                }
            }
        }
    }

    private static final class OutboundModeSwitch {
        private final HttpThroughEvent event;

        private OutboundModeSwitch(HttpThroughEvent event) {
            this.event = event;
        }

        public HttpThroughEvent getEvent() {
            return this.event;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof OutboundModeSwitch other
                && java.util.Objects.equals(this.event, other.event);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hashCode(this.event);
        }

        @Override
        public String toString() {
            return "OutboundModeSwitch[event=" + this.event + "]";
        }
    }

    private final class Peer implements AutoCloseable {
        final NetManager                      manager             = new NetManager();
        final NioEventLoopGroup               eventLoop           = new NioEventLoopGroup(1);
        final Queue<Throwable>                serverErrors        = new ConcurrentLinkedQueue<>();
        final Queue<Throwable>                clientErrors        = new ConcurrentLinkedQueue<>();
        final LinkedBlockingQueue<HttpObject> responses           = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<byte[]>     raw                 = new LinkedBlockingQueue<>();
        final CompletableFuture<Channel>      requested           = new CompletableFuture<>();
        final CompletableFuture<Void>         ready               = new CompletableFuture<>();
        final CompletableFuture<Void>         clientInputFinished = new CompletableFuture<>();
        final AtomicInteger                   requests            = new AtomicInteger();
        final AtomicInteger                   receivedBytes       = new AtomicInteger();
        final ByteArrayOutputStream           wire                = new ByteArrayOutputStream();
        Channel      listener;
        Channel      server;
        NetChannel   client;
        ProtoContext httpContext;
        ProtoContext decodedContext;
        boolean      decodedBlocked;
        boolean      decodedObserved;
        int          passBeforeBlock;
        final int              routeDepth;
        final HttpClientDuplex http = new HttpClientDuplex() {
            @Override
            public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Throwable {
                super.onInit(name, rcvSize, sndSize, context);
                httpContext = context;
            }
        };

        private Peer(boolean close) throws Exception {
            this(close, 0, false);
        }

        private Peer(boolean close, int routeDepth, boolean gateDecoded) throws Exception {
            this.routeDepth = routeDepth;
            InteropTls tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
            try {
                this.listener = new ServerBootstrap().group(this.eventLoop).channel(NioServerSocketChannel.class).childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel channel) {
                        if (tls != null) {
                            SSLEngine engine = tls.serverContext.createSSLEngine();
                            engine.setUseClientMode(false);
                            engine.setEnabledProtocols(new String[] { transport });
                            SSLParameters parameters = engine.getSSLParameters();
                            parameters.setApplicationProtocols(new String[] { "http/1.1" });
                            engine.setSSLParameters(parameters);
                            channel.pipeline().addLast("tls", new SslHandler(engine));
                        }
                        channel.pipeline().addLast("wire", new ChannelInboundHandlerAdapter() {
                            @Override
                            public void channelRead(ChannelHandlerContext ctx, Object message) {
                                io.netty.buffer.ByteBuf bytes = (io.netty.buffer.ByteBuf) message;
                                byte[] copy = new byte[bytes.readableBytes()];
                                bytes.getBytes(bytes.readerIndex(), copy);
                                synchronized (wire) {
                                    wire.write(copy, 0, copy.length);
                                }
                                ctx.fireChannelRead(message);
                            }
                        });
                        channel.pipeline().addLast("http", new HttpServerCodec());
                        channel.pipeline().addLast("aggregate", new HttpObjectAggregator(65536));
                        channel.pipeline().addLast("capture", new ChannelInboundHandlerAdapter() {
                            @Override
                            public void channelRead(ChannelHandlerContext ctx, Object message) {
                                try {
                                    if (message instanceof io.netty.handler.codec.http.FullHttpRequest request) {
                                        assertTrue(request.decoderResult().isSuccess(), request.decoderResult().toString());
                                        assertEquals("CONNECT", request.method().name());
                                        assertEquals("target.example:443", request.uri());
                                        assertEquals("target.example:443", request.headers().get("host"));
                                        assertEquals(0, request.content().readableBytes());
                                        assertEquals(close ? "close" : null, request.headers().get("connection"));
                                        requests.incrementAndGet();
                                        requested.complete(ctx.channel());
                                    } else {
                                        io.netty.buffer.ByteBuf bytes = (io.netty.buffer.ByteBuf) message;
                                        byte[] copy = new byte[bytes.readableBytes()];
                                        bytes.readBytes(copy);
                                        raw.add(copy);
                                    }
                                } finally {
                                    ReferenceCountUtil.release(message);
                                }
                            }

                            @Override
                            public void exceptionCaught(ChannelHandlerContext ctx, Throwable failure) {
                                serverErrors.add(failure);
                                requested.completeExceptionally(failure);
                                ctx.close();
                            }
                        });
                    }
                }).bind("127.0.0.1", 0).sync().channel();
                this.client = manager.connectSync(new InetSocketAddress("localhost", ((InetSocketAddress) listener.localAddress()).getPort()), context -> {
                    ProtoConfig limits = new ProtoConfig();
                    if (oneSlot) {
                        limits.setRcvSlotSize(1);
                        limits.setSndSlotSize(1);
                    }
                    if (tls != null) {
                        SslConfig config = tls.netaConfig(false, "http/1.1");
                        config.setProtocols(new String[] { transport });
                        config.setPeerHost("localhost");
                        config.setEndpointAlgorithm("HTTPS");
                        context.addLast("tls", limits, new SslDuplex(config));
                    }
                    ProtoInitializer initialize = branch -> this.installHttp(branch, limits, tls, gateDecoded);
                    for (int depth = 0; depth < routeDepth; depth++) {
                        ProtoInitializer child = initialize;
                        initialize = branch -> {
                            ProtoRoutingDuplex<ByteBuf, ByteBuf> route = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<ByteBuf, ByteBuf>) (ctx, src, dst) -> "http");
                            route.addBranch("http", child);
                            route.activateBranch("http");
                            branch.addLast("route", limits, route);
                        };
                    }
                    initialize.config(context);
                }, SoConfig.TCP());
                this.client.subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> clientErrors.add(p.getError()));
                this.client.onClose(c -> clientInputFinished.complete(null));
                this.ready.get(5, TimeUnit.SECONDS);
                if (staged) {
                    DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                    headers.addHeader("host", "target.example:443");
                    if (close) {
                        headers.addHeader("connection", "close");
                    }
                    client.sendData(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.CONNECT, "target.example:443")).get(5, TimeUnit.SECONDS);
                    client.sendData(headers).get(5, TimeUnit.SECONDS);
                    client.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY)).get(5, TimeUnit.SECONDS);
                } else {
                    FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.CONNECT, "target.example:443", ByteBuf.EMPTY);
                    request.addHeader("host", "target.example:443");
                    if (close) {
                        request.addHeader("connection", "close");
                    }
                    client.sendData(request).get(5, TimeUnit.SECONDS);
                }
                this.server = requested.get(5, TimeUnit.SECONDS);
                if (tls != null) {
                    SslHandler ssl = server.pipeline().get(SslHandler.class);
                    ssl.handshakeFuture().get(5, TimeUnit.SECONDS);

                    assertEquals(transport, ssl.engine().getSession().getProtocol());
                    assertEquals("http/1.1", ssl.engine().getApplicationProtocol());
                }
            } catch (Exception | Error failure) {
                close();
                throw failure;
            }
        }

        private void installHttp(ProtoBuildContext context, ProtoConfig limits, InteropTls tls, boolean gateDecoded) {
            context.addLastDecoder("wire", limits, new ProtoHandler<ByteBuf, ByteBuf>() {
                @Override
                public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) throws Throwable {
                    while (src.hasMore() && dst.hasSlot()) {
                        ByteBuf bytes = src.takeMessage();
                        receivedBytes.addAndGet(bytes.readableBytes());
                        assertTrue(dst.offerMessage(bytes));
                    }
                    return ProtoStatus.Next;
                }
            });
            context.addLast("http", limits, this.http);
            if (gateDecoded) {
                context.addLastDecoder("decoded-gate", limits, new ProtoHandler<HttpObject, HttpObject>() {
                    private boolean inputClosing;

                    @Override
                    public boolean onEvent(ProtoContext ctx, SoEvent event) {
                        if (event.getData() instanceof SoInputCloseEvent) {
                            ((SoInputCloseEvent) event.getData()).defer();
                            this.inputClosing = true;
                            return false;
                        }
                        return true;
                    }

                    private ProtoStatus processMessage(ProtoContext ctx, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                        decodedContext = ctx;
                        while (src.hasMore() && dst.hasSlot()) {
                            if (decodedBlocked && passBeforeBlock == 0) {
                                decodedObserved = true;
                                break;
                            }

                            if (decodedBlocked) {
                                passBeforeBlock--;
                            }
                            assertTrue(dst.offerMessage(src.takeMessage()));
                        }

                        return ProtoStatus.Next;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) throws Throwable {
                        if (!this.inputClosing) {
                            return this.processMessage(ctx, src, dst);
                        }

                        this.processMessage(ctx, src, dst);
                        if (!(src.hasMore())) {
                            context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
                        }
                        return ProtoStatus.Next;
                    }
                });
            }
            context.addLastDecoder("aggregate", limits, new HttpResponseAggregator());
            context.addLastDecoder("capture", new ProtoHandler<HttpObject, Object>() {
                private boolean inputClosing;

                @Override
                public void onActive(ProtoContext ctx) {
                    if (tls == null) {
                        ready.complete(null);
                    }
                }

                @Override
                public boolean onEvent(ProtoContext ctx, SoEvent event) throws Throwable {
                    if (event.getData() instanceof SoInputCloseEvent) {
                        ((SoInputCloseEvent) event.getData()).defer();
                        this.inputClosing = true;
                        return false;
                    }
                    if (event.getEventType() == OutboundModeSwitch.class) {
                        ctx.fireEventSnd(HttpThroughEvent.class, ((OutboundModeSwitch) event.getData()).event);
                        return false;
                    }

                    if (event.getEventType() == SslHandshakeEvent.class && ((SslHandshakeEvent) event.getData()).phase() == SslHandshakePhaseEnum.COMPLETE) {
                        SslContext negotiated = ctx.context(SslContext.class);
                        assertEquals(transport, negotiated.getProtocol());
                        assertEquals("http/1.1", negotiated.getApplicationProtocol());
                        ready.complete(null);
                    }
                    return true;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) throws Throwable {
                    while (src.hasMore())
                        responses.add(src.takeMessage());
                    if (this.inputClosing) {
                        clientInputFinished.complete(null);
                        context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
                        return ProtoStatus.Next;
                    }

                    return ProtoStatus.Next;
                }
            });
        }

        private byte[] wireBytes() {
            synchronized (wire) {
                return wire.toByteArray();
            }
        }

        private void manual(boolean enabled) throws Throwable {
            synchronized (client) {
                http.onEvent(httpContext, SoEventObject.of(client, HttpThroughEvent.class, new HttpThroughEvent(enabled, 7)), false);
            }
        }

        private void publicManual(boolean enabled, boolean outbound) throws Throwable {
            synchronized (client) {
                HttpThroughEvent event = new HttpThroughEvent(enabled, 7);
                if (outbound && this.routeDepth > 0) {
                    client.fireEvent(OutboundModeSwitch.class, new OutboundModeSwitch(event));
                } else if (outbound) {
                    httpContext.fireEventSnd(HttpThroughEvent.class, event);
                } else {
                    client.fireEvent(HttpThroughEvent.class, event);
                }
            }
        }

        private void partialResponse(String value) throws Exception {
            byte[] bytes = value.getBytes(StandardCharsets.US_ASCII);
            int expected = receivedBytes.get() + bytes.length;
            server.pipeline().context("http").writeAndFlush(Unpooled.wrappedBuffer(bytes)).get(5, TimeUnit.SECONDS);
            assertTrue(waitUntil(() -> receivedBytes.get() == expected, 5000), "partial response not received");
        }

        private void endResponse(int kind) throws Exception {
            if (kind == 0) {
                server.close().get(5, TimeUnit.SECONDS);
            } else if (kind == 2) {
                // Start before SslHandler so the peer cannot send close_notify.
                server.pipeline().context("tls").close().get(5, TimeUnit.SECONDS);
            } else if (StringUtils.equals(transport, "TCP")) {
                ((SocketChannel) server).shutdownOutput().get(5, TimeUnit.SECONDS);
            } else {
                server.pipeline().get(SslHandler.class).closeOutbound().get(5, TimeUnit.SECONDS);
            }
            clientInputFinished.get(5, TimeUnit.SECONDS);
        }

        private void receiveOpaque() throws Exception {
            server.eventLoop().submit(() -> {
                server.pipeline().remove("aggregate");
                server.pipeline().remove("http");
            }).get(5, TimeUnit.SECONDS);
        }

        private void prefix(int phase) throws Exception {
            if (phase == 0) {
                return;
            }
            if (phase == 1 || phase == 3) {
                int status = phase == 1 ? 100 : 407;
                respond(status, false);
                reply(status);
            } else {
                byte[] partial = "HTTP/1.1 200 Connection Established\r\nX-Held: value\r\n".getBytes(StandardCharsets.US_ASCII);
                int expected = receivedBytes.get() + partial.length;
                // Bypass only the HTTP writer to withhold CRLF; TLS still encrypts these bytes.
                server.pipeline().context("http").writeAndFlush(Unpooled.wrappedBuffer(partial)).get(5, TimeUnit.SECONDS);
                assertTrue(waitUntil(() -> receivedBytes.get() == expected, 5000), "partial response not received");
            }
        }

        private void respond(int status, boolean tunnel) throws Exception {
            server.eventLoop().submit(() -> {
                io.netty.handler.codec.http.FullHttpResponse response = new io.netty.handler.codec.http.DefaultFullHttpResponse(io.netty.handler.codec.http.HttpVersion.HTTP_1_1, io.netty.handler.codec.http.HttpResponseStatus.valueOf(status));
                if (status == 407) {
                    response.headers().set("proxy-authenticate", "Basic realm=\"test\"");
                    response.headers().setInt("content-length", 6);
                    response.content().writeBytes("denied".getBytes(StandardCharsets.US_ASCII));
                }
                server.writeAndFlush(response);
                if (tunnel) {
                    server.pipeline().remove("aggregate");
                    server.pipeline().remove("http");
                }
            }).get(5, TimeUnit.SECONDS);
        }

        private void reply(int status) throws Exception {
            reply(status, null);
        }

        private void reply(int status, List<String> proxyChallenges) throws Exception {
            HttpObject response = responses.poll(5, TimeUnit.SECONDS);
            assertNotNull(response, "missing response: " + clientErrors);
            try {
                FullHttpResponse message = assertInstanceOf(FullHttpResponse.class, response, response.getClass().toString());
                assertFalse(message.isBad(), "failed response was published");
                assertEquals(status, message.status().code());
                if (proxyChallenges != null) {
                    assertEquals(proxyChallenges, message.getValues(HttpHeaderNames.PROXY_AUTHENTICATE));
                }
                if (status == 407) {
                    ByteBuf content = message.content();
                    assertEquals("denied", content.getString(0, content.readableBytes(), StandardCharsets.US_ASCII));
                }
            } finally {
                response.release();
            }
        }

        @Override
        public void close() throws java.io.IOException {
            if (client != null) {
                client.closeNow();
            }
            if (server != null) {
                server.close().awaitUninterruptibly();
            }
            if (listener != null) {
                listener.close().awaitUninterruptibly();
            }
            try {
                manager.shutdown();
            } finally {
                eventLoop.shutdownGracefully(0, 2, TimeUnit.SECONDS).awaitUninterruptibly();
                HttpObject response;
                while ((response = responses.poll()) != null)
                    response.release();
            }
        }
    }
}
