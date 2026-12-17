/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package net.hasor.neta.codec.http.h3.connection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.quic.QuicVarInt;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * 连接层的协议规则，用 {@link Http3Loopback} 驱动：SETTINGS 的位置和唯一性、关键单向 stream 的唯一性和
 * 不允许结束、GOAWAY / MAX_PUSH_ID / CANCEL_PUSH 的标识规则、push stream 的 Push ID 校验、
 * 被 favourable QPACK 阻塞的字段区段在指令到达后继续。
 */
public class Http3ContextImplTest extends Http3CodecTestSupport {

    private Http3Loopback loop() throws Exception {
        return new Http3Loopback(this::openCodecContext, CLIENT_H3_SETTINGS, SERVER_H3_SETTINGS).start();
    }

    /** A loop whose control streams have not started yet, for feeding the first frames by hand. */
    private Http3Loopback freshLoop() throws Exception {
        return new Http3Loopback(this::openCodecContext, CLIENT_H3_SETTINGS, SERVER_H3_SETTINGS);
    }

    /** A minimal GET request with the scheme HTTP/3 requires. */
    private FullHttpRequest getRequest() {
        FullHttpRequest request = HttpObjectUtils.newFullRequest(HttpVersion.HTTP_3_0, HttpMethod.GET, "/");
        request.scheme("https");
        return request;
    }

    /** A loop whose server allows QPACK blocked streams, so the encoder may reference entries in flight. */
    private Http3Loopback blockingLoop() throws Exception {
        Http3Settings serverSettings = Http3Settings.defaultLocalSettings(true).qpackBlockedStreams(100);
        return new Http3Loopback(this::openCodecContext, CLIENT_H3_SETTINGS, serverSettings).start();
    }

    // ========================= SETTINGS =========================

    @Test
    public void cancelledWaitDoesNotCancelSettingsNegotiation() throws Exception {
        Http3Loopback loop = this.freshLoop();
        var cancelled = loop.client.connection.whenPeerSettingsReceived();
        var waiting = loop.client.connection.whenPeerSettingsReceived();
        assertTrue(cancelled.cancel());
        assertFalse(waiting.isDone());

        loop.start();
        waiting.get(5, TimeUnit.SECONDS);
        assertTrue(loop.client.connection.whenPeerSettingsReceived().isDone());
        assertTrue(cancelled.isCancelled());
    }

    @Test
    public void testSettingsHandshake() throws Exception {
        Http3Loopback loop = this.freshLoop();
        assertFalse(loop.client.connection.isReady(), "before start no SETTINGS");
        loop.start();
        assertTrue(loop.client.connection.isReady(), "the server SETTINGS arrive on start");
        assertTrue(loop.server.connection.isReady(), "the client SETTINGS arrive on start");

        // The client learned the server's advertised limits.
        assertEquals(SERVER_H3_SETTINGS.qpackMaxTableCapacity(), loop.client.connection.qpackMaxTableCapacity());
        assertEquals(SERVER_H3_SETTINGS.maxFieldSectionSize(), loop.client.connection.maxFieldSectionSize());
        assertEquals(SERVER_H3_SETTINGS.qpackBlockedStreams(), loop.client.connection.qpackBlockedStreams());
        assertEquals(SERVER_H3_SETTINGS.enableConnectProtocol(), loop.client.connection.enableConnectProtocol());

        // The server control stream carries the stream type and then SETTINGS.
        List<byte[]> wire = loop.server.receiver(loop.client.uniStreamId(Http3Loopback.CONTROL)).wire;
        assertTrue(wire.size() >= 2, "the stream type and the SETTINGS frame were written");
        assertEquals(0x00, wire.get(0)[0] & 0xFF, "the first byte is the control stream type");
        assertEquals(Http3FrameType.SETTINGS, wire.get(1)[0] & 0xFF, "the next frame is SETTINGS");
    }

    @Test
    public void testFirstControlFrameMustBeSettings() throws Exception {
        Http3Loopback loop = this.freshLoop();
        var waiting = loop.server.connection.whenPeerSettingsReceived();
        // A GOAWAY before any SETTINGS is a connection error of type H3_MISSING_SETTINGS.
        byte[] head = Http3CodecTestSupport.join(new byte[] { 0x00 }, Http3CodecTestSupport.frame(Http3FrameType.GOAWAY, QuicVarInt.encode(0)));
        loop.client.send(Http3Loopback.CONTROL, head);
        assertEquals(Http3ErrorCode.H3_MISSING_SETTINGS, loop.server.closedWith);
        assertNotNull(loop.server.connection.failure());
        assertSame(loop.server.connection.failure(), waiting.getCause());
    }

    @Test
    public void testSecondSettingsFrameIsRejected() throws Exception {
        Http3Loopback loop = this.loop();
        byte[] settings = Http3Settings.defaultLocalSettings(false).settingsPayload();
        loop.client.send(Http3Loopback.CONTROL, Http3CodecTestSupport.frame(Http3FrameType.SETTINGS, settings));
        assertEquals(Http3ErrorCode.H3_FRAME_UNEXPECTED, loop.server.closedWith);
    }

    @Test
    public void testHttp2ReservedSettingIsRejected() throws Exception {
        Http3Loopback loop = this.freshLoop();
        // Setting 0x02 was used in HTTP/2: sending it is a connection error of type H3_SETTINGS_ERROR.
        byte[] payload = Http3CodecTestSupport.join(QuicVarInt.encode(0x02), QuicVarInt.encode(1));
        byte[] head = Http3CodecTestSupport.join(new byte[] { 0x00 }, Http3CodecTestSupport.frame(Http3FrameType.SETTINGS, payload));
        loop.client.send(Http3Loopback.CONTROL, head);
        assertEquals(Http3ErrorCode.H3_SETTINGS_ERROR, loop.server.closedWith);
    }

    @Test
    public void testEnableConnectProtocolValueIsChecked() throws Exception {
        // A value above 1 is a connection error, reserved and unknown settings are ignored.
        Http3Loopback bad = this.freshLoop();
        byte[] payload = Http3CodecTestSupport.join(QuicVarInt.encode(Http3Settings.SETTINGS_ENABLE_CONNECT_PROTOCOL), QuicVarInt.encode(2));
        byte[] head = Http3CodecTestSupport.join(new byte[] { 0x00 }, Http3CodecTestSupport.frame(Http3FrameType.SETTINGS, payload));
        bad.client.send(Http3Loopback.CONTROL, head);
        assertEquals(Http3ErrorCode.H3_SETTINGS_ERROR, bad.server.closedWith);

        Http3Loopback good = this.freshLoop();
        byte[] allowed = Http3CodecTestSupport.join(QuicVarInt.encode(0x1f * 3 + 0x21), QuicVarInt.encode(99));
        byte[] allowedHead = Http3CodecTestSupport.join(new byte[] { 0x00 }, Http3CodecTestSupport.frame(Http3FrameType.SETTINGS, allowed));
        good.client.send(Http3Loopback.CONTROL, allowedHead);
        assertEquals(-1L, good.server.closedWith, "reserved and unknown settings are ignored");
        assertTrue(good.server.connection.isReady());
    }

    // ========================= 关键单向 stream =========================

    @Test
    public void testSecondControlStreamIsRejected() throws Exception {
        Http3Loopback loop = this.loop();
        // The peer opens a second control stream: H3_STREAM_CREATION_ERROR.
        // The peer opens a second control stream on a fresh stream ID: H3_STREAM_CREATION_ERROR.
        loop.server.receiver(loop.client.nextUniStream()).feed(new byte[] { 0x00 }, false);
        assertEquals(Http3ErrorCode.H3_STREAM_CREATION_ERROR, loop.server.closedWith);
    }

    @Test
    public void testSecondQpackEncoderStreamIsRejected() throws Exception {
        Http3Loopback loop = this.loop();
        loop.server.receiver(loop.client.nextUniStream()).feed(new byte[] { 0x02 }, false); // a second QPACK encoder stream
        assertEquals(Http3ErrorCode.H3_STREAM_CREATION_ERROR, loop.server.closedWith);
    }

    @Test
    public void testClosedCriticalStreamIsConnectionError() throws Exception {
        Http3Loopback loop = this.loop();
        loop.client.finish(Http3Loopback.CONTROL);
        assertEquals(Http3ErrorCode.H3_CLOSED_CRITICAL_STREAM, loop.server.closedWith);
    }

    @Test
    public void testResetQpackStreamIsConnectionError() throws Exception {
        Http3Loopback loop = this.loop();
        // The peer resets its QPACK decoder stream; the client observing the reset treats this as a connection error.
        loop.client.receiver(loop.server.uniStreamId(Http3Loopback.DECODER)).reset(Http3ErrorCode.H3_NO_ERROR);
        assertEquals(Http3ErrorCode.H3_CLOSED_CRITICAL_STREAM, loop.client.closedWith);
    }

    @Test
    public void testUnknownUniStreamTypeIsDiscarded() throws Exception {
        Http3Loopback loop = this.loop();
        // Reserved stream type 0x21 with arbitrary content: reading is aborted quietly, the connection stays up.
        long unknownStream = loop.client.nextUniStream();
        loop.server.receiver(unknownStream).feed(Http3CodecTestSupport.hex("21 aa bb"), false);
        assertEquals(-1L, loop.server.closedWith);
        loop.server.receiver(unknownStream).feed(new byte[0], true);
        assertEquals(-1L, loop.server.closedWith, "ending an unknown stream is not an error");
        assertTrue(loop.server.connection.isReady());
    }

    // ========================= GOAWAY =========================

    @Test
    public void testGoawayIdentifierMustBeRequestStream() throws Exception {
        Http3Loopback loop = this.loop();
        // A server GOAWAY carries a client-initiated bidirectional stream ID: 5 is not one.
        loop.server.send(Http3Loopback.CONTROL, Http3CodecTestSupport.frame(Http3FrameType.GOAWAY, QuicVarInt.encode(5)));
        assertEquals(Http3ErrorCode.H3_ID_ERROR, loop.client.closedWith);
    }

    @Test
    public void testGoawayIdentifierMustNotIncrease() throws Exception {
        Http3Loopback loop = this.loop();
        loop.server.connection.sendGoaway(4);
        assertEquals(4L, loop.client.connection.goAwayId());
        List<Object> events = loop.client.remoteEvents();
        assertEquals(1, events.size());
        assertEquals(4L, ((Http3GoawayEvent) events.get(0)).goAwayId());

        // A peer that announces a larger identifier than before is a protocol violation, RFC 9114 Section 7.2.6.
        byte[] increasing = Http3CodecTestSupport.frame(Http3FrameType.GOAWAY, QuicVarInt.encode(8));
        loop.server.send(Http3Loopback.CONTROL, increasing);
        assertEquals(Http3ErrorCode.H3_ID_ERROR, loop.client.closedWith);
    }

    @Test
    public void testGoawaySentMustNotIncrease() throws Exception {
        Http3Loopback loop = this.loop();
        loop.server.connection.sendGoaway(8);
        assertThrows(IllegalArgumentException.class, () -> loop.server.connection.sendGoaway(12));
        loop.server.connection.sendGoaway(4); // a smaller identifier is a legitimate refinement
        assertEquals(4L, loop.server.connection.sentGoAwayId());
    }

    @Test
    public void testClientGoawayCarriesPushId() throws Exception {
        Http3Loopback loop = this.loop();
        loop.client.connection.sendGoaway(Http3Context.MAX_CLIENT_GOAWAY);
        assertEquals(Http3Context.MAX_CLIENT_GOAWAY, loop.server.connection.goAwayId());
        assertEquals(-1L, loop.server.closedWith);
    }

    // ========================= MAX_PUSH_ID / CANCEL_PUSH =========================

    @Test
    public void testMaxPushIdGrantsPushQuota() throws Exception {
        Http3Loopback loop = this.loop();
        loop.client.send(Http3Loopback.CONTROL, Http3CodecTestSupport.frame(Http3FrameType.MAX_PUSH_ID, QuicVarInt.encode(1)));
        assertEquals(-1L, loop.server.closedWith);
        assertEquals(0L, loop.server.connection.allocatePushId());
        assertEquals(1L, loop.server.connection.allocatePushId());
        assertThrows(HttpProtocolException.class, () -> loop.server.connection.allocatePushId(), "the quota of 2 pushes is used up");
    }

    @Test
    public void testMaxPushIdMustNotDecrease() throws Exception {
        Http3Loopback loop = this.loop();
        loop.client.send(Http3Loopback.CONTROL, Http3CodecTestSupport.frame(Http3FrameType.MAX_PUSH_ID, QuicVarInt.encode(4)));
        loop.client.send(Http3Loopback.CONTROL, Http3CodecTestSupport.frame(Http3FrameType.MAX_PUSH_ID, QuicVarInt.encode(2)));
        assertEquals(Http3ErrorCode.H3_ID_ERROR, loop.server.closedWith);
    }

    @Test
    public void testClientMustNotReceiveMaxPushId() throws Exception {
        Http3Loopback loop = this.loop();
        loop.server.send(Http3Loopback.CONTROL, Http3CodecTestSupport.frame(Http3FrameType.MAX_PUSH_ID, QuicVarInt.encode(4)));
        assertEquals(Http3ErrorCode.H3_FRAME_UNEXPECTED, loop.client.closedWith);
    }

    @Test
    public void testCancelPushForUnknownIdAtServer() throws Exception {
        Http3Loopback loop = this.loop();
        loop.client.send(Http3Loopback.CONTROL, Http3CodecTestSupport.frame(Http3FrameType.CANCEL_PUSH, QuicVarInt.encode(7)));
        assertEquals(Http3ErrorCode.H3_ID_ERROR, loop.server.closedWith);
    }

    @Test
    public void testCancelPushForUnpromisedIdAtClient() throws Exception {
        Http3Loopback loop = this.loop();
        // The client never sent a MAX_PUSH_ID: any Push ID is above what is allowed.
        loop.server.send(Http3Loopback.CONTROL, Http3CodecTestSupport.frame(Http3FrameType.CANCEL_PUSH, QuicVarInt.encode(0)));
        assertEquals(Http3ErrorCode.H3_ID_ERROR, loop.client.closedWith);
    }

    @Test
    public void testServerCannotPushWithoutQuota() throws Exception {
        Http3Loopback loop = this.loop();
        assertThrows(HttpProtocolException.class, () -> loop.server.connection.allocatePushId(), "no MAX_PUSH_ID was received");
        loop.client.connection.sendGoaway(Http3Context.MAX_CLIENT_GOAWAY);
        // After the client's GOAWAY the server will not promise new pushes either.
        loop.client.send(Http3Loopback.CONTROL, Http3CodecTestSupport.frame(Http3FrameType.MAX_PUSH_ID, QuicVarInt.encode(4)));
        loop.server.connection.allocatePushId();
        loop.server.connection.sendGoaway(0);
        assertThrows(HttpProtocolException.class, () -> loop.server.connection.allocatePushId(), "no new promises after GOAWAY");
    }

    // ========================= push stream =========================

    @Test
    public void testPushStreamFromClientIsRejected() throws Exception {
        Http3Loopback loop = this.loop();
        // Only a server may open push streams: stream type 0x01 from the client is a connection error.
        loop.server.receiver(loop.client.nextUniStream()).feed(Http3CodecTestSupport.hex("01 00"), false);
        assertEquals(Http3ErrorCode.H3_STREAM_CREATION_ERROR, loop.server.closedWith);
    }

    @Test
    public void testPushStreamPushIdRules() throws Exception {
        Http3Loopback loop = this.loop();
        loop.client.connection.sendMaxPushId(2); // the grant the client records, and the server receives

        // Push ID 0 is fine, a second push stream with the same ID is H3_ID_ERROR.
        loop.client.receiver(loop.server.nextUniStream()).feed(Http3CodecTestSupport.hex("01 00"), false);
        assertEquals(-1L, loop.client.closedWith);
        loop.client.receiver(loop.server.nextUniStream()).feed(Http3CodecTestSupport.hex("01 00"), false);
        assertEquals(Http3ErrorCode.H3_ID_ERROR, loop.client.closedWith);
    }

    @Test
    public void testPushStreamAboveMaxPushId() throws Exception {
        Http3Loopback loop = this.loop();
        loop.client.connection.sendMaxPushId(0);
        // Push ID 1 exceeds the granted Push ID 0.
        loop.client.receiver(loop.server.nextUniStream()).feed(Http3CodecTestSupport.hex("01 01"), false);
        assertEquals(Http3ErrorCode.H3_ID_ERROR, loop.client.closedWith);
    }

    // ========================= QPACK 阻塞与唤醒 =========================

    @Test
    void closingBlockedStreamReturnsItsQpackBudgetOnce() throws Exception {
        Http3Settings settings = Http3Settings.defaultLocalSettings(true).qpackBlockedStreams(1);
        Http3Loopback loop = new Http3Loopback(this::openCodecContext, CLIENT_H3_SETTINGS, settings).start();
        loop.client.holdEncoderInstructions();
        Http3Loopback.Stream first = loop.request();
        FullHttpRequest request = this.getRequest();
        request.addHeader("x-dynamic", "first");
        assertTrue(first.send(request));
        assertTrue(first.takeRemote().isEmpty());

        // 关闭管线时，decoder stream 只通知一次取消。
        long decoderId = loop.server.uniStreamId(Http3Loopback.DECODER);
        List<byte[]> instructions = loop.client.receiver(decoderId).wire;
        int before = instructions.size();
        first.remote.objects.onClose(first.remote.context);
        first.remote.objects.onClose(first.remote.context);
        assertEquals(before + 1, instructions.size());
        assertArrayEquals(hex("40"), instructions.get(before));

        // 后一条请求可以再次使用唯一的阻塞额度。
        Http3Loopback.Stream next = loop.request();
        FullHttpRequest second = this.getRequest();
        second.addHeader("x-dynamic", "next");
        assertTrue(next.send(second));
        assertTrue(next.takeRemote().isEmpty());
        loop.client.releaseEncoderInstructions();
        next.remote.process();

        List<HttpObject> decoded = next.takeRemote();
        try {
            assertEquals(3, decoded.size());
            assertEquals("next", assertInstanceOf(HttpHeaders.class, decoded.get(1)).getString("x-dynamic"));
        } finally {
            decoded.forEach(HttpObject::release);
        }
    }

    @Test
    public void testBlockedSectionWaitsForEncoderInstructions() throws Exception {
        Http3Loopback loop = this.blockingLoop();
        // The client keeps its QPACK encoder stream instructions: the server cannot decode the field section.
        loop.client.holdEncoderInstructions();

        Http3Loopback.Stream stream = loop.request();
        FullHttpRequest request = HttpObjectUtils.newFullRequest(HttpVersion.HTTP_3_0, HttpMethod.GET, "/");
        request.scheme("https");
        request.addHeader("x-dynamic", "value");
        assertTrue(stream.send(request), "the request was encoded");

        List<HttpObject> received = stream.takeRemote();
        assertTrue(received.isEmpty(), "the field section waits for the dynamic table entries");

        // The instructions arrive, the blocked stream decodes without any help from the application.
        loop.client.releaseEncoderInstructions();
        stream.remote.process();
        received = stream.takeRemote();
        assertEquals(3, received.size(), "start line, headers and the final marker");
        assertInstanceOf(HttpRequest.class, received.get(0));
        assertEquals(HttpMethod.GET, ((net.hasor.neta.codec.http.HttpRequest) received.get(0)).method());
        assertEquals("value", ((net.hasor.neta.codec.http.HttpHeaders) received.get(1)).getString("x-dynamic"));
    }

    @Test
    public void testDynamicTableRoundTrip() throws Exception {
        Http3Loopback loop = this.loop();
        Http3Loopback.Stream stream = loop.request();
        FullHttpRequest request = HttpObjectUtils.newFullRequest(HttpVersion.HTTP_3_0, HttpMethod.GET, "/");
        request.scheme("https");
        request.addHeader("x-dynamic", "value");
        assertTrue(stream.send(request));

        List<HttpObject> received = stream.takeRemote();
        assertEquals(3, received.size());
        assertEquals("value", ((net.hasor.neta.codec.http.HttpHeaders) received.get(1)).getString("x-dynamic"));

        // A second request can reference the entry the first one inserted.
        Http3Loopback.Stream second = loop.request();
        FullHttpRequest again = HttpObjectUtils.newFullRequest(HttpVersion.HTTP_3_0, HttpMethod.GET, "/");
        again.scheme("https");
        again.addHeader("x-dynamic", "value");
        assertTrue(second.send(again));
        List<HttpObject> received2 = second.takeRemote();
        assertEquals(3, received2.size());
        assertEquals("value", ((net.hasor.neta.codec.http.HttpHeaders) received2.get(1)).getString("x-dynamic"));
    }

    // ========================= 请求记账 =========================

    @Test
    public void testLastStreamIdTracking() throws Exception {
        Http3Loopback loop = this.loop();
        assertEquals(0L, loop.server.connection.lastStreamId());
        Http3Loopback.Stream stream = loop.request();
        assertTrue(stream.send(this.getRequest()));
        assertEquals(0L, loop.server.connection.lastStreamId());
        Http3Loopback.Stream second = loop.request();
        assertTrue(second.send(this.getRequest()));
        assertEquals(4L, loop.server.connection.lastStreamId());
    }

    @Test
    public void testRequestAfterGoawayIsRefused() throws Exception {
        Http3Loopback loop = this.loop();
        loop.server.connection.sendGoaway(0);
        assertEquals(0L, loop.client.connection.goAwayId(), "the GOAWAY arrived at the client");
        Http3Loopback.Stream stream = loop.request();
        FullHttpRequest request = HttpObjectUtils.newFullRequest(HttpVersion.HTTP_3_0, HttpMethod.GET, "/");
        request.scheme("https");
        assertFalse(stream.send(request), "a client does not start new requests after GOAWAY");
    }
}
