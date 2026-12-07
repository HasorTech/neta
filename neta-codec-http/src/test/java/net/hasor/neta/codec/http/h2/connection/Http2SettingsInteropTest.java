/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2.connection;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.hpack.HpackDecoder;
import org.eclipse.jetty.http2.hpack.HpackEncoder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2SettingsInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean secure;

    public Http2SettingsInteropTest(boolean secure) {
        this.secure = secure;
    }

    @Test
    public void inFlightDefaultTableBlocksPrecedeAcknowledgedReduction() throws Exception {
        for (int limit : new int[] { 0, 128 }) {
            try (Endpoint endpoint = new Endpoint(this.secure, limit); Peer peer = endpoint.connect()) {
                byte[] first = peer.request(1, "/");
                assertArrayEquals(new byte[] { 0x3f, (byte) 0xe1, 0x1f }, Arrays.copyOf(first, 3));
                byte[] second = peer.request(3, "/");
                assertNotEquals(0x20, (second[0] & 0xe0));
                peer.response(1, false, false);
                peer.response(3, false, false);
                peer.barrier(0);
                byte[] reduced = peer.request(5, "/");
                assertArrayEquals(limit == 0 ? new byte[] { 0x20 } : new byte[] { 0x3f, 97 }, Arrays.copyOf(reduced, limit == 0 ? 1 : 2));
                peer.response(5, false, false);
                peer.request(7, "/");
                peer.response(7, false, false);

                assertEquals(4, endpoint.requests.get());
                assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
            }
        }
    }

    @Test
    public void acknowledgedZeroTableAcceptsExplicitJettySizeUpdate() throws Exception {
        try (Endpoint endpoint = new Endpoint(this.secure, 0); Peer peer = endpoint.connect()) {
            peer.barrier(1);
            byte[] block = peer.request(1, "/", true);
            assertEquals(0x20, block[0] & 255);
            peer.response(1, false, false);
            block = peer.request(3, "/");
            assertNotEquals(0x20, (block[0] & 0xe0));
            peer.response(3, false, false);

            assertEquals(2, endpoint.requests.get());
            assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
        }
    }

    @Test
    public void jettyInitialZeroTableWithoutSizeUpdateIsACompressionError() throws Exception {
        try (Endpoint endpoint = new Endpoint(this.secure, 0); Peer peer = endpoint.connect()) {
            peer.barrier(1);
            // Jetty starts its private table at zero and does not signal the HTTP/2 default-to-zero change.
            byte[] block = peer.request(1, "/");
            assertNotEquals(0x20, (block[0] & 0xe0));
            peer.expectGoAway(9);

            assertEquals(0, endpoint.requests.get());
            assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
        }
    }

    @Test
    public void acknowledgedReductionRejectsPeerUsingThePreviousLimit() throws Exception {
        for (int limit : new int[] { 0, 128 }) {
            try (Endpoint endpoint = new Endpoint(this.secure, limit); Peer peer = endpoint.connect()) {
                peer.barrier(1);
                peer.encoder.setTableCapacity(4096);
                byte[] block = peer.request(1, "/");
                assertArrayEquals(new byte[] { 0x3f, (byte) 0xe1, 0x1f }, Arrays.copyOf(block, 3));
                peer.expectGoAway(9);

                assertEquals(0, endpoint.requests.get());
                assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
            }
        }
    }

    @Test
    public void jettyDecodesResizeHistoryAndEverySettingsFrameIsAcknowledged() throws Exception {
        try (Endpoint endpoint = new Endpoint(this.secure); Peer peer = endpoint.connect()) {
            peer.barrier(1);
            peer.request(1, "/");
            peer.response(1, false, false);
            peer.decoder.setMaxTableCapacity(128);
            peer.writeFrame(4, 0, 0, settings(1, 0, 1, 128));
            peer.writeFrame(4, 0, 0, settings(0xeeee, 0xffffffffL));
            peer.writeFrame(4, 0, 0, new byte[0]);
            peer.barrier(3);
            peer.request(3, "/");
            byte[] block = peer.response(3, false, false);
            assertArrayEquals(new byte[] { 0x20, 0x3f, 97 }, Arrays.copyOf(block, 3));
            peer.decoder.setMaxTableCapacity(4096);
            peer.writeFrame(4, 0, 0, settings(1, 0));
            peer.writeFrame(4, 0, 0, settings(1, 4096));
            peer.barrier(2);
            peer.request(5, "/");
            block = peer.response(5, false, false);
            assertArrayEquals(new byte[] { 0x20, 0x3f, (byte) 0xe1, 0x1f }, Arrays.copyOf(block, 4));
            peer.request(7, "/");
            block = peer.response(7, false, false);

            assertNotEquals(0x20, (block[0] & 0xe0), "size updates must not repeat on every block");
            assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
        }
    }

    @Test
    public void peerFrameLimitControlsHeadersContinuationsAndData() throws Exception {
        try (Endpoint endpoint = new Endpoint(this.secure); Peer peer = endpoint.connect()) {
            peer.barrier(1);
            int stream = 1;
            for (int limit : new int[] { 16384, 32768, 16384 }) {
                peer.maxFrameSize = limit;
                peer.writeFrame(4, 0, 0, settings(5, limit));
                peer.barrier(1);
                peer.request(stream, "/large");
                try {
                    peer.response(stream, true, false);
                } catch (IOException e) {
                    throw new AssertionError("stream=" + stream + " peerLimit=" + limit + " endpointErrors=" + endpoint.errors, e);
                }
                stream += 2;
            }
            assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
        }
    }

    @Test
    public void jettySharesCompressionStateAcrossResponsesAndPushPromises() throws Exception {
        try (Endpoint endpoint = new Endpoint(this.secure); Peer peer = endpoint.connect()) {
            peer.barrier(1);
            peer.request(1, "/");
            peer.response(1, false, false);
            peer.request(3, "/push");
            peer.response(3, false, true);
            peer.request(5, "/");
            peer.response(5, false, false);
            assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
        }
    }

    @Test
    public void zeroWindowResumesBodyBeforeJettyDecodesTrailers() throws Exception {
        try (Endpoint endpoint = new Endpoint(this.secure); Peer peer = endpoint.connect()) {
            peer.barrier(1);
            peer.writeFrame(4, 0, 0, settings(4, 0));
            peer.barrier(1);
            peer.request(1, "/flow");
            FlowResponse response = peer.awaitFlow(1, 0, false);
            peer.flowBarrier(0);

            assertEquals(0, response.body.size());
            assertFalse(response.ended);
            assertNull(response.trailer);
            peer.credit(1, 2);
            peer.awaitFlow(1, 2, false);
            peer.flowBarrier(0);

            assertEquals("ab", response.body.toString(StandardCharsets.US_ASCII));
            assertFalse(response.ended);
            assertNull(response.trailer);
            peer.credit(1, 3);
            peer.awaitFlow(1, 5, true);

            assertEquals("abcde", response.body.toString(StandardCharsets.US_ASCII));
            assertEquals("yes", response.trailer);
            assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
        }
    }

    @Test
    public void oneBlockedStreamDoesNotBlockAnotherStreamOrPing() throws Exception {
        try (Endpoint endpoint = new Endpoint(this.secure); Peer peer = endpoint.connect()) {
            peer.barrier(1);
            peer.writeFrame(4, 0, 0, settings(4, 0));
            peer.barrier(1);
            peer.request(1, "/flow");
            peer.request(3, "/flow");
            FlowResponse first = peer.awaitFlow(1, 0, false);
            FlowResponse second = peer.awaitFlow(3, 0, false);
            peer.credit(3, 5);
            peer.awaitFlow(3, 5, true);
            peer.flowBarrier(0);

            assertEquals(0, first.body.size());
            assertFalse(first.ended);
            assertEquals("abcde", second.body.toString(StandardCharsets.US_ASCII));
            peer.credit(1, 5);
            peer.awaitFlow(1, 5, true);

            assertEquals("abcde", first.body.toString(StandardCharsets.US_ASCII));
            assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
        }
    }

    @Test
    public void initialWindowReductionPreservesNegativeCredit() throws Exception {
        try (Endpoint endpoint = new Endpoint(this.secure); Peer peer = endpoint.connect()) {
            peer.barrier(1);
            peer.writeFrame(4, 0, 0, settings(4, 2));
            peer.barrier(1);
            peer.request(1, "/flow");
            FlowResponse response = peer.awaitFlow(1, 2, false);
            peer.writeFrame(4, 0, 0, settings(4, 0));
            peer.flowBarrier(1);
            peer.credit(1, 2);
            peer.flowBarrier(0);

            assertEquals("ab", response.body.toString(StandardCharsets.US_ASCII));
            assertFalse(response.ended);
            peer.credit(1, 3);
            peer.awaitFlow(1, 5, true);

            assertEquals("abcde", response.body.toString(StandardCharsets.US_ASCII));
            assertEquals("yes", response.trailer);
            assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
        }
    }

    @Test
    public void connectionCreditIsNotRaisedByStreamSettingsOrStreamUpdates() throws Exception {
        try (Endpoint endpoint = new Endpoint(this.secure); Peer peer = endpoint.connect()) {
            peer.barrier(1);
            peer.writeFrame(4, 0, 0, settings(4, 100000));
            peer.barrier(1);
            peer.request(1, "/flow-large");
            FlowResponse response = peer.awaitFlow(1, 65535, false);
            peer.credit(1, 100000);
            peer.flowBarrier(0);

            assertEquals(65535, response.body.size());
            assertFalse(response.ended);
            peer.credit(0, 4465);
            peer.awaitFlow(1, 70000, true);

            assertEquals("b".repeat(70000), response.body.toString(StandardCharsets.US_ASCII));
            assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
        }
    }

    @Test
    public void explicitErrorGoawayClosesWithoutWaitingForBlockedBodyCredit() throws Exception {
        try (Endpoint endpoint = new Endpoint(this.secure); Peer peer = endpoint.connect()) {
            peer.barrier(1);
            peer.writeFrame(4, 0, 0, settings(4, 0));
            peer.barrier(1);
            peer.request(1, "/flow");
            FlowResponse response = peer.awaitFlow(1, 0, false);
            ByteBuf body = endpoint.flowBody.get();
            assertNotNull(body);
            assertTrue(body.refCnt() > 0);
            assertFalse(response.ended);

            byte[] diagnostic = "internal application error".getBytes(StandardCharsets.US_ASCII);
            endpoint.channel.get().fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, 1, Http2ErrorCode.INTERNAL_ERROR, diagnostic));
            peer.expectLocalGoaway(1, Http2ErrorCode.INTERNAL_ERROR, diagnostic);
            assertEquals(-1, peer.socket.getInputStream().read(), "the peer must receive EOF after the error GOAWAY");
            assertTrue(waitUntil(() -> body.refCnt() == 0, 1000L), "the blocked response body must be released");
            assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
        }
    }

    @Test
    public void explicitSuccessGoawayKeepsTheConnectionAndItsAcceptedStream() throws Exception {
        try (Endpoint endpoint = new Endpoint(this.secure); Peer peer = endpoint.connect()) {
            peer.barrier(1);
            peer.writeFrame(4, 0, 0, settings(4, 0));
            peer.barrier(1);
            peer.request(1, "/flow");
            FlowResponse response = peer.awaitFlow(1, 0, false);
            assertFalse(response.ended);

            endpoint.channel.get().fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, 1, Http2ErrorCode.NO_ERROR, null));
            peer.expectLocalGoaway(1, Http2ErrorCode.NO_ERROR, new byte[0]);
            peer.flowBarrier(0);

            peer.credit(1, 5);
            peer.awaitFlow(1, 5, true);
            assertEquals("abcde", response.body.toString(StandardCharsets.US_ASCII));
            assertEquals("yes", response.trailer);
            assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
        }
    }

    private static byte[] settings(long... pairs) {
        ByteBuffer payload = ByteBuffer.allocate(pairs.length / 2 * 6);
        for (int i = 0; i < pairs.length; i += 2) {
            payload.putShort((short) pairs[i]).putInt((int) pairs[i + 1]);
        }

        return payload.array();
    }

    /** Uses Jetty HPACK and independent wire framing, never Neta's frame codec. */
    private static final class Peer implements AutoCloseable {
        private final Socket                     socket;
        private final HpackEncoder               encoder         = new HpackEncoder();
        private final HpackDecoder               decoder         = new HpackDecoder(4096, 131072);
        private final Map<Integer, FlowResponse> responses       = new HashMap<>();
        private final ByteArrayOutputStream      flowHeaderBlock = new ByteArrayOutputStream();
        private       int                        flowHeaderStream;
        private       boolean                    flowHeaderEnd;
        private       int                        maxFrameSize    = 16384;
        private       int                        ping;

        private Peer(Socket socket) throws IOException {
            this.socket = socket;
            socket.setSoTimeout(5000);
            socket.getOutputStream().write("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            writeFrame(4, 0, 0, new byte[0]);
        }

        private byte[] request(int stream, String path) throws Exception {
            return request(stream, path, false);
        }

        private byte[] request(int stream, String path, boolean explicitTableUpdate) throws Exception {
            HttpFields fields = new HttpFields();
            fields.add("x-request", "repeated");
            String scheme = this.socket instanceof SSLSocket ? "https" : "http";
            MetaData.Request request = new MetaData.Request("GET", new HttpURI(scheme + "://127.0.0.1:" + this.socket.getPort() + path), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
            ByteBuffer block = ByteBuffer.allocate(4096);
            if (explicitTableUpdate) {
                this.encoder.encodeMaxDynamicTableSize(block, this.encoder.getTableCapacity());
            }
            this.encoder.encode(block, request);
            byte[] encoded = Arrays.copyOf(block.array(), block.position());
            writeFrame(1, 5, stream, encoded);
            return encoded;
        }

        private void expectGoAway(int errorCode) throws IOException {
            for (int i = 0; i < 64; i++) {
                Frame frame = readFrame();
                if (frame.type == 7) {
                    assertEquals(0, frame.stream);
                    assertTrue(frame.payload.length >= 8);
                    assertEquals(0, ByteBuffer.wrap(frame.payload).getInt() & 0x7fffffff);
                    assertEquals(errorCode, ByteBuffer.wrap(frame.payload).getInt(4));
                    return;
                }

                assertTrue(frame.type == 4 || frame.type == 8, "unexpected frame before GOAWAY: " + frame.type);
            }
            fail("GOAWAY did not arrive");
        }

        private void expectLocalGoaway(int lastStream, long errorCode, byte[] diagnostic) throws IOException {
            Frame frame = this.readFrame();
            assertEquals(7, frame.type);
            assertEquals(0, frame.flags);
            assertEquals(0, frame.stream);
            ByteBuffer payload = ByteBuffer.wrap(frame.payload);
            assertEquals(lastStream, payload.getInt());
            assertEquals(errorCode, Integer.toUnsignedLong(payload.getInt()));
            byte[] actual = new byte[payload.remaining()];
            payload.get(actual);
            assertArrayEquals(diagnostic, actual);
        }

        private void barrier(int expectedAcks) throws IOException {
            byte[] token = ByteBuffer.allocate(8).putLong(++this.ping).array();
            writeFrame(6, 0, 0, token);
            int acks = 0;
            for (int i = 0; i < 64; i++) {
                Frame frame = readFrame();
                if (frame.type == 4 && (frame.flags & 1) != 0) {
                    assertEquals(0, frame.stream);
                    assertEquals(0, frame.payload.length);
                    acks++;
                } else if (frame.type == 6) {
                    assertEquals(1, frame.flags);
                    assertEquals(0, frame.stream);
                    assertArrayEquals(token, frame.payload);
                    assertEquals(expectedAcks, acks);
                    return;
                } else {
                    assertTrue(frame.type == 4 || frame.type == 8, "unexpected frame " + frame.type);
                }
            }
            fail("PING acknowledgement did not arrive");
        }

        private byte[] response(int stream, boolean large, boolean expectPush) throws Exception {
            ByteArrayOutputStream headerBlock = new ByteArrayOutputStream();
            ByteArrayOutputStream body = new ByteArrayOutputStream();
            boolean headersComplete = false;
            boolean continued = false;
            boolean pushed = false;

            for (int i = 0; i < 128; i++) {
                Frame frame;
                try {
                    frame = readFrame();
                } catch (IOException e) {
                    throw new IOException("headerBytes=" + headerBlock.size() + " headersComplete=" + headersComplete + " bodyBytes=" + body.size(), e);
                }
                if (frame.type == 4 || frame.type == 8) {
                    continue;
                }

                assertEquals(stream, frame.stream);
                if (frame.type == 5) {
                    assertTrue(expectPush);
                    assertFalse(pushed);
                    assertEquals(4, frame.flags);
                    assertEquals(2, ByteBuffer.wrap(frame.payload).getInt());
                    MetaData promised = this.decoder.decode(ByteBuffer.wrap(frame.payload, 4, frame.payload.length - 4));
                    assertInstanceOf(MetaData.Request.class, promised);
                    assertEquals("/pushed", ((MetaData.Request) promised).getURI().getPath());
                    assertEquals("new-entry", promised.getFields().get("x-push"));
                    pushed = true;
                    continue;
                }

                if (frame.type == 1 || frame.type == 9) {
                    assertFalse(headersComplete);
                    assertEquals(headerBlock.size() == 0 ? 1 : 9, frame.type);
                    continued |= frame.type == 9;
                    headerBlock.write(frame.payload);
                    if ((frame.flags & 4) != 0) {
                        MetaData response = this.decoder.decode(ByteBuffer.wrap(headerBlock.toByteArray()));
                        assertInstanceOf(MetaData.Response.class, response);
                        assertEquals(200, ((MetaData.Response) response).getStatus());
                        assertEquals("original-entry", response.getFields().get("x-response"));
                        assertEquals(large ? "v".repeat(40000) : null, response.getFields().get("x-large"));
                        headersComplete = true;
                    }
                } else {
                    assertEquals(0, frame.type, "expected DATA");
                    assertTrue(headersComplete);
                    body.write(frame.payload);
                }
                if ((frame.type == 0 || frame.type == 1) && (frame.flags & 1) != 0) {
                    assertTrue(headersComplete);
                    assertEquals(expectPush, pushed);
                    assertEquals(large, continued);
                    assertEquals(large ? "b".repeat(40000) : "", body.toString(StandardCharsets.US_ASCII));
                    if (body.size() > 0) {
                        writeFrame(8, 0, 0, ByteBuffer.allocate(4).putInt(body.size()).array());
                        writeFrame(8, 0, stream, ByteBuffer.allocate(4).putInt(body.size()).array());
                    }
                    return headerBlock.toByteArray();
                }
            }
            throw new AssertionError("response did not end");
        }

        private void credit(int stream, int amount) throws IOException {
            writeFrame(8, 0, stream, ByteBuffer.allocate(4).putInt(amount).array());
        }

        private FlowResponse awaitFlow(int stream, int bytes, boolean end) throws Exception {
            for (int i = 0; i < 128; i++) {
                FlowResponse response = this.responses.get(stream);
                if (response != null && response.headers && response.body.size() >= bytes && (!end || response.ended)) {
                    return response;
                }

                acceptFlow(readFrame());
            }
            throw new AssertionError("response did not reach expected state on stream " + stream);
        }

        private void flowBarrier(int expectedAcks) throws Exception {
            byte[] token = ByteBuffer.allocate(8).putLong(++this.ping).array();
            writeFrame(6, 0, 0, token);
            int acks = 0;
            for (int i = 0; i < 128; i++) {
                Frame frame = readFrame();
                if (frame.type == 6) {
                    assertEquals(0, this.flowHeaderStream);
                    assertEquals(1, frame.flags);
                    assertArrayEquals(token, frame.payload);
                    assertEquals(expectedAcks, acks);
                    return;
                }

                if (frame.type == 4 && frame.flags == 1) {
                    acks++;
                } else {
                    acceptFlow(frame);
                }
            }
            fail("PING acknowledgement did not arrive");
        }

        private void acceptFlow(Frame frame) throws Exception {
            if (this.flowHeaderStream != 0) {
                assertEquals(9, frame.type, "header blocks cannot be interleaved");
                assertEquals(this.flowHeaderStream, frame.stream);
            }
            if (frame.type == 4 || frame.type == 8) {
                return;
            }

            FlowResponse response = this.responses.computeIfAbsent(frame.stream, key -> new FlowResponse());
            assertFalse(response.ended, "frame after END_STREAM");
            if (frame.type == 1 || frame.type == 9) {
                if (frame.type == 1) {
                    assertEquals(0, this.flowHeaderStream);
                    this.flowHeaderStream = frame.stream;
                    this.flowHeaderEnd = (frame.flags & 1) != 0;
                } else {
                    assertEquals(this.flowHeaderStream, frame.stream);
                }
                this.flowHeaderBlock.write(frame.payload);
                if ((frame.flags & 4) != 0) {
                    MetaData decoded = this.decoder.decode(ByteBuffer.wrap(this.flowHeaderBlock.toByteArray()));
                    if (!response.headers) {
                        assertInstanceOf(MetaData.Response.class, decoded);
                        assertEquals(200, ((MetaData.Response) decoded).getStatus());
                        assertEquals("original-entry", decoded.getFields().get("x-response"));
                        response.headers = true;
                    } else {
                        assertFalse(decoded instanceof MetaData.Response);
                        response.trailer = decoded.getFields().get("x-end");
                        assertTrue(this.flowHeaderEnd, "trailers must end the stream");
                    }
                    response.ended = this.flowHeaderEnd;
                    this.flowHeaderStream = 0;
                    this.flowHeaderBlock.reset();
                }
            } else {
                assertEquals(0, frame.type, "expected DATA");
                assertTrue(response.headers);
                response.body.write(frame.payload);
                response.ended = (frame.flags & 1) != 0;
            }
        }

        private void writeFrame(int type, int flags, int stream, byte[] payload) throws IOException {
            ByteBuffer wire = ByteBuffer.allocate(9 + payload.length);
            wire.put((byte) (payload.length >>> 16)).put((byte) (payload.length >>> 8)).put((byte) payload.length);
            wire.put((byte) type).put((byte) flags).putInt(stream).put(payload);
            this.socket.getOutputStream().write(wire.array());
            this.socket.getOutputStream().flush();
        }

        private Frame readFrame() throws IOException {
            byte[] header = this.socket.getInputStream().readNBytes(9);
            assertEquals(9, header.length, "incomplete frame header");
            int length = ((header[0] & 255) << 16) | ((header[1] & 255) << 8) | (header[2] & 255);
            assertTrue(length <= this.maxFrameSize, "frame payload " + length + " exceeds peer limit " + this.maxFrameSize);
            byte[] payload = this.socket.getInputStream().readNBytes(length);
            assertEquals(length, payload.length);
            Frame frame = new Frame(header[3] & 255, header[4] & 255, ByteBuffer.wrap(header).getInt(5) & 0x7fffffff, payload);
            if (frame.type == 4 && (frame.flags & 1) == 0) {
                assertEquals(0, frame.stream);
                assertEquals(0, length % 6);
                ByteBuffer settings = ByteBuffer.wrap(payload);
                while (settings.hasRemaining()) {
                    int id = settings.getShort() & 0xffff;
                    long value = settings.getInt() & 0xffffffffL;
                    if (id == 1) {
                        this.encoder.setRemoteMaxDynamicTableSize((int) Math.min(value, 4096));
                    }
                }
                writeFrame(4, 1, 0, new byte[0]);
            }
            return frame;
        }

        @Override
        public void close() throws IOException {
            this.socket.close();
        }
    }

    private static final class FlowResponse {
        private final ByteArrayOutputStream body = new ByteArrayOutputStream();
        private       boolean               headers;
        private       boolean               ended;
        private       String                trailer;
    }

    private static final class Frame {
        private final int type;
        private final int flags;
        private final int stream;
        private final byte[] payload;

        private Frame(int type, int flags, int stream, byte[] payload) {
            this.type = type;
            this.flags = flags;
            this.stream = stream;
            this.payload = payload;
        }

        public int getType() {
            return this.type;
        }

        public int getFlags() {
            return this.flags;
        }

        public int getStream() {
            return this.stream;
        }

        public byte[] getPayload() {
            return this.payload;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Frame other
                && this.type == other.type
                && this.flags == other.flags
                && this.stream == other.stream
                && java.util.Objects.equals(this.payload, other.payload);
        }

        @Override
        public int hashCode() {
            int hash = Integer.hashCode(this.type);
            hash = 31 * hash + Integer.hashCode(this.flags);
            hash = 31 * hash + Integer.hashCode(this.stream);
            hash = 31 * hash + java.util.Objects.hashCode(this.payload);
            return hash;
        }

        @Override
        public String toString() {
            return "Frame[type=" + this.type + ", flags=" + this.flags + ", stream=" + this.stream + ", payload=" + this.payload + "]";
        }
    }

    private static final class Endpoint implements AutoCloseable {
        private final NetManager                  neta     = new NetManager();
        private final Queue<Throwable>            errors   = new ConcurrentLinkedQueue<>();
        private final AtomicInteger               requests = new AtomicInteger();
        private final AtomicReference<NetChannel> channel  = new AtomicReference<>();
        private final AtomicReference<ByteBuf>    flowBody = new AtomicReference<>();
        private final InteropTls                  tls;
        private final int                         port;

        private Endpoint(boolean secure) throws Exception {
            this(secure, 128);
        }

        private Endpoint(boolean secure, int tableSize) throws Exception {
            this.tls = secure ? new InteropTls() : null;
            Http2Settings local = new Http2Settings().headerTableSize(tableSize).maxFrameSize(65535);
            try {
                this.port = this.neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    if (this.tls != null) {
                        ctx.addLast("ssl", new SslDuplex(this.tls.netaConfig(true, "h2")));
                    }

                    ctx.addLast("frame", new Http2FrameDuplex(true, local));
                    ctx.addLast("message", new Http2ObjectDuplex(true, local));
                    ctx.addLast("aggregate", new HttpServerDuplexAggregator());
                    ctx.addLastDecoder("response", new ProtoHandler<FullHttpRequest, Object>() {
                        @Override
                        public void onActive(ProtoContext context) {
                            channel.set((NetChannel) context.getChannel());
                            context.getChannel().subscribe(data -> !data.isSuccess(), SubscribeMode.SYNC, data -> errors.add(data.getError()));
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) throws Throwable {
                            while (src.hasMore()) {
                                FullHttpRequest request = src.takeMessage();
                                try {
                                    assertFalse(request.isBad());
                                    assertEquals("repeated", request.getString("x-request"));
                                    requests.incrementAndGet();
                                    if (StringUtils.equals("/push", request.uri())) {
                                        String authority = "127.0.0.1:" + ((InetSocketAddress) context.getChannel().getLocalAddr()).getPort();
                                        HttpHeaders push = headers(":method", "GET", ":scheme", tls == null ? "http" : "https", ":authority", authority, ":path", "/pushed", "x-push", "new-entry");
                                        try {
                                            context.fireEventSnd(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(request.streamId(), 2, push));
                                        } finally {
                                            push.release();
                                        }
                                    }
                                    boolean large = StringUtils.equals("/large", request.uri());
                                    boolean flow = StringUtils.equals("/flow", request.uri());
                                    String body = large ? "b".repeat(40000) : StringUtils.equals("/flow-large", request.uri()) ? "b".repeat(70000) : flow ? "abcde" : "";
                                    ByteBuf content = StringUtils.isEmpty(body) ? ByteBuf.EMPTY : ascii(body);
                                    if (flow) {
                                        flowBody.set(content);
                                    }
                                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, content);
                                    response.streamId(request.streamId());
                                    response.addHeader("x-response", "original-entry");
                                    if (large) {
                                        response.addHeader("x-large", "v".repeat(40000));
                                    }
                                    response.addHeader("content-length", String.valueOf(body.length()));
                                    if (flow) {
                                        response.trailingHeaders().addHeader("x-end", "yes");
                                    }
                                    context.sendData(response).onFailed(future -> errors.add(future.getCause()));
                                } catch (Throwable e) {
                                    errors.add(e);
                                    throw e;
                                } finally {
                                    request.release();
                                }
                            }
                            return ProtoStatus.Next;
                        }
                    });
                }, SoConfig.TCP()).getListenPort();
            } catch (Exception e) {
                this.neta.shutdown();
                throw e;
            }
        }

        private Peer connect() throws Exception {
            Socket socket = this.tls == null ? new Socket() : this.tls.clientContext.getSocketFactory().createSocket();
            try {
                socket.connect(new InetSocketAddress("127.0.0.1", this.port), 5000);
                socket.setSoTimeout(5000);
                if (socket instanceof SSLSocket ssl) {
                    SSLParameters parameters = ssl.getSSLParameters();
                    parameters.setApplicationProtocols(new String[] { "h2" });
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    ssl.setSSLParameters(parameters);
                    ssl.startHandshake();
                    assertEquals("h2", ssl.getApplicationProtocol());
                }
                return new Peer(socket);
            } catch (Throwable e) {
                socket.close();
                throw e;
            }
        }

        @Override
        public void close() throws IOException {
            this.neta.shutdown();
        }
    }
}
