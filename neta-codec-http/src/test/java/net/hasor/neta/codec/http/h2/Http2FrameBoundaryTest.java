/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpProtocolConnectionException;
import net.hasor.neta.codec.http.InputEndTestSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2FrameBoundaryTest extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { true }, new Object[] { false });
    }

    private final boolean server;

    public Http2FrameBoundaryTest(boolean server) {
        this.server = server;
    }

    @Test
    public void firstFrameMustBeNonAckSettingsOnStreamZero() throws Throwable {
        autoCloseNeta(neta -> {
            for (int type : new int[] { 0, 1, 2, 3, 6, 7, 8, 9, 255 }) {
                try (Harness h = new Harness(neta)) {
                    h.input(preface(frameHeader(0, type, 0, 0)));
                    assertConnectionError(Http2ErrorCode.PROTOCOL_ERROR, h::run);
                    assertFalse(h.dst.hasMore());
                }
            }
            for (byte[] header : new byte[][] { frameHeader(0, 4, 1, 0), frameHeader(0, 4, 0, 1) }) {
                try (Harness h = new Harness(neta)) {
                    h.input(preface(header));
                    assertConnectionError(Http2ErrorCode.PROTOCOL_ERROR, h::run);
                    assertFalse(h.dst.hasMore());
                }
            }
        });
    }

    @Test
    public void firstSettingsIgnoresReservedBitAndUnknownFlags() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                h.input(preface(frameHeader(0, 4, 0x80, 0x80000000)));
                h.run();
                Http2Frame settings = h.dst.takeMessage();
                assertNotNull(settings);
                assertEquals(4, settings.type());
                assertEquals(0, settings.streamId());
                assertEquals(0x80, settings.flags());
                assertFalse(h.src.hasMore());
            }
        });
    }

    @Test
    public void repeatedMagicIsNotSilentlyStripped() throws Throwable {
        autoCloseNeta(neta -> {
            for (int split : new int[] { 0, 1, 8, 9, 24 }) {
                try (Harness h = new Harness(neta)) {
                    h.handshake();
                    h.input(Arrays.copyOf(CLIENT_PREFACE, split));
                    if (split < 9) {
                        h.run();
                        h.input(Arrays.copyOfRange(CLIENT_PREFACE, split, CLIENT_PREFACE.length));
                    }

                    assertConnectionError(Http2ErrorCode.FRAME_SIZE_ERROR, h::run);
                    assertFalse(h.dst.hasMore());
                }
            }
        });
    }

    @Test
    public void fullOutputDoesNotConsumeAnyInput() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                ByteBuf input = h.input(preface(frameHeader(0, 4, 0, 0)));
                h.dst.offerMessage(Http2Frame.pingAck(new byte[8]));
                int length = input.readableBytes();
                assertEquals(ProtoStatus.Next, h.run());
                assertEquals(length, input.readableBytes());
                assertFalse(input.isFree());
                assertEquals(6, h.dst.takeMessage().type());
                h.run();

                assertEquals(4, h.dst.takeMessage().type());
                assertTrue(input.isFree());
            }
        });
    }

    @Test
    public void oneSlotInputReleasesEveryFragmentIncludingPartialPayloads() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                byte[] payload = new byte[16384];
                for (int i = 0; i < payload.length; i++) {
                    payload[i] = (byte) i;
                }
                byte[] wire = preface(concat(frameHeader(0, 4, 0, 0), frame(payload.length, 0, 0x81, 0x80000003, payload)));
                List<Http2Frame> received = new ArrayList<>();

                for (int i = 0; i < wire.length; i++) {
                    ByteBuf fragment = h.input(new byte[] { wire[i] });
                    assertEquals(ProtoStatus.Next, h.run());
                    if (h.dst.hasMore()) {
                        received.add(h.dst.takeMessage());
                    }

                    assertFalse(h.src.hasMore(), "input slot occupied at byte " + i);
                    assertTrue(fragment.isFree(), "input retained at byte " + i);
                }

                assertEquals(2, received.size());
                assertEquals(4, received.get(0).type());
                assertEquals(3, received.get(1).streamId());
                assertEquals(0x81, received.get(1).flags());
                assertArrayEquals(payload, received.get(1).payload());
            }
        });
    }

    @Test
    public void everySplitAndOneSlotOutputPreserveFrameOrder() throws Throwable {
        byte[] wire = preface(concat(frameHeader(0, 4, 0, 0), frame(4, 240, 0x80, 7, new byte[] { 1, 2, 3, 4 }), frameHeader(0, 0, 1, 3), frame(8, 6, 0, 0, new byte[8])));
        autoCloseNeta(neta -> {
            for (int split = 0; split <= wire.length; split++) {
                try (Harness h = new Harness(neta)) {
                    List<Http2Frame> received = new ArrayList<>();
                    for (byte[] bytes : new byte[][] { Arrays.copyOf(wire, split), Arrays.copyOfRange(wire, split, wire.length) }) {
                        ByteBuf input = h.input(bytes);
                        for (int pass = 0; h.src.hasMore() || h.dst.hasMore(); pass++) {
                            assertTrue(pass < 8, "no progress at split " + split);
                            h.run();
                            if (h.dst.hasMore()) {
                                received.add(h.dst.takeMessage());
                            }
                        }
                        assertTrue(input.isFree());
                    }

                    assertEquals(4, received.size(), "split " + split);
                    assertEquals(4, received.get(0).type());
                    assertEquals(240, received.get(1).type());
                    assertArrayEquals(new byte[] { 1, 2, 3, 4 }, received.get(1).payload());
                    assertEquals(0, received.get(2).type());
                    assertEquals(6, received.get(3).type());
                }
            }
        });
    }

    @Test
    public void decodedDataSurvivesReuseOfTheInputArray() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                h.handshake();
                byte[] body = { 4, 5, 6 };
                byte[] wire = frame(body.length, Http2FrameType.DATA, Http2Flags.END_STREAM, 1, body);
                ByteBuf input = h.input(wire);

                h.run();
                Http2Frame received = h.dst.takeMessage();
                assertTrue(input.isFree());
                Arrays.fill(wire, (byte) 0);
                assertArrayEquals(body, Arrays.copyOfRange(received.payload(), received.payloadOffset(), received.payloadOffset() + received.payloadLength()));
            }
        });
    }

    @Test
    public void contiguousFrameUsesWireOrderWithLittleEndianInput() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                h.handshake();
                byte[] payload = { 4, 5, 6 };
                ByteBuf input = h.input(frame(payload.length, 240, 0x81, 0x81ab23cd, payload));
                input.order(ByteOrder.LITTLE_ENDIAN);

                assertEquals(ProtoStatus.Next, h.run());
                Http2Frame result = h.dst.takeMessage();
                assertEquals(240, result.type());
                assertEquals(0x81, result.flags());
                assertEquals(0x01ab23cd, result.streamId());
                assertArrayEquals(payload, result.payload());
                assertTrue(input.isFree());
            }
        });
    }

    @Test
    public void oversizedHeaderFailsBeforePayloadArrivesAndCannotResume() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                h.handshake();
                h.input(frameHeader(16385, 1, 4, 1));

                assertConnectionError(Http2ErrorCode.FRAME_SIZE_ERROR, h::run);
                assertFalse(h.dst.hasMore());
                assertEquals(ProtoStatus.Abort, h.run());
            }
        });
    }

    @Test
    public void eofRejectsEveryIncompletePrefaceHeaderAndPayload() throws Throwable {
        byte[] settings = frameHeader(0, 4, 0, 0);
        byte[] wire = preface(concat(settings, frame(4, 0, 1, 3, "body".getBytes(StandardCharsets.US_ASCII))));
        int handshakeLength = preface(settings).length;
        autoCloseNeta(neta -> {
            for (int end = 0; end <= wire.length; end++) {
                try (Harness h = new Harness(neta)) {
                    h.input(Arrays.copyOf(wire, end));
                    if (end >= handshakeLength) {
                        h.run();
                        assertEquals(4, h.dst.takeMessage().type());
                    }
                    if (end == handshakeLength || end == wire.length) {
                        h.eof();
                        if (h.dst.hasMore()) {
                            assertEquals(0, h.dst.takeMessage().type());
                        }
                        assertEquals(ProtoStatus.Next, h.eof());
                    } else {
                        assertConnectionError(Http2ErrorCode.PROTOCOL_ERROR, h::eof);
                    }
                }
            }
        });
    }

    @Test
    public void duplexReportsPartialPayloadAtInputClose() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("frame", new Http2FrameDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            try {
                pipe.channel().receiveData(ByteBuf.wrap(preface(concat(frameHeader(0, 4, 0, 0), frameHeader(8, 6, 0, 0), new byte[] { 1, 2 }))));
                pipe.channel().notifyInputClosed();
                List<Http2Frame> frames = drainQueue(pipe.channelInbound());
                assertEquals(1, frames.size());
                assertEquals(4, frames.get(0).type());
                assertEquals(1, pipe.channelInboundErrors().size());
                Throwable error = pipe.channelInboundErrors().peek();
                if (error.getCause() != null) {
                    error = error.getCause();
                }

                assertInstanceOf(HttpProtocolConnectionException.class, error, error.toString());
                assertEquals(Http2ErrorCode.PROTOCOL_ERROR, ((HttpProtocolConnectionException) error).errorCode());
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    private byte[] preface(byte[] bytes) {
        return this.server ? concat(CLIENT_PREFACE, bytes) : bytes;
    }

    private static void assertConnectionError(long code, Operation operation) throws Throwable {
        try {
            operation.run();
            fail("expected connection error " + code);
        } catch (HttpProtocolConnectionException e) {
            assertEquals(code, e.errorCode());
        }
    }

    private interface Operation {
        ProtoStatus run() throws Throwable;
    }

    private final class Harness implements AutoCloseable {
        private final InputEndTestSupport eofDriver = new InputEndTestSupport();

        private       ProtoContext           context;
        private final Http2FrameDecoder      decoder = new Http2FrameDecoder(server) {
            @Override
            public void onInit(String name, int size, ProtoContext ctx) {
                super.onInit(name, size, ctx);
                context = ctx;
            }
        };
        private final ProtoQueue<ByteBuf>    src     = new ProtoQueue<>(1);
        private final ProtoQueue<Http2Frame> dst     = new ProtoQueue<>(1);
        private final VirtualPipe            pipe;

        private Harness(NetManager neta) throws Throwable {
            this.pipe = openVirtualPipe(neta, ctx -> ctx.addLastDecoder("frame", this.decoder), server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            assertNotNull(this.context);
        }

        private ByteBuf input(byte[] bytes) {
            ByteBuf buffer = ByteBuf.wrap(bytes);
            assertTrue(this.src.offerMessage(buffer), "input queue is full");
            return buffer;
        }

        private void handshake() throws Throwable {
            input(preface(frameHeader(0, 4, 0, 0)));
            run();
            assertEquals(4, this.dst.takeMessage().type());
        }

        private ProtoStatus run() throws Throwable {
            return this.decoder.onMessage(this.context, this.src, this.dst);
        }

        private ProtoStatus eof() throws Throwable {
            return eofDriver.process(this.decoder, this.context, this.src, this.dst);
        }

        @Override
        public void close() {
            this.pipe.channel().closeNow();
            this.src.clearAndRelease();
            this.dst.clearAndRelease();
        }
    }
}
