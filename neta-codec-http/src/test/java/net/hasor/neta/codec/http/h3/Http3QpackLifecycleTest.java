/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3;
import java.io.ByteArrayOutputStream;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEventObject;
import net.hasor.neta.channel.SoInputCloseEvent;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpProtocolStreamException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class Http3QpackLifecycleTest extends Http3CodecTestSupport {
    private final ProtoQueue<Http3Frame> input        = new ProtoQueue<>(4);
    private final ProtoQueue<HttpObject> output       = new ProtoQueue<>(4);
    private final ByteArrayOutputStream  instructions = new ByteArrayOutputStream();
    private final Http3ObjectDecoder     decoder      = new Http3ObjectDecoder(true);
    private       Http3ContextImpl       connection;
    private       ProtoContext           context;
    private       int                    wakes;

    private void prepare(int fieldLimit) throws Exception {
        this.context = this.openCodecContext((context, src, dst) -> {
            this.wakes++;
            return ProtoStatus.Next;
        });
        Http3Settings settings = Http3Settings.defaultLocalSettings(true, 64, fieldLimit, 1);
        this.connection = new Http3ContextImpl(true, settings, new Http3ContextImpl.Transport() {
            @Override
            public void open(int streamKind) {
            }

            @Override
            public void write(int streamKind, byte[] data) {
                if (streamKind == Http3ContextImpl.DECODER_STREAM) {
                    instructions.writeBytes(data);
                }
            }

            @Override
            public void close(long errorCode, String reason) {
                fail(reason);
            }
        });
        this.connection.start();
        this.context.context(Http3Context.class, this.connection);
        this.decoder.onInit(name, poolSize, this.context);
    }

    @AfterEach
    void closeStream() {
        this.decoder.onClose(this.context);
        this.input.clearAndRelease();
        this.output.clearAndRelease();
        if (this.connection != null) {
            this.connection.shutdown();
        }
    }

    private ProtoStatus decode() throws Throwable {
        return this.decoder.onMessage(this.context, this.input, this.output);
    }

    private void receiveInstructions(String wire) {
        byte[] bytes = hex(wire);
        this.connection.rawData(new Http3Frame(Http3Frame.RAW, 6, Http3StreamType.QPACK_ENCODER, //
                bytes, 0, bytes.length, false));
    }

    private void unblock() throws Throwable {
        // 动态表条目 x-a=1 尚未到达，字段区段先进入等待。
        this.input.offerMessage(Http3Frame.headers(0, true, hex("02 00 80")));
        assertEquals(ProtoStatus.Stop, this.decode());
        assertFalse(this.input.hasMore());
        int before = this.wakes;
        this.receiveInstructions("3f 21 43 78 2d 61 01 31");
        assertTrue(this.wakes > before);
    }

    @Test
    void rejectedFieldsAreAcknowledgedAndDoNotWakeAgain() throws Throwable {
        this.prepare(128);
        this.unblock();

        // 字段完整解压，但请求缺少 :method。
        HttpProtocolStreamException error = assertThrows(HttpProtocolStreamException.class, this::decode);
        assertEquals(Http3ErrorCode.H3_MESSAGE_ERROR, error.errorCode());
        int before = this.wakes;
        this.receiveInstructions("00");
        assertEquals(before, this.wakes);
        this.decoder.onClose(this.context);
        assertArrayEquals(hex("01 80"), this.instructions.toByteArray());
    }

    @Test
    void oversizedSectionIsCancelledAndDoesNotWakeAgain() throws Throwable {
        this.prepare(35);
        this.unblock();

        // x-a=1 在动态表中占 36 字节，解压因超限而提前终止。
        HttpProtocolStreamException error = assertThrows(HttpProtocolStreamException.class, this::decode);
        assertEquals(Http3ErrorCode.H3_REQUEST_CANCELLED, error.errorCode());
        int before = this.wakes;
        this.receiveInstructions("00");
        assertEquals(before, this.wakes);
        this.decoder.onClose(this.context);
        assertArrayEquals(hex("01 40"), this.instructions.toByteArray());
    }

    @Test
    void localCloseAbandonsBlockedHeadersAndTheirContent() throws Throwable {
        this.prepare(256);
        this.input.offerMessage(Http3Frame.headers(0, false, hex("02 00 d1 d7 c1 80")));
        this.input.offerMessage(Http3Frame.data(0, true, hex("01")));
        assertEquals(ProtoStatus.Stop, this.decode());

        SoInputCloseEvent close = new SoInputCloseEvent(true);
        this.decoder.onEvent(this.context, SoEventObject.of(this.context.getChannel(), SoInputCloseEvent.class, close));
        assertEquals(ProtoStatus.Next, this.decode());
        assertTrue(close.defer().isDone());
        assertFalse(this.input.hasMore());
        assertFalse(this.output.hasMore());
        this.decoder.onClose(this.context);
        assertArrayEquals(hex("40"), this.instructions.toByteArray());
    }

    @Test
    void remoteCloseWaitsUntilBlockedHeadersCanBeDelivered() throws Throwable {
        this.prepare(256);
        this.input.offerMessage(Http3Frame.headers(0, true, hex("02 00 d1 d7 c1 80")));
        assertEquals(ProtoStatus.Stop, this.decode());

        SoInputCloseEvent close = new SoInputCloseEvent(false);
        this.decoder.onEvent(this.context, SoEventObject.of(this.context.getChannel(), SoInputCloseEvent.class, close));
        assertEquals(ProtoStatus.Stop, this.decode());
        assertFalse(close.defer().isDone());

        this.receiveInstructions("3f 21 43 78 2d 61 01 31");
        assertEquals(ProtoStatus.Next, this.decode());
        assertTrue(close.defer().isDone());
        assertEquals(3, this.output.queueSize());
        assertArrayEquals(hex("01 80"), this.instructions.toByteArray());
    }
}
