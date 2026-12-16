/*
 * Copyright 2015-2022 the original author or authors.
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
package net.hasor.neta.codec.http.h3.frames;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.quic.QuicVarInt;
import net.hasor.neta.codec.http.h3.Http3CodecTestSupport;
import net.hasor.neta.codec.http.h3.Http3Frame;
import net.hasor.neta.codec.http.h3.Http3FrameEncoder;
import org.junit.jupiter.api.Test;
import static net.hasor.neta.codec.http.h3.Http3Frame.END_OF_STREAM;
import static net.hasor.neta.codec.http.h3.Http3FrameType.*;
import static net.hasor.neta.codec.http.h3.Http3StreamType.CONTROL;
import static net.hasor.neta.codec.http.h3.Http3StreamType.REQUEST;
import static org.junit.jupiter.api.Assertions.*;

/**
 * HTTP/3 frame 编码器和 {@link Http3Frame} 的线格式，对应 RFC 9114 第 7.2 节。
 */
class Http3FrameEncoderTest extends Http3CodecTestSupport {
    /** 把一组 frame 交给编码器，返回它写出的字节；没有 QUIC 传输时同一批 frame 共用一个缓冲区。 */
    private String encode(Http3Frame... frames) throws Throwable {
        Http3FrameEncoder encoder = new Http3FrameEncoder(SERVER_H3_SETTINGS);
        ProtoContext context = openCodecContext();
        ProtoQueue<Http3Frame> in = new ProtoQueue<>(-1);
        SimpleProtoSndQueue<ByteBuf> out = new SimpleProtoSndQueue<>();
        for (Http3Frame frame : frames) {
            in.offerMessage(frame);
        }
        assertEquals(ProtoStatus.Next, encoder.onMessage(context, in, out));
        assertFalse(in.hasMore());
        assertEquals(1, out.size(), "without QUIC transport the frames of one round share one buffer");
        ByteBuf bytes = out.poll();
        try {
            return toHex(bytes);
        } finally {
            bytes.release();
        }
    }

    @Test
    void framesAreSerializedAsVarintTypeLengthAndPayload() throws Throwable {
        assertEquals("0101d1", encode(Http3Frame.headers(0, false, hex("d1"))));
        assertEquals("0003616263", encode(Http3Frame.data(0, true, hex("616263"))));
        assertEquals("0100", encode(Http3Frame.headers(0, true)));
        assertEquals("0101d10003616263", encode(Http3Frame.headers(0, false, hex("d1")), Http3Frame.data(0, true, hex("616263"))));
    }

    @Test
    void largeTypesAndLengthsUseWiderVarints() throws Throwable {
        // 95 is the second reserved frame type and no longer fits one byte.
        assertEquals("405f00", encode(new Http3Frame(0x5f, 0, false)));
        // 20000 needs a four byte integer.
        String wide = encode(Http3Frame.data(0, false, new byte[20000]));
        assertTrue(wide.startsWith("0080004e20") && wide.length() == 10 + 2 * 20000, wide.substring(0, 10));
        assertEquals("0d0259f0", encode(Http3Frame.maxPushId(0x19f0L)));
    }

    @Test
    void connectionFramesCarryTheirIdentifier() throws Throwable {
        assertEquals("070104", encode(Http3Frame.goaway(4)));
        assertEquals("0d0100", encode(Http3Frame.maxPushId(0)));
        assertEquals("030105", encode(Http3Frame.cancelPush(5)));
        assertEquals("04020103", encode(Http3Frame.settings(hex("01 03"))));
        assertEquals("050205d1", encode(Http3Frame.pushPromise(0, 5, hex("d1"))));
    }

    @Test
    void endOfStreamMarkerProducesNoBytes() throws Throwable {
        assertEquals("0100", encode(Http3Frame.headers(0, true), new Http3Frame(END_OF_STREAM, 0, true)));
    }

    @Test
    void payloadRegionIsIndependentOfTheBackingArray() throws Throwable {
        Http3Frame sliced = new Http3Frame(DATA, 0, false, hex("ff6162ff"), 1, 2);
        assertEquals("6162", toHex(sliced.payloadCopy()));
        assertEquals(new Http3Frame(DATA, 0, false, hex("6162")), sliced);
        assertEquals(new Http3Frame(DATA, 0, false, hex("6162")).hashCode(), sliced.hashCode());
        assertNotEquals(new Http3Frame(DATA, 0, true, hex("6162")), sliced);
        assertEquals("00026162", encode(sliced));
    }

    @Test
    void frameAccessors() {
        Http3Frame pushPromise = Http3Frame.pushPromise(0, 500, hex("d1"));
        assertEquals(PUSH_PROMISE, pushPromise.type());
        assertEquals(REQUEST, pushPromise.streamType());
        assertEquals(500, pushPromise.id());
        assertEquals(QuicVarInt.encode(500).length, pushPromise.idLength());
        assertEquals("d1", toHex(java.util.Arrays.copyOfRange(pushPromise.payload(), pushPromise.payloadOffset() + pushPromise.idLength(), pushPromise.payloadOffset() + pushPromise.payloadLength())));

        Http3Frame goaway = Http3Frame.goaway(4);
        assertEquals(CONTROL, goaway.streamType());
        assertEquals(4, goaway.id());
        assertEquals(GOAWAY, goaway.type());

        assertEquals(-1, Http3Frame.headers(0, true).id(), "no payload");
        assertEquals(-1, Http3Frame.settings(hex("80")).id(), "an incomplete integer");
        assertEquals(-1, Http3Frame.settings(hex("80")).idLength());
        assertEquals(0, Http3Frame.headers(0, true).payload().length);
        assertEquals("Http3Frame{type=HEADERS, stream=0, streamType=REQUEST, fin=true, len=0}", Http3Frame.headers(0, true).toString());
        assertTrue(Http3Frame.headers(0, true).fin());
        assertEquals(CANCEL_PUSH, Http3Frame.cancelPush(1).type());
        assertEquals(SETTINGS, Http3Frame.settings(hex("")).type());
        assertEquals(MAX_PUSH_ID, Http3Frame.maxPushId(1).type());
    }

    @Test
    void encoderWaitsWhenTheOutputQueueIsFull() throws Throwable {
        Http3FrameEncoder encoder = new Http3FrameEncoder(SERVER_H3_SETTINGS);
        ProtoContext context = openCodecContext();
        ProtoQueue<Http3Frame> in = new ProtoQueue<>(-1);
        BoundedProtoSndQueue<ByteBuf> out = new BoundedProtoSndQueue<>(1);
        in.offerMessage(Http3Frame.headers(0, true, hex("d1")));
        out.offerMessage(buf(new byte[0]));

        assertEquals(ProtoStatus.Next, encoder.onMessage(context, in, out));
        assertEquals(1, in.queueSize(), "the frame waits for a free slot");
        out.poll().release();

        assertEquals(ProtoStatus.Next, encoder.onMessage(context, in, out));
        ByteBuf bytes = out.poll();
        try {
            assertEquals("0101d1", toHex(bytes));
        } finally {
            bytes.release();
        }
        assertFalse(in.hasMore());
    }
}
