/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.TooLongFrameException;
import net.hasor.neta.codec.ai.a2a.A2aBody;
import net.hasor.neta.codec.ai.a2a.A2aGrpc;
import net.hasor.neta.codec.ai.agui.AgUiDecoder;
import net.hasor.neta.codec.ai.agui.AgUiEncoder;
import net.hasor.neta.codec.ai.agui.AgUiMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import static org.junit.jupiter.api.Assertions.*;

class AiProtobufTest {
    @ParameterizedTest
    @EnumSource(AiProtobuf.class)
    void fragmentedProtocolFrames(AiProtobuf binding) throws Throwable {
        // AG-UI TEXT_MESSAGE_CONTENT ("m", "Hello") and A2A GetTaskRequest ("task-123").
        String fixture = binding == AiProtobuf.LENGTH_PREFIXED ? "00000010120e0a02080112016d1a0548656c6c6f" : "000000000a12087461736b2d313233";
        byte[] frame = HexFormat.of().parseHex(fixture);
        var decoder = binding.decoder(payload -> payload);
        var encoder = binding.<byte[]>encoder(payload -> payload);
        var input = new ProtoQueue<ByteBuf>(1);
        var data = new ProtoQueue<byte[]>(1);
        for (byte b : frame) {
            assertFalse(data.hasMore());
            input.offerMessage(ByteBuf.wrap(new byte[] { b }));
            decoder.onMessage(null, input, data);
        }
        assertTrue(data.hasMore());
        encoder.onMessage(null, data, input);
        ByteBuf output = input.takeMessage();
        try {
            byte[] bytes = new byte[output.readableBytes()];
            output.readBytes(bytes);
            assertArrayEquals(frame, bytes);
        } finally {
            output.release();
        }
    }

    @Test
    void typedAgUiEvent() throws Throwable {
        var src = new ProtoQueue<ByteBuf>(1);
        var events = new ProtoQueue<AgUiMessage>(1);
        var fixture = HexFormat.of().parseHex("00000010120e0a02080112016d1a0548656c6c6f");
        src.offerMessage(ByteBuf.wrap(fixture));
        new AgUiDecoder().protobuf().onMessage(null, src, events);
        assertEquals("Hello", events.peekMessage().get("delta"));
        new AgUiEncoder().protobuf().onMessage(null, events, src);
        assertArrayEquals(fixture, read(src));
    }

    @Test
    void typedA2aRequestAndStream() throws Throwable {
        var src = new ProtoQueue<ByteBuf>(1);
        var events = new ProtoQueue<A2aBody>(1);
        var method = new A2aGrpc("GetTask");
        var fixture = HexFormat.of().parseHex("000000000a12087461736b2d313233");
        src.offerMessage(ByteBuf.wrap(fixture));
        method.requestDecoder().onMessage(null, src, events);
        assertEquals("task-123", events.peekMessage().get("id"));
        method.requestEncoder().onMessage(null, events, src);
        assertArrayEquals(fixture, read(src));

        var stream = new A2aGrpc("SendStreamingMessage");
        var content = Map.of("role", "ROLE_AGENT", "messageId", "m", "parts", List.of(Map.of("raw", "AQID"), Map.of("data", Map.of("items", Arrays.asList(null, false, "Hi")))));
        events.offerMessage(new A2aBody("StreamResponse", Map.of("message", content)));
        stream.responseEncoder().onMessage(null, events, src);
        stream.responseDecoder().onMessage(null, src, events);
        var reply = events.takeMessage();
        assertEquals("StreamResponse", reply.getType());
        assertTrue(reply.get("message").toString().contains("AQID"));
        assertTrue(reply.get("message").toString().contains("[null, false, Hi]"));
    }

    @ParameterizedTest
    @EnumSource(GrpcEncoding.class)
    void perMessageCompressionAndExpansionLimit(GrpcEncoding encoding) throws Throwable {
        var src = new ProtoQueue<ByteBuf>(1);
        var events = new ProtoQueue<A2aBody>(1);
        var method = new A2aGrpc("GetTask");
        String id = "task".repeat(256);
        events.offerMessage(new A2aBody("GetTaskRequest", Map.of("id", id)));
        method.requestEncoder(encoding).onMessage(null, events, src);
        byte[] frame = read(src);
        assertEquals(encoding == GrpcEncoding.IDENTITY ? 0 : 1, frame[0]);
        src.offerMessage(ByteBuf.wrap(frame));
        var decoder = method.requestDecoder(encoding);
        decoder.onMessage(null, src, events);
        assertEquals(id, events.takeMessage().get("id"));

        // A compressed stream can also contain individual uncompressed messages.
        src.offerMessage(ByteBuf.wrap(HexFormat.of().parseHex("000000000a12087461736b2d313233")));
        decoder.onMessage(null, src, events);
        assertEquals("task-123", events.takeMessage().get("id"));
        src.offerMessage(ByteBuf.wrap(frame));
        assertThrows(TooLongFrameException.class, () -> new A2aGrpc("GetTask", 128).requestDecoder(encoding).onMessage(null, src, events));
    }

    private static byte[] read(ProtoQueue<ByteBuf> queue) {
        ByteBuf buf = queue.takeMessage();
        try {
            byte[] bytes = new byte[buf.readableBytes()];
            buf.readBytes(bytes);
            return bytes;
        } finally {
            buf.release();
        }
    }

    @Test
    void rejectsOversizeTruncationAndUnsupportedCompression() {
        assertThrows(TooLongFrameException.class, () -> decode("00ffffffff"));
        assertThrows(BadFrameException.class, () -> decode("0000000002ff"));
        assertThrows(BadFrameException.class, () -> decode("0100000000"));
    }

    private void decode(String hex) throws Throwable {
        var input = new ProtoQueue<ByteBuf>(1);
        input.offerMessage(ByteBuf.last(ByteBuf.wrap(HexFormat.of().parseHex(hex))));
        AiProtobuf.GRPC.decoder(payload -> payload).onMessage(null, input, new ProtoQueue<>(1));
    }
}
