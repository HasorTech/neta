/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.io.IOException;
import java.util.*;
import java.util.stream.Stream;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.ai.a2a.*;
import net.hasor.neta.codec.ai.agui.AgUiDecoder;
import net.hasor.neta.codec.ai.agui.AgUiEncoder;
import net.hasor.neta.codec.ai.agui.AgUiMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class AiSdkTest {
    private static Stream<String> samples(String file) throws IOException {
        try (var in = AiSdkTest.class.getResourceAsStream(file)) {
            return new String(in.readAllBytes(), UTF_8).lines();
        }
    }

    static Stream<String> agUiFrames() throws IOException {
        return samples("/ag-ui.frames");
    }

    private static Map<String, String[]> a2aTypes() throws IOException {
        var types = new LinkedHashMap<String, String[]>();
        for (String line : samples("/a2a.types").toList()) {
            var parts = line.split(" ");
            types.put(parts[0], parts);
        }
        return types;
    }

    static Stream<String> a2aFrames() throws IOException {
        return samples("/a2a.frames");
    }

    @ParameterizedTest(name = "AG-UI SDK event {index}")
    @MethodSource("agUiFrames")
    void agUiInterop(String line) throws Throwable {
        var sample = line.split(" ", 2);
        var decoder = new AgUiDecoder();
        var item = decoder.decode(sample[1]);
        testFrame(sample[0], item, decoder.protobuf(), new AgUiEncoder().protobuf());
    }

    @ParameterizedTest(name = "A2A v1.0 protobuf {index}")
    @MethodSource("a2aFrames")
    void a2aInterop(String line) throws Throwable {
        var sample = line.split(" ", 4);
        var grpc = new A2aGrpc(sample[0]);
        boolean request = sample[1].equals("request");
        String type = a2aTypes().get(sample[0])[request ? 1 : 2];
        var item = new A2aBodyDecoder(type).decode(sample[3]);
        testFrame(sample[2], item, request ? grpc.requestDecoder() : grpc.responseDecoder(), request ? grpc.requestEncoder() : grpc.responseEncoder());
    }

    private static <T extends AiMessage> void testFrame(String hex, T item, ProtoHandler<ByteBuf, T> decoder, ProtoHandler<T, ByteBuf> encoder) throws Throwable {
        var bytes = new ProtoQueue<ByteBuf>(1);
        var messages = new ProtoQueue<T>(1);
        byte[] expected = HexFormat.of().parseHex(hex);
        for (byte value : expected) {
            bytes.offerMessage(ByteBuf.wrap(new byte[] { value }));
            decoder.onMessage(null, bytes, messages);
        }
        T decoded = messages.takeMessage();
        if (item instanceof AgUiMessage event) {
            assertEquals(event.getType(), ((AgUiMessage) decoded).getType());
        } else {
            assertEquals(((A2aBody) item).getType(), ((A2aBody) decoded).getType());
        }

        for (T value : List.of(item, decoded)) {
            messages.offerMessage(value);
            encoder.onMessage(null, messages, bytes);
            var output = bytes.takeMessage();
            try {
                byte[] actual = new byte[output.readableBytes()];
                output.readBytes(actual);
                assertArrayEquals(expected, actual);
            } finally {
                output.release();
            }
        }
    }

    @Test
    void a2aBindingsShareTheSameOperationContracts() throws IOException {
        var decoder = new A2aDecoder();
        var calls = new LinkedHashMap<String, A2aMessage>();
        var results = new HashSet<String>();
        for (String line : a2aFrames().toList()) {
            String[] fields = line.split(" ", 4);
            String method = fields[0];
            if (fields[1].equals("request")) {
                var call = decoder.decode("""
                        {"jsonrpc":"2.0","id":1,"method":"%s","params":%s}
                        """.formatted(method, fields[3]));
                assertNull(calls.put(method, call));
            } else {
                var result = decoder.decode("""
                        {"jsonrpc":"2.0","id":1,"result":%s}
                        """.formatted(fields[3]));
                assertEquals(calls.get(method).getId(), result.getId());
                assertTrue(results.add(method));
            }
        }
        assertEquals(a2aTypes().keySet(), calls.keySet());
        assertEquals(calls.keySet(), results);
    }
}
