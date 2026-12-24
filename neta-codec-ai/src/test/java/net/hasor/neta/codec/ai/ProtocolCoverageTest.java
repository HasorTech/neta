/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.stream.Stream;
import net.hasor.neta.codec.ai.acp.AcpDecoder;
import net.hasor.neta.codec.ai.acp.AcpEncoder;
import net.hasor.neta.codec.ai.acp.communication.AcpRunDecoder;
import net.hasor.neta.codec.ai.acp.communication.AcpRunEncoder;
import net.hasor.neta.codec.ai.mcp.McpDecoder;
import net.hasor.neta.codec.ai.mcp.McpEncoder;
import net.hasor.neta.codec.ai.mcp.McpMessage;
import net.hasor.neta.codec.ai.openresponses.OpenResponsesDecoder;
import net.hasor.neta.codec.ai.openresponses.OpenResponsesEncoder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class ProtocolCoverageTest {
    private static Stream<String> lines(String name) throws IOException {
        try (var in = ProtocolCoverageTest.class.getResourceAsStream("/" + name)) {
            return new String(in.readAllBytes(), UTF_8).lines();
        }
    }

    static Stream<Arguments> rpc() throws IOException {
        var tests = Stream.<Arguments>builder();
        for (String schema : java.util.List.of("mcp", "mcp-latest", "acp1", "acp2")) {
            var methods = new HashSet<String>();
            for (String line : lines(schema + ".samples").toList()) {
                String[] pair = line.split("\t");
                var request = new JsonObjectReader();
                var bytes = net.hasor.neta.bytebuf.ByteBuf.wrap(pair[0].getBytes(UTF_8));
                try {
                    String method = (String) request.read(bytes, bytes.readableBytes(), true).get("method");
                    assertTrue(methods.add(method));
                    tests.add(Arguments.of(schema, method, pair[0], pair[1]));
                } finally {
                    bytes.release();
                }
            }
            assertEquals(java.util.Set.copyOf(lines(schema + ".methods").toList()), methods);
        }
        return tests.build();
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("rpc")
    void rpcMessages(String schema, String method, String input, String output) {
        if (schema.startsWith("acp")) {
            rpcExchange(new AcpDecoder(), new AcpEncoder(), method, input, output);
        } else {
            rpcExchange(new McpDecoder(), new McpEncoder(), method, input, output);
        }
    }

    private <T extends JsonRpcMessage> void rpcExchange(AiDecoder<T> decoder, AiEncoder<T> encoder, String method, String input, String output) {
        var request = decoder.decode(input);
        assertEquals(method, request.getMethod());
        assertEquals(input + "\n", encode(encoder, request));
        if (request.isNotification()) {
            assertEquals("null", output);
        } else {
            var response = decoder.decode(output);
            assertEquals(request.getId(), response.getId());
            assertEquals(output + "\n", encode(encoder, response));
        }
    }

    static Stream<Arguments> bodies() throws IOException {
        return Stream.concat(lines("open.samples").map(line -> Arguments.of("open", line.split(" ", 2)[0], line.split(" ", 2)[1])), lines("old.samples").map(line -> Arguments.of("old", line.split(" ", 2)[0], line.split(" ", 2)[1])));
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("bodies")
    void httpBodies(String protocol, String type, String data) {
        if (protocol.equals("open")) {
            var message = new OpenResponsesDecoder().decode(data);
            var encoder = new OpenResponsesEncoder();
            assertEquals(data, encode(encoder, message));
            if (type.endsWith("StreamingEvent")) {
                var event = encoder.encodeEvent(message);
                assertEquals(data, event.getData());
                assertEquals(message.getFields(), new OpenResponsesDecoder().decode(event).getFields());
            }
        } else {
            var message = new AcpRunDecoder().decode(data);
            assertEquals(data, encode(new AcpRunEncoder(), message));
        }
    }

    private static <T extends AiMessage> String encode(AiEncoder<T> encoder, T item) {
        var bytes = encoder.encode(item);
        try {
            return bytes.readString(bytes.readableBytes(), UTF_8);
        } finally {
            bytes.release();
        }
    }

    @Test
    void messagePreservesRawFieldsAndFreezesNestedObjects() {
        var arguments = new HashMap<String, Object>();
        arguments.put("name", "echo");
        var message = new McpMessage(Map.of("jsonrpc", "2.0", "id", 7, "method", "tools/call", "params", arguments));
        arguments.clear();
        var unknown = new McpMessage(Map.of("params", 42));
        assertNull(unknown.getParams());
        assertEquals(42, unknown.get("params"));
        assertEquals("echo", message.getParams().get("name"));
        assertThrows(UnsupportedOperationException.class, () -> message.getParams().clear());
        assertThrows(UnsupportedOperationException.class, () -> message.getFields().clear());
    }
}
