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
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.ai.acp.AcpDecoder;
import net.hasor.neta.codec.ai.acp.AcpEncoder;
import net.hasor.neta.codec.ai.acp.AcpVersion;
import net.hasor.neta.codec.ai.acp.communication.AcpRunDecoder;
import net.hasor.neta.codec.ai.acp.communication.AcpRunEncoder;
import net.hasor.neta.codec.ai.acp.communication.AcpRunModels;
import net.hasor.neta.codec.ai.mcp.*;
import net.hasor.neta.codec.ai.openresponses.OpenResponsesDecoder;
import net.hasor.neta.codec.ai.openresponses.OpenResponsesEncoder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class ProtocolCoverageTest {
    private static Stream<String> samples(String name) throws IOException {
        try (var in = ProtocolCoverageTest.class.getResourceAsStream("/" + name + ".samples")) {
            return new String(in.readAllBytes(), UTF_8).lines();
        }
    }

    static Stream<Arguments> rpc() throws IOException {
        var tests = Stream.<Arguments>builder();
        for (var entry : Map.of("mcp", McpVersion.V2025_11_25, "mcp-latest", McpVersion.V2026_07_28, "acp1", AcpVersion.V1, "acp2", AcpVersion.V2).entrySet()) {
            var schema = entry.getValue();
            var methods = new HashSet<String>();
            for (String line : samples(entry.getKey()).toList()) {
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
            assertEquals(schema.methods(), methods);
        }
        return tests.build();
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("rpc")
    void rpcMessages(JsonRpcSchema schema, String method, String input, String output) {
        if (schema instanceof AcpVersion acp) {
            rpcExchange(new AcpDecoder(acp), new AcpEncoder(), method, input, output);
        } else {
            rpcExchange(new McpDecoder((McpVersion) schema), new McpEncoder(), method, input, output);
        }
    }

    @ParameterizedTest(name = "auto {0} {1}")
    @MethodSource("rpc")
    void detectRpcVersion(JsonRpcSchema schema, String method, String input, String output) throws IOException {
        if (schema instanceof AcpVersion) {
            var decoder = new AcpDecoder();
            if (!"initialize".equals(method)) {
                String init = samples(schema == AcpVersion.V2 ? "acp2" : "acp1").filter(line -> line.contains("\"method\":\"initialize\"")).findFirst().orElseThrow();
                assertSame(schema, decoder.decode(init.split("\t")[0]).getSchema());
            }
            rpcExchange(decoder, new AcpEncoder(), method, input, output);
        } else {
            rpcExchange(new McpDecoder(), new McpEncoder(), method, input, output);
        }
    }

    private static <S extends JsonRpcSchema, T extends JsonRpcMessage<S>> void rpcExchange(AiDecoder<T> decoder, AiEncoder<T> encoder, String method, String input, String output) {
        var request = decoder.decode(input);
        assertEquals(method, request.getMethod());
        assertEquals(input + "\n", encode(encoder, request));
        if (request.isNotification()) {
            assertEquals("null", output);
        } else {
            var response = decoder.decode(output);
            response.validateResponseTo(request);
            assertEquals(output + "\n", encode(encoder, response));
        }
    }

    static Stream<Arguments> bodies() throws IOException {
        return Stream.concat(samples("open").map(line -> Arguments.of("open", line.split(" ", 2)[0], line.split(" ", 2)[1])), samples("old").map(line -> Arguments.of("old", line.split(" ", 2)[0], line.split(" ", 2)[1])));
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("bodies")
    void httpBodies(String protocol, String type, String data) {
        if (protocol.equals("open")) {
            var message = new OpenResponsesDecoder(type).decode(data);
            var encoder = new OpenResponsesEncoder();
            assertEquals(data, encode(encoder, message));
            if (type.endsWith("StreamingEvent")) {
                var event = encoder.encodeEvent(message);
                assertEquals(data, event.getData());
                assertEquals(message.getFields(), new OpenResponsesDecoder().decode(event).getFields());
            }
        } else {
            var message = new AcpRunDecoder().decode(data);
            AiModel.validate(AcpRunModels.SCHEMA, type, message.getFields());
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
    void typedViewsAndImmutableNestedObjects() {
        var arguments = new HashMap<String, Object>();
        arguments.put("name", "echo");
        var message = McpMessage.request(7, "tools/call", arguments);
        arguments.clear();
        assertEquals("echo", message.as(McpModels.CallToolRequest::new).getParams().getName());
        assertThrows(BadFrameException.class, () -> message.as(McpModels.ListToolsRequest::new));
        var params = new McpModels.CallToolRequestParams(Map.of("name", "hi"));
        var call = new McpMessage(Map.of("jsonrpc", "2.0", "id", 1, "method", "tools/call", "params", params));
        assertEquals("hi", call.getParams().get("name"));
    }
}
