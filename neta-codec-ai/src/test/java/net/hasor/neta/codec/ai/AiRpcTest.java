/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.util.List;
import java.util.Map;
import net.hasor.neta.codec.ai.a2a.A2aDecoder;
import net.hasor.neta.codec.ai.a2a.A2aEncoder;
import net.hasor.neta.codec.ai.acp.AcpDecoder;
import net.hasor.neta.codec.ai.acp.AcpEncoder;
import net.hasor.neta.codec.ai.mcp.McpDecoder;
import net.hasor.neta.codec.ai.mcp.McpEncoder;
import net.hasor.neta.codec.ai.mcp.McpMessage;
import org.junit.jupiter.api.Test;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;

class AiRpcTest {
    @Test
    void customMethodsAndUnmatchedRepliesRoundTrip() {
        exchange(new McpDecoder(), new McpEncoder());
        exchange(new AcpDecoder(), new AcpEncoder());
        exchange(new A2aDecoder(), new A2aEncoder());
    }

    private <T extends JsonRpcMessage> void exchange(AiDecoder<T> decoder, AiEncoder<T> encoder) {
        for (String json : List.of("""
                {"method":"vendor/action","params":[1,null,{"data":"!"}],"id":3}
                """, """
                {"id":99,"result":{"timestamp":"not-a-date","unknown":true}}
                """, """
                {"id":7,"method":42,"error":"custom error","params":false}
                """)) {
            var message = decoder.decode(json.trim());
            var bytes = encoder.encode(message);
            try {
                assertEquals(json.trim(), bytes.readString(bytes.readableBytes(), UTF_8).trim());
            } finally {
                bytes.release();
            }
        }
    }

    @Test
    void versionsCanInterleaveWithoutAddingResultType() {
        var decoder = new McpDecoder();
        for (String version : List.of("2026-07-28", "2025-11-25", "future")) {
            var call = decoder.decode("""
                    {"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"%s"}}}
                    """.formatted(version));
            assertEquals(Map.of("io.modelcontextprotocol/protocolVersion", version), call.getParams().get("_meta"));
            var bytes = new McpEncoder().encode(new McpMessage(Map.of("jsonrpc", "2.0", "id", call.getId(), "result", Map.of("x-unknown", 1))));
            try {
                assertEquals(Map.of("x-unknown", 1L), decoder.decode(bytes.readString(bytes.readableBytes(), UTF_8)).getResult());
            } finally {
                bytes.release();
            }
        }
    }

    @Test
    void acpInitializationDoesNotRestrictLaterMessages() {
        var decoder = new AcpDecoder();
        decoder.decode("{\"id\":1,\"result\":{\"protocolVersion\":2}}");
        var message = decoder.decode("{\"method\":\"session/prompt\",\"params\":{\"sessionId\":\"s\",\"prompt\":[{\"type\":\"custom\"}]}}");
        assertEquals("s", message.getParams().get("sessionId"));
        assertEquals(List.of(Map.of("type", "custom")), message.getParams().get("prompt"));
    }
}
