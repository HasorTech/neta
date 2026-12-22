/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.util.List;
import java.util.Map;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.ai.a2a.A2aBodyDecoder;
import net.hasor.neta.codec.ai.a2a.A2aDecoder;
import net.hasor.neta.codec.ai.a2a.A2aMessage;
import net.hasor.neta.codec.ai.acp.AcpDecoder;
import net.hasor.neta.codec.ai.acp.AcpMessage;
import net.hasor.neta.codec.ai.acp.AcpVersion;
import net.hasor.neta.codec.ai.mcp.McpDecoder;
import net.hasor.neta.codec.ai.mcp.McpEncoder;
import net.hasor.neta.codec.ai.mcp.McpMessage;
import net.hasor.neta.codec.ai.mcp.McpVersion;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class AiRpcTest {
    @Test
    void toolArgumentsAreOpaqueButTheirEnvelopeIsTyped() {
        var args = Map.of("type", "image", "data", "not base64", "pageSize", -1, "path", "../file");
        var call = McpMessage.request(1, "tools/call", Map.of("name", "custom", "arguments", args));
        assertEquals(args, call.getParams().get("arguments"));
        assertThrows(BadFrameException.class, () -> McpMessage.request(1, "tools/call", Map.of("name", 1)));
        assertThrows(BadFrameException.class, () -> McpMessage.request(1, "tools/call", Map.of("name", "custom", "arguments", "text")));
    }

    @Test
    void mcpVersionAndResponseCorrelation() {
        var call = McpMessage.request(7, "tools/call", Map.of("name", "test"));
        var reply = McpMessage.result(7L, Map.of("content", List.of(Map.of("type", "text", "text", "ok"))));
        reply.validateResponseTo(call);
        assertThrows(BadFrameException.class, () -> reply.validateResponseTo(McpMessage.request(8, "tools/list", Map.of())));
        assertThrows(BadFrameException.class, () -> reply.validateResponseTo(McpMessage.request(7, "tools/list", Map.of())));
        assertThrows(BadFrameException.class, () -> McpMessage.request(7, "tools/call", Map.of()));
        assertThrows(BadFrameException.class, () -> new McpMessage(McpVersion.V2026_07_28, call.getFields()));
        var current = new McpDecoder(McpVersion.V2026_07_28);
        var discover = current.decode("""
                {"jsonrpc":"2.0","method":"server/discover","id":2,"params":{"_meta":{
                   "io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/protocolVersion":"2026-07-28"}}}
                """);
        current.decode("""
                {"jsonrpc":"2.0","id":2,"result":{"resultType":"complete","supportedVersions":["2026-07-28"],
                 "capabilities":{},"cacheScope":"private","ttlMs":2}}
                """).validateResponseTo(discover);
        assertThrows(BadFrameException.class, () -> current.decode("""
                {"jsonrpc":"2.0","id":2,"result":{"resultType":"bogus"}}
                """));
    }

    @Test
    void acpV2PreservesCustomContentButChecksStandardTags() {
        var decoder = new AcpDecoder(AcpVersion.V2);
        String message = """
                {"jsonrpc":"2.0","id":7,"method":"session/prompt","params":{"sessionId":"s","prompt":[{"type":"ext","data":42}]}}
                """;
        var request = decoder.decode(message);
        assertEquals(List.of(Map.of("type", "ext", "data", 42L)), request.getParams().get("prompt"));
        var extension = decoder.decode(message.replace("42", "\"hello!\""));
        assertEquals(List.of(Map.of("type", "ext", "data", "hello!")), extension.getParams().get("prompt"));
        assertThrows(BadFrameException.class, () -> decoder.decode(message.replace("ext", "text")));
    }

    @Test
    void acpSessionAndInvalidContent() {
        var request = AcpMessage.prompt(7, "s", "hello");
        var decoder = new AcpDecoder();
        decoder.decode("""
                {"jsonrpc":"2.0","id":7,"result":{"stopReason":"end_turn"}}
                """).validateResponseTo(request);
        assertThrows(BadFrameException.class, () -> decoder.decode("""
                {"jsonrpc":"2.0","id":7,"result":{"stopReason":"oops"}}
                """).validateResponseTo(request));
        assertThrows(BadFrameException.class, () -> decoder.decode("""
                {"jsonrpc":"2.0","id":7,"method":"session/prompt","params":{"sessionId":"s","prompt":[{"type":"text"}]}}
                """));
        assertThrows(BadFrameException.class, () -> new AcpDecoder(AcpVersion.V2).decode("""
                {"jsonrpc":"2.0","id":7,"method":"session/prompt","params":{"sessionId":"s","prompt":[]}}
                """));
    }

    @Test
    void a2aPayloadUnions() {
        var call = A2aMessage.send("1", Map.of("messageId", "m", "role", "ROLE_USER", "parts", List.of(Map.of("text", "hi"))), true);
        var decoder = new A2aDecoder();
        decoder.decode("""
                {"jsonrpc":"2.0","id":"1","result":{"statusUpdate":{"taskId":"t","contextId":"c","status":{"state":"TASK_STATE_WORKING"}}}}
                """).validateResponseTo(call);
        assertThrows(BadFrameException.class, () -> decoder.decode("""
                {"jsonrpc":"2.0","id":"1","result":{"statusUpdate":{"taskId":"t"}}}
                """).validateResponseTo(call));
        assertThrows(BadFrameException.class, () -> A2aMessage.send(1, Map.of("messageId", "m", "role", "ROLE_USER", "parts", List.of(Map.of("text", "a", "raw", "YQ=="))), false));
    }

    @Test
    void mcpInputRequiredIsMethodSpecific() {
        var decoder = new McpDecoder(McpVersion.V2026_07_28);
        String request = """
                {"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo","_meta":{
                  "io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/protocolVersion":"2026-07-28"}}}
                """;
        var response = decoder.decode("""
                {"jsonrpc":"2.0","id":1,"result":{"resultType":"input_required","requestState":"opaque"}}
                """);
        response.validateResponseTo(decoder.decode(request));
        assertThrows(BadFrameException.class, () -> response.validateResponseTo(decoder.decode(request.replace("tools/call", "tools/list"))));
        assertThrows(BadFrameException.class, () -> decoder.decode("""
                {"jsonrpc":"2.0","id":1,"result":{"resultType":"input_required"}}
                """));
    }

    @Test
    void acpLeavesPathsToApplicationAndChecksNumericIds() {
        for (String path : List.of("/home/user", "C:\\Users\\user", "\\\\server\\share")) {
            AcpVersion.V2.validate("AbsolutePath", path);
        }
        AcpVersion.V2.validate("AbsolutePath", "../folder");
        assertThrows(BadFrameException.class, () -> AcpVersion.V2.validate("AbsolutePath", 1));
        assertThrows(BadFrameException.class, () -> new AcpDecoder().decode("""
                {"jsonrpc":"2.0","id":1.0,"result":{}}
                """));
        assertThrows(BadFrameException.class, () -> new AcpDecoder().decode("""
                {"jsonrpc":"2.0","id":9223372036854775808,"result":{}}
                """));
    }

    @Test
    void a2aHttpProblemAndListFilter() {
        var decoder = new A2aBodyDecoder();
        var problem = decoder.decode("""
                {"type":"https://a2a-protocol.org/errors/version-not-supported","title":"Protocol Version Not Supported",
                 "status":400,"supportedVersions":["1.0"]}
                """);
        assertEquals("ProblemDetails", problem.getType());
        assertEquals("ListTasksRequest", decoder.decode("""
                {"status":"TASK_STATE_WORKING","pageSize":1}
                """).getType());
        assertEquals(101L, decoder.decode("{\"pageSize\":101}").get("pageSize"));
        assertThrows(BadFrameException.class, () -> decoder.decode("{\"pageSize\":true}"));
        assertThrows(BadFrameException.class, () -> decoder.decode("{\"id\":[]}"));
    }

    @Test
    void mcpWritesExplicitResultTypeWithoutChangingReceivedFields() {
        var decoder = new McpDecoder(McpVersion.V2026_07_28);
        var reply = decoder.decode("""
                {"jsonrpc":"2.0","id":1,"result":{"content":[]}}
                """);
        var encoded = decoder.decode(new McpEncoder().encodeEvent(reply));
        assertEquals("complete", ((Map<?, ?>) encoded.getResult()).get("resultType"));
        assertFalse(((Map<?, ?>) reply.getResult()).containsKey("resultType"));
    }

    @Test
    void mcpRevisionsCanInterleaveWithoutDowngradingInvalidRequests() {
        var decoder = new McpDecoder();
        String call = """
                {"jsonrpc":"2.0","method":"tools/call","id":1,"params":{"name":"echo","_meta":{
                    "io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}}}
                """;
        var current = decoder.decode(call);
        assertSame(McpVersion.V2026_07_28, current.getSchema());
        var legacy = decoder.decode("""
                {"jsonrpc":"2.0","method":"tools/call","id":2,"params":{"name":"echo"}}
                """);
        assertSame(McpVersion.V2025_11_25, legacy.getSchema());
        var reply = current.reply(Map.of("content", List.of()));
        assertTrue(new McpEncoder().encodeEvent(reply).getData().contains("resultType"));
        decoder.decode("""
                {"jsonrpc":"2.0","id":1,"result":{"content":[]}}
                """).validateResponseTo(current);
        assertThrows(BadFrameException.class, () -> decoder.decode(call.replace("clientCapabilities", "other")));
        assertThrows(BadFrameException.class, () -> decoder.decode(call.replace("2026-07-28", "unknown")));
        assertThrows(BadFrameException.class, () -> new McpDecoder(McpVersion.V2025_11_25).decode(call));
    }

    @Test
    void acpInitializationIsValidatedAndLocalToTheStream() {
        String init = """
                {"jsonrpc":"2.0","id":1,"result":{"protocolVersion":2,"info":{"name":"agent","version":"1"}}}
                """;
        String prompt = """
                {"jsonrpc":"2.0","method":"session/prompt","id":2,"params":{"sessionId":"s","prompt":[{"type":"ext"}]}}
                """;
        var decoder = new AcpDecoder();
        assertThrows(BadFrameException.class, () -> decoder.decode(init.replace("info", "other")));
        assertThrows(BadFrameException.class, () -> decoder.decode(prompt));
        assertThrows(BadFrameException.class, () -> decoder.decode(init.replace(":2", ":3")));
        assertThrows(BadFrameException.class, () -> new AcpDecoder(AcpVersion.V1).decode(init));
        decoder.decode(init);
        assertSame(AcpVersion.V2, decoder.decode(prompt).getSchema());
        assertThrows(BadFrameException.class, () -> new AcpDecoder().decode(prompt));
    }
}
