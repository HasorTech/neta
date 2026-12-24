/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.util.List;
import java.util.Map;
import java.util.Random;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.ai.a2a.*;
import net.hasor.neta.codec.ai.acp.AcpDecoder;
import net.hasor.neta.codec.ai.acp.AcpDuplex;
import net.hasor.neta.codec.ai.acp.AcpMessage;
import net.hasor.neta.codec.ai.acp.communication.AcpRunDecoder;
import net.hasor.neta.codec.ai.acp.communication.AcpRunDuplex;
import net.hasor.neta.codec.ai.acp.communication.AcpRunMessage;
import net.hasor.neta.codec.ai.agui.AgUiDecoder;
import net.hasor.neta.codec.ai.agui.AgUiDuplex;
import net.hasor.neta.codec.ai.agui.AgUiEncoder;
import net.hasor.neta.codec.ai.agui.AgUiMessage;
import net.hasor.neta.codec.ai.mcp.McpDecoder;
import net.hasor.neta.codec.ai.mcp.McpDuplex;
import net.hasor.neta.codec.ai.mcp.McpMessage;
import net.hasor.neta.codec.ai.openresponses.OpenResponsesDecoder;
import net.hasor.neta.codec.ai.openresponses.OpenResponsesDuplex;
import net.hasor.neta.codec.ai.openresponses.OpenResponsesEncoder;
import net.hasor.neta.codec.ai.openresponses.OpenResponsesMessage;
import net.hasor.neta.codec.base64.Base64Utils;
import net.hasor.neta.codec.http.sse.SseDuplex;
import net.hasor.neta.codec.http.sse.SseEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class AiProtocolTest {
    @Test
    void mcpNotificationErrorAndResult() {
        var decoder = new McpDecoder();
        var notification = new McpMessage(Map.of("jsonrpc", "2.0", "method", "notifications/initialized", "params", Map.of()));
        assertTrue(notification.isNotification());
        assertFalse(notification.getFields().containsKey("id"));
        var error = decoder.decode("""
                {"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error","data":null}}
                """);
        assertEquals(-32700L, error.getError().get("code"));
        assertFalse(error.isNotification());
        var content = List.of(Map.of("type", "text", "text", "ok"));
        var result = new McpMessage(Map.of("jsonrpc", "2.0", "id", "r", "result", Map.of("content", content)));
        roundTrip(new McpDuplex(), result);
        roundTrip(new McpDuplex(), new McpMessage(Map.of("jsonrpc", "2.0", "id", 1L, "method", "notifications/initialized", "params", Map.of())));
    }

    @Test
    void a2aMessageStreamingAndHttpBodies() {
        var part = Map.of("raw", Base64Utils.toBase64(new byte[] { 1, 2, 3 }), "mediaType", "image/png");
        var message = Map.of("messageId", "m", "role", "ROLE_USER", "parts", List.of(part));
        var call = new A2aMessage(Map.of("jsonrpc", "2.0", "id", "id", "method", "SendStreamingMessage", "params", Map.of("message", message)));
        assertEquals("SendStreamingMessage", call.getMethod());
        roundTrip(new A2aDuplex(), call);
        roundTrip(new A2aBodyDuplex(), new A2aBody(Map.of("message", message)));
        var event = new SseEvent("r7", null, """
                {"jsonrpc":"2.0","id":1,"result":{"statusUpdate":{"taskId":"a","contextId":"c","status":{"state":"TASK_STATE_COMPLETED"}}}}
                """, 3000L).streamId(7);
        var item = new A2aDecoder().decode(event);
        var copy = new A2aEncoder().encodeEvent(item);
        assertEquals("r7", copy.getId());
        assertEquals(7, copy.streamId());
        assertEquals(3000L, copy.getRetry());
        assertEquals(item.getResult(), new A2aDecoder().decode(copy).getResult());
        roundTrip(new A2aBodyDuplex(), new A2aBody(call.getFields()));
        roundTrip(new A2aBodyDuplex(), new A2aBody(Map.of("task", Map.of(), "message", message)));
    }

    @Test
    void agentClientSessionUpdateAndPrompt() {
        var update = new AcpDecoder().decode("""
                {"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{
                 "sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Hi"}}}}
                """);
        assertTrue(update.isNotification());
        assertEquals("s", update.getParams().get("sessionId"));
        var params = Map.of("sessionId", "s", "prompt", List.of(Map.of("type", "text", "text", "hello")));
        roundTrip(new AcpDuplex(), new AcpMessage(Map.of("jsonrpc", "2.0", "id", "r", "method", "session/prompt", "params", params)));

        roundTrip(new AcpDuplex(), new AcpMessage(Map.of("jsonrpc", "2.0", "method", "session/update")));
    }

    @Test
    void agentCommunicationRunsAndParts() {
        var input = Map.of("role", "user", "parts", List.of(Map.of("content_type", "text/plain", "content", "hello")));
        roundTrip(new AcpRunDuplex(), new AcpRunMessage(Map.of("agent_name", "echo", "input", List.of(input))));
        roundTrip(new AcpRunDuplex(), new AcpRunMessage(Map.of("agent_name", "echo", "input", List.of())));
        var item = new AcpRunDecoder().decode(new SseEvent("""
                {"type":"message.part","part":{"content_type":"text/plain","content":"Hello"}}
                """));
        assertEquals("message.part", item.getType());
        roundTrip(new AcpRunDuplex(), item);
        roundTrip(new AcpRunDuplex(), new AcpRunMessage(Map.of("type", "run.failed")));
    }

    @Test
    void agUiEventsThroughActualSsePipeline() throws Throwable {
        var items = new ProtoQueue<AgUiMessage>(2);
        var events = new ProtoQueue<SseEvent>(1);
        var bytes = new ProtoQueue<ByteBuf>(1);
        items.offerMessage(new AgUiMessage(Map.of("type", "TEXT_MESSAGE_CONTENT", "messageId", "m", "delta", "你\n好")));
        items.offerMessage(new AgUiMessage(Map.of("type", "CUSTOM", "name", "ext", "value", List.of("x"))));
        var encoder = new AgUiEncoder().sse();
        var decoder = new AgUiDecoder().sse();
        var codec = new SseDuplex();
        for (String type : List.of("TEXT_MESSAGE_CONTENT", "CUSTOM")) {
            encoder.onMessage(null, items, events);
            codec.onMessage(null, false, null, null, events, bytes);
            codec.onMessage(null, true, bytes, events, null, null);
            var decoded = new ProtoQueue<AgUiMessage>(1);
            decoder.onMessage(null, events, decoded);
            var item = decoded.takeMessage();
            assertEquals(type, item.getType());
            if ("TEXT_MESSAGE_CONTENT".equals(type)) {
                assertEquals("你\n好", item.get("delta"));
            }
        }
        roundTrip(new AgUiDuplex(), new AgUiMessage(Map.of("threadId", "t", "runId", "r", "messages", List.of())));
        roundTrip(new AgUiDuplex(), new AgUiMessage(Map.of("type", "TOOL_CALL_ARGS", "delta", "{}")));
    }

    @Test
    void openResponsesRequestResponseAndEndMarker() throws Exception {
        var decoder = new OpenResponsesDecoder();
        var encoder = new OpenResponsesEncoder();
        roundTrip(new OpenResponsesDuplex(), decoder.decode("{\"model\":\"m\",\"input\":\"Hi\",\"stream\":true}"));
        roundTrip(new OpenResponsesDuplex(), decoder.decode(AiSseTest.response()));
        roundTrip(new OpenResponsesDuplex(), decoder.decode("{\"object\":\"response\",\"id\":\"r\",\"status\":\"completed\"}"));
        roundTrip(new OpenResponsesDuplex(), decoder.decode("{\"input\":true}"));
        roundTrip(new OpenResponsesDuplex(), decoder.decode("{\"model\":[] }"));
        var done = decoder.decode(new SseEvent("[DONE]"));
        assertTrue(done.isDone());
        assertEquals("[DONE]", encoder.encodeEvent(done).getData());
        assertThrows(BadFrameException.class, () -> encoder.encode(done));
        roundTrip(new OpenResponsesDuplex(), decoder.decode("{\"type\":\"response.create\",\"stream\":true}"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "response.output_text.delta", "response.reasoning.delta", "response.function_call_arguments.delta" })
    void openResponsesEventNameMatchesType(String type) {
        var item = new OpenResponsesMessage(Map.of("type", type, "item_id", "m", "output_index", 0L, "content_index", 0L, "sequence_number", 1L, "delta", "abc"));
        var event = new OpenResponsesEncoder().encodeEvent(item);
        assertEquals(type, event.getEvent());
        var decoder = new OpenResponsesDecoder();
        assertEquals(item.getFields(), decoder.decode(event).getFields());
        var forwarded = decoder.decode(new SseEvent(null, "error", event.getData(), null));
        assertEquals("error", new OpenResponsesEncoder().encodeEvent(forwarded).getEvent());
        assertEquals(type, forwarded.getType());
        var unnamed = decoder.decode(new SseEvent(event.getData()));
        assertNull(new OpenResponsesEncoder().encodeEvent(unnamed).getEvent());
    }

    @Test
    void binaryContentSpansBase64Blocks() {
        byte[] data = new byte[20002];
        new Random(123).nextBytes(data);
        String text = Base64Utils.toBase64(data);
        var body = new A2aBody(Map.of("raw", text, "mediaType", "application/octet-stream"));
        roundTrip(new A2aBodyDuplex(), body);
    }

    @Test
    void preserveUnknownFieldsAcrossCodecs() {
        var fields = Map.of("x-extra", List.of(Map.of("data", "not base64!", "timestamp", "not a date")));
        roundTrip(new McpDuplex(), new McpMessage(fields));
        roundTrip(new AcpDuplex(), new AcpMessage(fields));
        roundTrip(new AcpRunDuplex(), new AcpRunMessage(fields));
        roundTrip(new A2aDuplex(), new A2aMessage(fields));
        roundTrip(new A2aBodyDuplex(), new A2aBody(fields));
        roundTrip(new AgUiDuplex(), new AgUiMessage(fields));
        roundTrip(new OpenResponsesDuplex(), new OpenResponsesMessage(fields));
    }

    private static <T extends AiMessage> void roundTrip(AiDuplex<T> codec, T value) {
        var messages = new ProtoQueue<T>(1);
        var bytes = new ProtoQueue<ByteBuf>(1);
        messages.offerMessage(value);
        codec.onMessage(null, false, null, null, messages, bytes);
        codec.onMessage(null, true, bytes, messages, null, null);
        assertFalse(bytes.hasMore());
        assertEquals(value.getFields(), messages.takeMessage().getFields());
    }

    @Test
    void pythonSdkResumeUsesTheRunIdInTheUrl() {
        String json = """
                {"await_resume":{"message":{"role":"user","parts":[{"content_type":"text/plain","content":"continue"}]}},"mode":"sync"}
                """;
        var body = new AcpRunDecoder().decode(json);
        roundTrip(new AcpRunDuplex(), body);
        assertFalse(body.getFields().containsKey("run_id"));
    }
}
