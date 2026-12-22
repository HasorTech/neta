/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import net.hasor.cobble.jsonschema.JsonSchema;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.ai.a2a.A2aModels;
import net.hasor.neta.codec.ai.acp.AcpVersion;
import net.hasor.neta.codec.ai.acp.communication.AcpRunModels;
import net.hasor.neta.codec.ai.agui.AgUiModels;
import net.hasor.neta.codec.ai.mcp.McpVersion;
import net.hasor.neta.codec.ai.openresponses.OpenResponsesModels;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertThrows;

class AiModelTest {
    static Stream<JsonSchema> schemas() {
        return Stream.of(McpVersion.V2025_11_25.schema(), McpVersion.V2026_07_28.schema(), AcpVersion.V1.schema(), AcpVersion.V2.schema(), AcpRunModels.SCHEMA, A2aModels.SCHEMA, AgUiModels.SCHEMA, OpenResponsesModels.SCHEMA);
    }

    @ParameterizedTest
    @MethodSource("schemas")
    void resolvesEveryDefinition(JsonSchema contract) {
        var definitions = (Map<?, ?>) contract.toMap().get("$defs");
        for (Object name : definitions.keySet()) {
            try {
                AiModel.validate(contract, (String) name, null);
            } catch (BadFrameException expected) {
                // The target definition resolved and rejected null.
            }
        }
    }

    @Test
    void textExtensionsDoNotInheritBinaryConstraints() {
        for (var schema : List.of(McpVersion.V2025_11_25.schema(), McpVersion.V2026_07_28.schema(), AcpVersion.V1.schema(), AcpVersion.V2.schema())) {
            AiModel.validate(schema, "ContentBlock", Map.of("type", "text", "text", "hi", "data", "hello!"));
            assertThrows(BadFrameException.class, () -> AiModel.validate(schema, "ContentBlock", Map.of("type", "text", "data", "hello!")));
        }
    }

    @Test
    void binaryBlocksStillRequireBase64() {
        for (var schema : List.of(McpVersion.V2025_11_25.schema(), McpVersion.V2026_07_28.schema(), AcpVersion.V2.schema())) {
            for (String type : List.of("image", "audio")) {
                String mime = "image".equals(type) ? "image/png" : "audio/wav";
                AiModel.validate(schema, "ContentBlock", Map.of("type", type, "mimeType", mime, "data", "aGk="));
                assertThrows(BadFrameException.class, () -> AiModel.validate(schema, "ContentBlock", Map.of("type", type, "mimeType", mime, "data", "hello!")));
            }
        }
    }

    @Test
    void agUiOnlyInlineSourcesRequireBase64() {
        var schema = AgUiModels.SCHEMA;
        AiModel.validate(schema, "PartSource", Map.of("type", "url", "value", "https://example.org/image"));
        AiModel.validate(schema, "PartSource", Map.of("type", "file", "value", "image.png"));
        AiModel.validate(schema, "PartSource", Map.of("type", "data", "value", "aGk=", "mimeType", "image/png"));
        assertThrows(BadFrameException.class, () -> AiModel.validate(schema, "PartSource", Map.of("type", "data", "value", "hello!", "mimeType", "image/png")));
    }

    @Test
    void a2aRawConstraintDoesNotApplyInsideStructuredData() {
        var schema = A2aModels.SCHEMA;
        AiModel.validate(schema, "Part", Map.of("data", Map.of("raw", "hello!")));
        assertThrows(BadFrameException.class, () -> AiModel.validate(schema, "Part", Map.of("raw", "hello!")));
        assertThrows(BadFrameException.class, () -> AiModel.validate(schema, "Part", Map.of("text", "hi", "raw", "aGk=")));
    }

    @Test
    void openResponsesProviderItemMayReuseMessageFields() {
        var schema = OpenResponsesModels.SCHEMA;
        AiModel.validate(schema, "ItemField", Map.of("type", "vendor:note", "id", "n", "status", "completed", "content", "hello!"));
        assertThrows(BadFrameException.class, () -> AiModel.validate(schema, "ItemField", Map.of("type", "message", "id", "n", "status", "completed", "role", "user", "content", "hello!")));
    }

    @Test
    void validatesNestedObjects() {
        var item = Map.of("type", "TEXT_MESSAGE_CONTENT", "messageId", "m", "delta", "text");
        AiModel.validate(AgUiModels.SCHEMA, "TextMessageContentEvent", item);
        AiModel.validate(AgUiModels.SCHEMA, "Event", item);
        assertThrows(BadFrameException.class, () -> AiModel.validate(AgUiModels.SCHEMA, "Event", Map.of("type", "TEXT_MESSAGE_CONTENT")));
    }

    @Test
    void checksWireFormatsAndProviderItems() {
        assertThrows(BadFrameException.class, () -> McpVersion.V2025_11_25.validate("ImageContent", Map.of("type", "image", "mimeType", "image/png", "data", "bad!")));
        assertThrows(BadFrameException.class, () -> AiModel.validate(A2aModels.SCHEMA, "TaskStatus", Map.of("state", "TASK_STATE_COMPLETED", "timestamp", "today")));
        AiModel.validate(A2aModels.SCHEMA, "Part", Map.of("raw", "-_8="));
        AiModel.validate(OpenResponsesModels.SCHEMA, "ItemField", Map.of("type", "openai:web_search_call", "id", "item", "status", "completed"));
        assertThrows(BadFrameException.class, () -> AiModel.validate(OpenResponsesModels.SCHEMA, "ItemField", Map.of("type", "unknown")));
    }

    @Test
    void communicationMessagePartMayOmitBothSources() {
        var schema = AcpRunModels.SCHEMA;
        AiModel.validate(schema, "MessagePart", Map.of("content_type", "text/plain"));
        AiModel.validate(schema, "MessagePart", Map.of("content_type", "text/plain", "content_encoding", "base64", "content", "SGk="));
        assertThrows(BadFrameException.class, () -> AiModel.validate(schema, "MessagePart", Map.of("content_type", "text/plain", "content_encoding", "base64", "content", "*")));
        assertThrows(BadFrameException.class, () -> AiModel.validate(schema, "MessagePart", Map.of("content_type", "text/plain", "content", "Hi", "content_url", "https://example.org")));
    }

    @Test
    void nestedProtocolChoicesStillRejectAmbiguousAndIncompleteMessages() {
        var part = Map.of("text", "a", "raw", "YQ==");
        var message = Map.of("messageId", "m", "role", "ROLE_USER", "parts", List.of(part));
        assertThrows(BadFrameException.class, () -> AiModel.validate(A2aModels.SCHEMA, "StreamResponse", Map.of("message", message)));
        assertThrows(BadFrameException.class, () -> AcpVersion.V1.validate("StopReason", "other"));
        assertThrows(BadFrameException.class, () -> McpVersion.V2025_11_25.validate("ContentBlock", Map.of("type", "text")));
    }

    @Test
    void applicationValuesStayOpaqueButTheirContainersAreTyped() {
        var args = Map.of("$ref", "https://example.org/user", "type", "text", "content", 123);
        McpVersion.V2025_11_25.validate("CallToolRequestParams", Map.of("name", "test", "arguments", args));
        AiModel.validate(OpenResponsesModels.SCHEMA, "CreateResponseBody", Map.of("input", List.of(args)));
        assertThrows(BadFrameException.class, () -> AiModel.validate(OpenResponsesModels.SCHEMA, "CreateResponseBody", Map.of("input", 1)));
    }
}
