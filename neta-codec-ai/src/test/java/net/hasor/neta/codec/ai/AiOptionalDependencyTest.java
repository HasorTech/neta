/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.Map;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.ai.a2a.A2aGrpc;
import net.hasor.neta.codec.ai.agui.AgUiDecoder;
import net.hasor.neta.codec.ai.agui.AgUiEncoder;
import net.hasor.neta.codec.ai.agui.AgUiMessage;
import net.hasor.neta.codec.http.sse.SseEvent;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class AiOptionalDependencyTest {
    @Test
    void jsonAndSseWorkWithoutProtobufOrSchema() throws Exception {
        // Load the same codec classes without the test runtime's Protobuf JAR.
        URL[] paths = { location(AiMessage.class), location(SseEvent.class), location(ByteBuf.class), location(StringUtils.class), location(Probe.class), new URL(AiMessage.class.getResource("/META-INF/neta-ai/NOTICE"), "../../") };
        try (var loader = new URLClassLoader(paths, ClassLoader.getPlatformClassLoader()) {
            @Override
            public Class<?> loadClass(String name) throws ClassNotFoundException {
                if (name.startsWith("net.hasor.cobble.schema.") || name.startsWith("net.hasor.cobble.jsonschema.")) {
                    throw new ClassNotFoundException(name);
                }
                return super.loadClass(name);
            }
        }) {
            assertNull(loader.getResource("net/hasor/neta/codec/ai/mcp.json"));
            assertThrows(ClassNotFoundException.class, () -> loader.loadClass("com.google.protobuf.DynamicMessage"));
            loader.loadClass(Probe.class.getName()).getMethod("run").invoke(null);
        }
    }

    private static URL location(Class<?> type) {
        return type.getProtectionDomain().getCodeSource().getLocation();
    }

    public static class Probe {
        public static void run() {
            var call = new net.hasor.neta.codec.ai.mcp.McpDecoder().decode("{\"method\":\"ping\"}");
            if (!"ping".equals(call.getMethod())) {
                throw new AssertionError("MCP JSON decoding failed");
            }
            var decoder = new AgUiDecoder();
            var encoder = new AgUiEncoder();
            for (Runnable binary : new Runnable[] { decoder::protobuf, encoder::protobuf, () -> new A2aGrpc("GetTask") }) {
                try {
                    binary.run();
                    throw new AssertionError("Expected a missing Protobuf dependency");
                } catch (IllegalStateException expected) {
                    if (!expected.getMessage().contains("protobuf-java")) {
                        throw expected;
                    }
                }
            }
            var message = new AgUiMessage(Map.of("type", "TEXT_MESSAGE_CONTENT", "messageId", "id", "delta", "hello"));
            if (!decoder.decode(encoder.encodeEvent(message)).getFields().equals(message.getFields())) {
                throw new AssertionError("AG-UI SSE round trip failed");
            }
        }
    }
}
