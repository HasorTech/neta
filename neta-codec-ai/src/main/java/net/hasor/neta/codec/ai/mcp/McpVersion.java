/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.mcp;
import java.util.Map;
import java.util.function.Supplier;
import net.hasor.cobble.jsonschema.JsonSchema;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.ai.JsonRpcSchema;

/** MCP identifies wire revisions by date in protocolVersion. */
public final class McpVersion implements JsonRpcSchema {
    public static final McpVersion V2025_11_25 = new McpVersion(() -> McpModels.SCHEMA, "2025-11-25");
    public static final McpVersion V2026_07_28 = new McpVersion(() -> Mcp2026Models.SCHEMA, "2026-07-28");

    private final Supplier<JsonSchema> schema;
    private final String               protocolVersion;

    private McpVersion(Supplier<JsonSchema> schema, String protocolVersion) {
        this.schema = schema;
        this.protocolVersion = protocolVersion;
    }

    public String getProtocolVersion() {
        return protocolVersion;
    }

    // New requests identify their revision per call. Notifications may carry no version.
    private static McpVersion declared(Map<String, ?> fields) {
        if (fields.get("params") instanceof Map<?, ?> params && params.get("_meta") instanceof Map<?, ?> meta && meta.containsKey("io.modelcontextprotocol/protocolVersion")) {
            Object version = meta.get("io.modelcontextprotocol/protocolVersion");
            if (V2026_07_28.protocolVersion.equals(version)) {
                return V2026_07_28;
            }
            if (!V2025_11_25.protocolVersion.equals(version)) {
                throw new BadFrameException("Unsupported MCP protocol version " + version);
            }
            return V2025_11_25;
        }
        if (fields.get("result") instanceof Map<?, ?> result && result.containsKey("resultType")) {
            return V2026_07_28;
        }
        return null;
    }

    static McpVersion select(Map<String, ?> fields, McpVersion expected) {
        McpVersion declared = declared(fields);
        if (declared != null) {
            if (expected != null && expected != declared) {
                throw new BadFrameException("Conflicting MCP protocol version");
            }
            return declared;
        }
        if (expected != null) {
            return expected;
        }

        if (fields.get("method") instanceof String method && !V2025_11_25.methods().contains(method) && V2026_07_28.methods().contains(method)) {
            return V2026_07_28;
        }
        return V2025_11_25;
    }

    @Override
    public JsonSchema schema() {
        return schema.get();
    }

    @Override
    public String toString() {
        return String.valueOf(protocolVersion);
    }
}
