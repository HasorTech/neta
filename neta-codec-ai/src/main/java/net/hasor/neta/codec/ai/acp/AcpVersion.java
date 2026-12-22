/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.acp;
import java.math.BigInteger;
import java.util.Map;
import java.util.function.Supplier;
import net.hasor.cobble.jsonschema.JsonSchema;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.ai.AiModel;
import net.hasor.neta.codec.ai.JsonRpcSchema;

/** Agent Client Protocol levels carried by initialize. */
public final class AcpVersion implements JsonRpcSchema {
    public static final AcpVersion V1 = new AcpVersion(() -> AcpModels.SCHEMA, 1);
    public static final AcpVersion V2 = new AcpVersion(() -> AcpV2Models.SCHEMA, 2);

    private final Supplier<JsonSchema> schema;
    private final int                  protocolVersion;

    private AcpVersion(Supplier<JsonSchema> schema, int protocolVersion) {
        this.schema = schema;
        this.protocolVersion = protocolVersion;
    }

    public int getProtocolVersion() {
        return protocolVersion;
    }

    private static AcpVersion declared(Map<String, ?> fields) {
        Object body = "initialize".equals(fields.get("method")) ? fields.get("params") : fields.get("result");
        if (!(body instanceof Map<?, ?> values) || !values.containsKey("protocolVersion")) {
            return null;
        }
        Object version = values.get("protocolVersion");
        if (isInt64(version)) {
            long level = ((Number) version).longValue();
            if (level == V1.protocolVersion) {
                return V1;
            }
            if (level == V2.protocolVersion) {
                return V2;
            }
        }
        throw new BadFrameException("Unsupported ACP protocol version " + version);
    }

    static AcpVersion select(Map<String, ?> fields, AcpVersion expected) {
        AcpVersion declared = declared(fields);
        if (declared != null) {
            if (expected != null && expected != declared) {
                throw new BadFrameException("Conflicting ACP protocol version");
            }
            return declared;
        }
        if (expected != null) {
            return expected;
        }

        if (fields.get("method") instanceof String method && !V1.methods().contains(method) && V2.methods().contains(method)) {
            return V2;
        }
        return V1;
    }

    private static boolean isInt64(Object value) {
        return AiModel.integer(value) && (!(value instanceof BigInteger n) || n.bitLength() <= 63);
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
