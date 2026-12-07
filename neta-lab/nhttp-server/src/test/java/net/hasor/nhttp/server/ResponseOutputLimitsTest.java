/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class ResponseOutputLimitsTest {
    @Test
    public void defaultsBoundEachLayer() {
        ResponseOutputLimits limits = ResponseOutputLimits.DEFAULT;
        assertEquals(1024 * 1024, limits.getResponsePendingBytes());
        assertEquals(8 * 1024 * 1024, limits.getConnectionPendingBytes());
        assertEquals(16384, limits.getChunkBytes());
        assertEquals(1024 * 1024, limits.getEncodedHighWatermark());
        assertEquals(1000, limits.getWriteTimeoutMillis());
    }

    @Test
    public void invalidRelationshipsAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> ResponseOutputLimits.builder().chunkBytes(0).build());
        assertThrows(IllegalArgumentException.class, () -> ResponseOutputLimits.builder().responsePendingBytes(1).build());
        assertThrows(IllegalArgumentException.class, () -> ResponseOutputLimits.builder().connectionPendingBytes(1).build());
        assertThrows(IllegalArgumentException.class, () -> ResponseOutputLimits.builder().encodedHighWatermark(1).build());
        assertThrows(IllegalArgumentException.class, () -> ResponseOutputLimits.builder().writeTimeoutMillis(-1).build());
    }

    @Test
    public void zeroWaitAndBuilderSnapshotsAreIndependent() {
        ResponseOutputLimits.Builder builder = ResponseOutputLimits.builder().writeTimeoutMillis(0);
        ResponseOutputLimits first = builder.build();
        ResponseOutputLimits second = builder.chunkBytes(64).build();
        assertEquals(0, first.getWriteTimeoutMillis());
        assertEquals(16384, first.getChunkBytes());
        assertEquals(64, second.getChunkBytes());
    }
}
