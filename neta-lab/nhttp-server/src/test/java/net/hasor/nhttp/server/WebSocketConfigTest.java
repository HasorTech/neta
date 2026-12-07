/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class WebSocketConfigTest {
    @Test
    public void defaultsAreBounded() {
        ServerConfig config = ServerConfig.builder().build();
        assertEquals(1024 * 1024, config.getMaxWebSocketMessageLength());
        assertEquals(10000L, config.getWebSocketCloseTimeoutMillis());
    }

    @Test
    public void limitsAreConfigurableAndMustBePositive() {
        ServerConfig config = ServerConfig.builder().maxWebSocketMessageLength(17).webSocketCloseTimeout(250).build();
        assertEquals(17, config.getMaxWebSocketMessageLength());
        assertEquals(250L, config.getWebSocketCloseTimeoutMillis());
        for (int invalid : new int[] { 0, -1 }) {
            assertThrows(IllegalArgumentException.class, () -> ServerConfig.builder().maxWebSocketMessageLength(invalid));
            assertThrows(IllegalArgumentException.class, () -> ServerConfig.builder().webSocketCloseTimeout(invalid));
        }
    }
}
