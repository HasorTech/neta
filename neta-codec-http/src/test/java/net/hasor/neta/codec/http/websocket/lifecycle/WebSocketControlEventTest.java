/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket.lifecycle;
import net.hasor.neta.codec.http.websocket.AbstractWebSocketTest;
import net.hasor.neta.codec.http.websocket.PingWebSocketEvent;
import net.hasor.neta.codec.http.websocket.PongWebSocketEvent;
import net.hasor.neta.codec.http.websocket.WebSocketUtils;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class WebSocketControlEventTest extends AbstractWebSocketTest {
    @Test
    public void testPingEvent() {
        PingWebSocketEvent event = WebSocketUtils.pingEvent();
        assertEquals(0, event.content().readableBytes());
        event.release();
    }

    @Test
    public void testPongEvent() {
        PongWebSocketEvent event = WebSocketUtils.pongEvent();
        assertEquals(0, event.content().readableBytes());
        event.release();
    }
}
