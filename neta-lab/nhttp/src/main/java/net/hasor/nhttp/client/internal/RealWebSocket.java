/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.client.internal;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.codec.http.websocket.PingWebSocketEvent;
import net.hasor.neta.codec.http.websocket.PongWebSocketEvent;
import net.hasor.neta.codec.http.websocket.WebSocketUtils;
import net.hasor.nhttp.client.WebSocketListener;
import net.hasor.nhttp.request.Request;

/**
 * Default WebSocket implementation used by the client runtime.
 * @author 赵永春 (zyc@hasor.net)
 */
public class RealWebSocket extends AbstractClientWebSocket {
    private final NetChannel channel;
    private final long       streamId;
    private final String     subProtocol;
    private final long       writeTimeoutMillis;

    public RealWebSocket(Request request, NetChannel channel, long streamId, String subProtocol, WebSocketListener listener, long writeTimeoutMillis) {
        super(request, listener);

        this.channel = channel;
        this.streamId = streamId;
        this.subProtocol = subProtocol;
        this.writeTimeoutMillis = writeTimeoutMillis;
    }

    @Override
    public long streamId() {
        return this.streamId;
    }

    @Override
    public String subProtocol() {
        return this.subProtocol;
    }

    @Override
    boolean isTransportOpen() {
        return !this.channel.isClose();
    }

    @Override
    public void sendText(String message) throws IOException {
        this.ensureOpen();
        byte[] bytes = (StringUtils.defaultString(message)).getBytes(StandardCharsets.UTF_8);
        this.send(WebSocketUtils.textMessage(ByteBuf.wrap(bytes)).streamId(this.streamId));
    }

    @Override
    public void sendBinary(byte[] data) throws IOException {
        this.ensureOpen();
        this.send(WebSocketUtils.binaryMessage(ByteBuf.wrap(data == null ? new byte[0] : data)).streamId(this.streamId));
    }

    @Override
    public void sendPing(byte[] data) {
        if (!this.isOpen()) {
            return;
        }

        PingWebSocketEvent event = WebSocketUtils.pingEvent(ByteBuf.wrap(data == null ? new byte[0] : data));
        event.streamId(this.streamId);
        this.channel.fireEvent(PingWebSocketEvent.class, event);
    }

    @Override
    public void sendPong(byte[] data) {
        if (!this.isOpen()) {
            return;
        }

        PongWebSocketEvent event = WebSocketUtils.pongEvent(ByteBuf.wrap(data == null ? new byte[0] : data));
        event.streamId(this.streamId);
        this.channel.fireEvent(PongWebSocketEvent.class, event);
    }

    @Override
    void closeTransport(int statusCode, String reason) throws IOException {
        try {
            this.send(WebSocketUtils.closeFrame(statusCode, reason).streamId(this.streamId));
        } finally {
            try {
                this.channel.close().get(this.writeTimeoutMillis, TimeUnit.MILLISECONDS);
            } catch (Throwable e) {
                throw ClientRuntime.asIOException(e);
            }
        }
    }

    private void send(Object message) throws IOException {
        try {
            this.channel.sendData(message).get(this.writeTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (Throwable e) {
            throw ClientRuntime.asIOException(e);
        }
    }
}
